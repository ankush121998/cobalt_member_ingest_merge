from __future__ import annotations

import json
import logging
import random
import threading
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Optional, Protocol

import httpx
from django.conf import settings

from ingest.adapters.orchard_adapter import compute_payload_hash
from ingest.logging_utils import log_safe

logger = logging.getLogger(__name__)


class OrchardClientProtocol(Protocol):
    def fetch_metadata(self) -> Optional[Dict[str, Any]]: ...
    def iter_members(self, *, since_utc: Optional[str] = None) -> Iterator[Dict[str, Any]]: ...
    def fetch_recent_claims(self, *, since_utc: Optional[str] = None) -> List[Dict[str, Any]]: ...


class TokenBucketRateLimiter:
    """Thread-safe global rate limiter keeping upstream Orchard calls <= configured RPS."""

    def __init__(
        self,
        rate_per_second: float = 3.0,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        if rate_per_second <= 0:
            raise ValueError("rate_per_second must be positive.")
        self._min_interval = 1.0 / rate_per_second
        self._clock = clock
        self._sleeper = sleeper
        self._next_allowed = 0.0
        self._lock = threading.Lock()

    def acquire(self) -> float:
        """Wait until the next request slot is permitted; returns seconds slept."""
        with self._lock:
            now = self._clock()
            wait = max(0.0, self._next_allowed - now)
            if wait > 0:
                self._sleeper(wait)
                now = self._clock()
            self._next_allowed = now + self._min_interval
            return wait


def _parse_retry_after(header_value: Optional[str], fallback_delay: float) -> float:
    """Parse Retry-After as seconds or RFC 9110 HTTP-date."""
    if not header_value:
        return fallback_delay
    raw = header_value.strip()
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass
    try:
        target = parsedate_to_datetime(raw)
        if target.tzinfo is None:
            target = target.replace(tzinfo=timezone.utc)
        delta = (target - datetime.now(timezone.utc)).total_seconds()
        return max(0.0, delta)
    except (TypeError, ValueError):
        return fallback_delay


class OrchardHTTPClient:
    """HTTP client for Orchard APIs with shared rate limiting, 429/5xx backoff, and metadata cache."""

    def __init__(
        self,
        base_url: str,
        api_token: str = "",
        *,
        rate_limit_rps: float = 3.0,
        max_retries: int = 4,
        timeout_seconds: float = 15.0,
        metadata_cooldown_seconds: int = 900,
        members_path: str = "/v1/members",
        claims_path: str = "/v1/claims/recent",
        http_client: Optional[httpx.Client] = None,
        rate_limiter: Optional[TokenBucketRateLimiter] = None,
        clock: Callable[[], float] = time.monotonic,
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._max_retries = max_retries
        self._metadata_cooldown = metadata_cooldown_seconds
        self._members_path = members_path
        self._claims_path = claims_path
        self._clock = clock
        self._sleeper = sleeper
        self._rate_limiter = rate_limiter or TokenBucketRateLimiter(
            rate_limit_rps, clock=clock, sleeper=sleeper
        )
        headers = {"Accept": "application/json"}
        if api_token:
            headers["Authorization"] = f"Bearer {api_token}"
        self._owns_client = http_client is None
        self._client = http_client or httpx.Client(
            base_url=self._base_url, headers=headers, timeout=timeout_seconds
        )
        self._metadata_cache: Optional[Dict[str, Any]] = None
        self._metadata_hash: Optional[str] = None
        self._metadata_last_fetched: Optional[float] = None

    def close(self) -> None:
        if self._owns_client:
            self._client.close()

    def __enter__(self) -> OrchardHTTPClient:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    @property
    def metadata_hash(self) -> Optional[str]:
        return self._metadata_hash

    def _request_json(self, path: str, params: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        for attempt in range(self._max_retries + 1):
            self._rate_limiter.acquire()
            try:
                response = self._client.get(path, params=params)
            except httpx.TransportError:
                if attempt >= self._max_retries:
                    raise
                delay = (2 ** attempt) * 0.5 + random.uniform(0.0, 0.25)
                self._sleeper(delay)
                continue

            if response.status_code == 429 or response.status_code >= 500:
                if attempt >= self._max_retries:
                    response.raise_for_status()
                delay = _parse_retry_after(
                    response.headers.get("Retry-After"), (2 ** attempt) * 0.5
                )
                log_safe(
                    logger,
                    logging.WARNING,
                    "Orchard transient error; backing off",
                    event="orchard_retry",
                    status_code=response.status_code,
                    retry_attempt=attempt + 1,
                    retry_after_seconds=round(delay, 2),
                )
                self._sleeper(delay)
                continue

            response.raise_for_status()
            try:
                data = response.json()
            except ValueError as exc:
                raise ValueError("Invalid JSON response from Orchard API.") from exc
            if not isinstance(data, dict):
                raise ValueError("Expected JSON object response from Orchard API.")
            return data

        raise RuntimeError("Exhausted retries contacting Orchard API.")

    def fetch_metadata(self) -> Optional[Dict[str, Any]]:
        """Fetch /v1/metadata with caching and cooldown to preserve the 3 rps budget."""
        now = self._clock()
        if (
            self._metadata_cache is not None
            and self._metadata_last_fetched is not None
            and (now - self._metadata_last_fetched) < self._metadata_cooldown
        ):
            return self._metadata_cache

        data = self._request_json("/v1/metadata")
        self._metadata_cache = data
        self._metadata_hash = compute_payload_hash(data)
        self._metadata_last_fetched = now
        return data

    def iter_members(self, *, since_utc: Optional[str] = None) -> Iterator[Dict[str, Any]]:
        page = 1
        while True:
            params: Dict[str, Any] = {"page": page}
            if since_utc:
                params["updated_since"] = since_utc
            payload = self._request_json(self._members_path, params=params)
            records = (
                payload.get("records")
                or payload.get("data")
                or payload.get("results")
                or payload.get("members")
                or []
            )
            if not isinstance(records, list):
                raise ValueError("Expected list of members in Orchard response.")
            if not records:
                break
            snapshot_date = payload.get("snapshot_date")
            schema_version = payload.get("schema_version")
            for item in records:
                if not isinstance(item, dict):
                    yield item
                    continue
                enriched = dict(item)
                if snapshot_date and "snapshot_date" not in enriched and "event_time" not in enriched and "source_updated_at" not in enriched:
                    enriched["snapshot_date"] = snapshot_date
                if schema_version and "schema_version" not in enriched:
                    enriched["schema_version"] = schema_version
                yield enriched

            total_pages = payload.get("total_pages")
            total = payload.get("total")
            page_size = payload.get("page_size")
            has_next = bool(payload.get("next_page") or payload.get("next") or payload.get("has_more"))
            if not has_next and isinstance(total_pages, int) and page < total_pages:
                has_next = True
            if (
                not has_next
                and isinstance(total, int)
                and isinstance(page_size, int)
                and page_size > 0
                and page * page_size < total
            ):
                has_next = True
            if has_next:
                page += 1
            else:
                break

    def fetch_recent_claims(self, *, since_utc: Optional[str] = None) -> List[Dict[str, Any]]:
        params: Dict[str, Any] = {}
        if since_utc:
            params["since"] = since_utc
        payload = self._request_json(self._claims_path, params=params)
        claims = (
            payload.get("records")
            or payload.get("data")
            or payload.get("results")
            or payload.get("claims")
            or []
        )
        if not isinstance(claims, list):
            raise ValueError("Expected list of claims in Orchard response.")
        schema_version = payload.get("schema_version")
        if not schema_version:
            return claims
        return [
            {**c, "schema_version": schema_version}
            if isinstance(c, dict) and "schema_version" not in c
            else c
            for c in claims
        ]


def build_orchard_http_client() -> OrchardHTTPClient:
    """Shared factory building an OrchardHTTPClient from Django settings."""
    return OrchardHTTPClient(
        base_url=settings.ORCHARD_BASE_URL,
        api_token=settings.ORCHARD_API_TOKEN,
        rate_limit_rps=settings.ORCHARD_RATE_LIMIT_RPS,
        max_retries=settings.ORCHARD_MAX_RETRIES,
        timeout_seconds=settings.ORCHARD_TIMEOUT_SECONDS,
        metadata_cooldown_seconds=settings.ORCHARD_METADATA_COOLDOWN_SECONDS,
    )


class OrchardFileClient:
    """Offline file-based adapter for local sample JSON exports or attached build-stage files."""

    def __init__(self, data_dir: Path) -> None:
        self._data_dir = Path(data_dir)
        self._metadata_hash: Optional[str] = None

    @property
    def metadata_hash(self) -> Optional[str]:
        return self._metadata_hash

    def _load_records(self, pattern: str, fallback_key: str) -> Iterator[Dict[str, Any]]:
        for path in sorted(self._data_dir.glob(pattern)):
            payload = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(payload, list):
                rows = payload
                snapshot_date = None
                schema_version = None
            else:
                rows = (
                    payload.get("records")
                    or payload.get("data")
                    or payload.get("results")
                    or payload.get(fallback_key)
                    or []
                )
                snapshot_date = payload.get("snapshot_date")
                schema_version = payload.get("schema_version")
            for item in rows:
                if not isinstance(item, dict):
                    yield item
                    continue
                enriched = dict(item)
                if (
                    snapshot_date
                    and "snapshot_date" not in enriched
                    and "event_time" not in enriched
                    and "source_updated_at" not in enriched
                ):
                    enriched["snapshot_date"] = snapshot_date
                if schema_version and "schema_version" not in enriched:
                    enriched["schema_version"] = schema_version
                yield enriched

    def fetch_metadata(self) -> Optional[Dict[str, Any]]:
        metadata_path = self._data_dir / "metadata.json"
        if not metadata_path.exists():
            return None
        data = json.loads(metadata_path.read_text(encoding="utf-8"))
        self._metadata_hash = compute_payload_hash(data)
        return data

    def iter_members(self, *, since_utc: Optional[str] = None) -> Iterator[Dict[str, Any]]:
        return self._load_records("members*.json", "members")

    def fetch_recent_claims(self, *, since_utc: Optional[str] = None) -> List[Dict[str, Any]]:
        return list(self._load_records("*claims*.json", "claims"))
