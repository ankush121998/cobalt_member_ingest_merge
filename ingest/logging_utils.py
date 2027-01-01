from __future__ import annotations

import hashlib
import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, FrozenSet, Optional

# Explicit allowlist of non-PHI structured log keys (deny-by-default).
ALLOWED_LOG_KEYS: FrozenSet[str] = frozenset(
    {
        "event",
        "correlation_id",
        "tenant_id",
        "source",
        "record_type",
        "opaque_id_hash",
        "field_name",
        "field_names",
        "error_code",
        "counts",
        "duration_ms",
        "status_code",
        "schema_hash",
        "run_id",
        "mode",
        "measure_code",
        "action",
        "retry_attempt",
        "retry_after_seconds",
    }
)


def new_correlation_id() -> str:
    return str(uuid.uuid4())


def hash_identifier(value: str) -> str:
    """One-way truncated SHA-256 digest safe for correlation in server-side logs."""
    return hashlib.sha256(value.encode("utf-8")).hexdigest()[:16]


class RedactedJSONFormatter(logging.Formatter):
    """Formats server logs as single-line JSON containing only allowlisted non-PHI keys."""

    def format(self, record: logging.LogRecord) -> str:
        payload: Dict[str, Any] = {
            "timestamp_utc": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        extra = getattr(record, "safe_fields", None)
        if isinstance(extra, dict):
            for key, val in extra.items():
                if key in ALLOWED_LOG_KEYS:
                    payload[key] = val
        return json.dumps(payload, default=str, sort_keys=True)


def log_safe(
    logger: logging.Logger,
    level: int,
    message: str,
    *,
    event: Optional[str] = None,
    **fields: Any,
) -> None:
    """Emit a structured log record while silently stripping any non-allowlisted keys."""
    safe_fields: Dict[str, Any] = {}
    if event is not None:
        safe_fields["event"] = event
    for key, val in fields.items():
        if key in ALLOWED_LOG_KEYS:
            safe_fields[key] = val
    logger.log(level, message, extra={"safe_fields": safe_fields})
