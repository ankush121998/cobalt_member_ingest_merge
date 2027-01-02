from __future__ import annotations

import httpx

from ingest.services.orchard_client import OrchardHTTPClient, TokenBucketRateLimiter


class FakeClock:
    def __init__(self) -> None:
        self.now = 100.0
        self.sleeps = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def test_rate_limiter_enforces_3_rps() -> None:
    fc = FakeClock()
    limiter = TokenBucketRateLimiter(rate_per_second=3.0, clock=fc.clock, sleeper=fc.sleep)
    limiter.acquire()
    wait_2 = limiter.acquire()
    wait_3 = limiter.acquire()

    assert wait_2 == 0.3333333333333333 or abs(wait_2 - 1.0 / 3.0) < 1e-6
    assert abs(wait_3 - 1.0 / 3.0) < 1e-6


def test_http_client_retries_429_and_caches_metadata() -> None:
    fc = FakeClock()
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        if request.url.path == "/v1/metadata":
            return httpx.Response(200, json={"fields": {"member_key": "str"}})
        if request.url.path == "/v1/claims/recent":
            if calls.count("/v1/claims/recent") == 1:
                return httpx.Response(429, headers={"Retry-After": "2"}, json={"detail": "slow"})
            return httpx.Response(200, json={"results": [{"claim_id": "C1"}]})
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    http_client = httpx.Client(base_url="https://orchard.test", transport=transport)
    client = OrchardHTTPClient(
        "https://orchard.test",
        http_client=http_client,
        clock=fc.clock,
        sleeper=fc.sleep,
        metadata_cooldown_seconds=900,
    )

    m1 = client.fetch_metadata()
    m2 = client.fetch_metadata()  # within cooldown -> cached
    assert m1 == m2
    assert calls.count("/v1/metadata") == 1

    claims = client.fetch_recent_claims()
    assert claims == [{"claim_id": "C1"}]
    assert 2.0 in fc.sleeps
    assert calls.count("/v1/claims/recent") == 2


def test_http_client_paginates_members() -> None:
    fc = FakeClock()

    def handler(request: httpx.Request) -> httpx.Response:
        page = request.url.params.get("page")
        if page == "1":
            return httpx.Response(200, json={"results": [{"member_key": "M1"}], "next": True})
        return httpx.Response(200, json={"results": [{"member_key": "M2"}], "next": False})

    http_client = httpx.Client(base_url="https://orchard.test", transport=httpx.MockTransport(handler))
    client = OrchardHTTPClient(
        "https://orchard.test",
        http_client=http_client,
        clock=fc.clock,
        sleeper=fc.sleep,
    )
    rows = list(client.iter_members())
    assert [r["member_key"] for r in rows] == ["M1", "M2"]


def test_http_client_supports_total_pages_and_non_json_error() -> None:
    import pytest

    fc = FakeClock()

    def handler(request: httpx.Request) -> httpx.Response:
        page = request.url.params.get("page")
        if request.url.path == "/v1/claims/recent":
            return httpx.Response(200, text="<html>oops</html>")
        if page == "1":
            return httpx.Response(200, json={"results": [{"member_key": "M1"}], "total_pages": 2})
        return httpx.Response(200, json={"results": [{"member_key": "M2"}], "total_pages": 2})

    http_client = httpx.Client(base_url="https://orchard.test", transport=httpx.MockTransport(handler))
    client = OrchardHTTPClient(
        "https://orchard.test",
        http_client=http_client,
        clock=fc.clock,
        sleeper=fc.sleep,
    )
    assert [r["member_key"] for r in client.iter_members()] == ["M1", "M2"]
    with pytest.raises(ValueError, match="Invalid JSON"):
        client.fetch_recent_claims()


def test_http_client_context_manager_closes_owned_client() -> None:
    client = OrchardHTTPClient("https://orchard.test")
    with client as ctx:
        assert ctx._client.is_closed is False
    assert client._client.is_closed is True


def test_file_client_loads_recent_claims_filename(tmp_path) -> None:
    import json
    from ingest.services.orchard_client import OrchardFileClient

    (tmp_path / "recent_claims.json").write_text(
        json.dumps([{"claim_id": "RC-1"}]), encoding="utf-8"
    )
    client = OrchardFileClient(tmp_path)
    assert client.fetch_recent_claims() == [{"claim_id": "RC-1"}]


def test_http_client_reads_real_data_envelope_and_snapshot_date() -> None:
    fc = FakeClock()

    def handler(request: httpx.Request) -> httpx.Response:
        page = request.url.params.get("page")
        if page == "1":
            return httpx.Response(
                200,
                json={
                    "snapshot_date": "2026-12-21",
                    "next_page": "/v1/members?page=2",
                    "data": [{"member_key": "SYN-M-1"}],
                },
            )
        return httpx.Response(
            200,
            json={
                "snapshot_date": "2026-12-21",
                "next_page": None,
                "data": [{"member_key": "SYN-M-2"}],
            },
        )

    http_client = httpx.Client(base_url="https://orchard.test", transport=httpx.MockTransport(handler))
    client = OrchardHTTPClient(
        "https://orchard.test", http_client=http_client, clock=fc.clock, sleeper=fc.sleep
    )
    rows = list(client.iter_members())
    assert [r["member_key"] for r in rows] == ["SYN-M-1", "SYN-M-2"]
    assert all(r["snapshot_date"] == "2026-12-21" for r in rows)


def test_http_client_supports_v2_claims_records_envelope_and_custom_paths() -> None:
    fc = FakeClock()
    seen_paths = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        if request.url.path == "/v2/members":
            return httpx.Response(
                200,
                json={"schema_version": "2.0", "records": [{"member_id": "SYN-M-9"}]},
            )
        return httpx.Response(
            200,
            json={"schema_version": "2.0", "records": [{"claim_id": "CL-1"}]},
        )

    http_client = httpx.Client(base_url="https://orchard.test", transport=httpx.MockTransport(handler))
    client = OrchardHTTPClient(
        "https://orchard.test",
        members_path="/v2/members",
        claims_path="/v2/claims/recent",
        http_client=http_client,
        clock=fc.clock,
        sleeper=fc.sleep,
    )
    members = list(client.iter_members())
    claims = client.fetch_recent_claims()
    assert seen_paths == ["/v2/members", "/v2/claims/recent"]
    assert members == [{"member_id": "SYN-M-9", "schema_version": "2.0"}]
    assert claims == [{"claim_id": "CL-1", "schema_version": "2.0"}]
