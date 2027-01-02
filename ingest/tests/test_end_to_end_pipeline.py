from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional

import pytest
from django.test import override_settings
from rest_framework.test import APIClient

from ingest.models import (
    AuditLog,
    CareGap,
    ConsentEvent,
    DLQRecord,
    GoldenMember,
    MemberLink,
    RawRecord,
    ReviewQueueItem,
    Tenant,
)
from ingest.adapters.orchard_adapter import parse_member_record
from ingest.services.consent import apply_consent_event
from ingest.services.ingest_pipeline import run_ingest_pipeline
from ingest.services.merger import merge_member_into_golden
from ingest.services.orchard_client import OrchardFileClient

TEST_KEYS = {
    "cobalt-agent": {"tenant_id": "cobalt-springs", "actor": "agent-1", "role": "agent"},
    "cobalt-admin": {"tenant_id": "cobalt-springs", "actor": "admin-1", "role": "admin"},
    "other-agent": {"tenant_id": "other-plan", "actor": "agent-2", "role": "agent"},
}


class InMemoryOrchardClient:
    def __init__(
        self,
        *,
        members: List[Dict[str, Any]],
        claims: Optional[List[Dict[str, Any]]] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        self._members = members
        self._claims = claims or []
        self._metadata = metadata or {"fields": {"member_key": "str"}}
        self.metadata_hash = "test-hash"

    def fetch_metadata(self) -> Optional[Dict[str, Any]]:
        self.metadata_calls = getattr(self, "metadata_calls", 0) + 1
        return self._metadata

    def iter_members(self, *, since_utc: Optional[str] = None) -> Iterator[Dict[str, Any]]:
        return iter(self._members)

    def fetch_recent_claims(self, *, since_utc: Optional[str] = None) -> List[Dict[str, Any]]:
        return list(self._claims)


@pytest.mark.django_db
def test_sample_data_ingest_is_idempotent_and_handles_all_edge_cases() -> None:
    sample_dir = Path(__file__).resolve().parent.parent.parent / "sample_data"
    client = OrchardFileClient(sample_dir)

    first = run_ingest_pipeline(tenant_id="cobalt-springs", client=client, mode="file")
    assert first["status"] == "completed"
    # 7 valid members (Maya x2, Elena x2, Arthur x1, Arjun x1, Maya EHR x1) + 1 bad member DLQ
    # 4 valid claims + 1 bad claim DLQ
    assert first["counts"]["dlq_count"] == 2
    assert "experimental_extra_field" in first["counts"]["unknown_field_names"]

    # Golden records: Maya (merged across orchard + orchard_ehr), Elena, Arthur, Arjun -> 4
    assert GoldenMember.objects.filter(tenant_id="cobalt-springs").count() == 4
    # Household phone/address sharing between Maya Rao and Arjun Rao queued for review, NOT merged
    assert ReviewQueueItem.objects.filter(
        tenant_id="cobalt-springs", reason_code="shared_contact_not_merged"
    ).count() == 1

    # Maya: phone from newer +05:30 timestamp (2026-12-21T20:30Z > 2026-12-20T14:00Z), email from orchard_ehr
    maya = GoldenMember.objects.get(tenant_id="cobalt-springs", first_name="Maya")
    assert maya.phone == "5551009999"
    assert maya.email == "maya.new@example.invalid"
    assert MemberLink.objects.filter(tenant_id="cobalt-springs", golden_member=maya).count() == 2

    # Maya BCS-E closed by paid claim SYN-C-5001; COL-E stays open because SYN-C-5002 was denied
    bcs = CareGap.objects.get(golden_member=maya, measure_code="BCS-E")
    col = CareGap.objects.get(golden_member=maya, measure_code="COL-E")
    assert bcs.status == "closed"
    assert bcs.qualifying_claim_id == "SYN-C-5001"
    assert col.status == "open"

    # Arjun COL-E reopened after SYN-C-5003 paid then reversed
    arjun = GoldenMember.objects.get(tenant_id="cobalt-springs", first_name="Arjun")
    arjun_col = CareGap.objects.get(golden_member=arjun, measure_code="COL-E")
    assert arjun_col.status == "open"
    assert arjun_col.qualifying_claim_id == ""

    # Elena opt-out is sticky even though 2026-12-25 record had do_not_contact=False
    elena = GoldenMember.objects.get(tenant_id="cobalt-springs", first_name="Elena")
    assert elena.do_not_contact is True

    # Arthur is deceased
    arthur = GoldenMember.objects.get(tenant_id="cobalt-springs", first_name="Arthur")
    assert arthur.enrollment_status == "deceased"

    # Second run is completely idempotent (0 new raw records inserted, DLQ not duplicated)
    raw_before = RawRecord.objects.count()
    dlq_before = DLQRecord.objects.count()
    second = run_ingest_pipeline(tenant_id="cobalt-springs", client=client, mode="file")
    assert second["counts"]["members_raw_new"] == 0
    assert second["counts"]["claims_raw_new"] == 0
    assert RawRecord.objects.count() == raw_before
    assert DLQRecord.objects.count() == dlq_before


@pytest.mark.django_db
def test_out_of_order_event_time_and_sticky_deceased_lock() -> None:
    newer = {
        "member_key": "SYN-M-77",
        "source": "orchard",
        "event_time": "2026-12-28T10:00:00Z",
        "first_name": "Sam",
        "last_name": "Lee",
        "dob": "1968-03-04",
        "phone": "555-777-8888",
        "enrollment_status": "deceased",
    }
    older = {
        "member_key": "SYN-M-77",
        "source": "orchard",
        "event_time": "2026-12-20T10:00:00Z",
        "first_name": "Sam",
        "last_name": "Lee",
        "dob": "1968-03-04",
        "phone": "555-111-2222",
        "enrollment_status": "active",
    }
    # Newer arrives BEFORE older -> older must NOT overwrite phone or resurrect deceased
    run_ingest_pipeline(
        tenant_id="cobalt-springs",
        client=InMemoryOrchardClient(members=[newer, older]),
    )
    sam = GoldenMember.objects.get(tenant_id="cobalt-springs", first_name="Sam")
    assert sam.phone == "5557778888"
    assert sam.enrollment_status == "deceased"

    # Even a newer active batch must NOT clear deceased lock
    even_newer_active = dict(newer, event_time="2026-12-30T10:00:00Z", enrollment_status="active")
    run_ingest_pipeline(
        tenant_id="cobalt-springs",
        client=InMemoryOrchardClient(members=[even_newer_active]),
    )
    sam.refresh_from_db()
    assert sam.enrollment_status == "deceased"


@pytest.mark.django_db
def test_multi_claim_reversal_and_orphan_claim_replay() -> None:
    # Batch 1: claim arrives BEFORE member record
    claim_c1_paid = {
        "claim_id": "C-1",
        "member_key": "SYN-M-88",
        "source": "orchard",
        "measure": "BCS-E",
        "claim_status": "paid",
        "qualifying": True,
        "event_time": "2026-12-20T10:00:00Z",
    }
    run_ingest_pipeline(
        tenant_id="cobalt-springs",
        client=InMemoryOrchardClient(members=[], claims=[claim_c1_paid]),
    )
    assert ReviewQueueItem.objects.filter(
        reason_code="orphan_claim_waiting_for_member", status="open"
    ).count() == 1

    # Batch 2: member arrives -> orphan claim replays and closes BCS-E
    member = {
        "member_key": "SYN-M-88",
        "source": "orchard",
        "event_time": "2026-12-19T10:00:00Z",
        "first_name": "Nora",
        "last_name": "Kim",
        "dob": "1975-09-09",
        "care_gaps": [{"measure": "BCS-E", "status": "open", "event_time": "2026-12-19T10:00:00Z"}],
    }
    run_ingest_pipeline(
        tenant_id="cobalt-springs",
        client=InMemoryOrchardClient(members=[member]),
    )
    nora = GoldenMember.objects.get(tenant_id="cobalt-springs", first_name="Nora")
    gap = CareGap.objects.get(golden_member=nora, measure_code="BCS-E")
    assert gap.status == "closed"
    assert gap.qualifying_claim_id == "C-1"

    # Batch 3: second paid claim C-2 + reversal of C-1 -> stays CLOSED because C-2 remains
    c2_paid = {
        "claim_id": "C-2",
        "member_key": "SYN-M-88",
        "source": "orchard",
        "measure": "BCS-E",
        "claim_status": "paid",
        "qualifying": True,
        "event_time": "2026-12-21T10:00:00Z",
    }
    c1_rev = dict(claim_c1_paid, claim_status="reversed", event_time="2026-12-22T10:00:00Z")
    run_ingest_pipeline(
        tenant_id="cobalt-springs",
        client=InMemoryOrchardClient(members=[], claims=[c2_paid, c1_rev]),
    )
    gap.refresh_from_db()
    assert gap.status == "closed"
    assert gap.qualifying_claim_id == "C-2"

    # Batch 4: reversal of C-2 -> NOW reopens because no paid claim remains
    c2_rev = dict(c2_paid, claim_status="reversed", event_time="2026-12-23T10:00:00Z")
    run_ingest_pipeline(
        tenant_id="cobalt-springs",
        client=InMemoryOrchardClient(members=[], claims=[c2_rev]),
    )
    gap.refresh_from_db()
    assert gap.status == "open"


@pytest.mark.django_db
def test_circuit_breaker_halts_corrupted_batch() -> None:
    bad_rows = [{"member_key": f"BAD-{i}"} for i in range(12)]  # missing event_time
    result = run_ingest_pipeline(
        tenant_id="cobalt-springs",
        client=InMemoryOrchardClient(members=bad_rows),
        circuit_breaker_ratio=0.5,
        min_records_for_breaker=10,
    )
    assert result["status"] == "aborted_circuit_breaker"
    assert DLQRecord.objects.count() == 12
    assert GoldenMember.objects.count() == 0


@pytest.mark.django_db
@override_settings(TENANT_API_KEYS=TEST_KEYS)
def test_api_tenant_isolation_allowlist_and_realtime_sticky_consent() -> None:
    sample_dir = Path(__file__).resolve().parent.parent.parent / "sample_data"
    run_ingest_pipeline(
        tenant_id="cobalt-springs", client=OrchardFileClient(sample_dir), mode="file"
    )
    maya = GoldenMember.objects.get(tenant_id="cobalt-springs", first_name="Maya")

    api = APIClient()

    # Unauthenticated fails closed
    assert api.get(f"/v1/members/{maya.golden_id}").status_code == 401

    # Cross-tenant lookup returns 404
    api.credentials(HTTP_AUTHORIZATION="Bearer other-agent")
    assert api.get(f"/v1/members/{maya.golden_id}").status_code == 404

    # Authorized lookup uses explicit allowlist (unknown additive field MUST NOT leak)
    api.credentials(HTTP_AUTHORIZATION="Bearer cobalt-agent")
    resp = api.get(f"/v1/members/{maya.golden_id}")
    assert resp.status_code == 200
    body = json.loads(resp.content)
    assert "experimental_extra_field" not in body
    assert "must-not-leak-to-agent" not in resp.content.decode("utf-8")
    assert body["outreach_eligible"] is True

    # Eligible COL-E queue includes Maya and Arjun, excludes Elena (opt-out) and Arthur (deceased)
    q_resp = api.get("/v1/outreach/eligible?measure=COL-E&limit=1")
    assert q_resp.status_code == 200
    q_body = json.loads(q_resp.content)
    assert q_body["has_more"] is True
    assert q_body["next_cursor"] is not None
    q_page2 = api.get(f"/v1/outreach/eligible?measure=COL-E&limit=10&cursor={q_body['next_cursor']}")
    assert q_page2.status_code == 200
    combined_names = {
        r["first_name"] for r in (q_body["results"] + json.loads(q_page2.content)["results"])
    }
    assert combined_names == {"Maya", "Arjun"}

    # Real-time opt-out immediately blocks Maya on the very next read
    c_resp = api.post(
        f"/v1/members/{maya.golden_id}/consent",
        data={"action": "opt_out", "channel": "phone", "reason": "member requested stop"},
        format="json",
    )
    assert c_resp.status_code == 200
    assert json.loads(c_resp.content)["do_not_contact"] is True

    after_opt_out = json.loads(api.get(f"/v1/members/{maya.golden_id}").content)
    assert after_opt_out["outreach_eligible"] is False
    assert "do_not_contact" in after_opt_out["suppression_reasons"]

    # Explicit re_opt_in without reason is rejected
    assert (
        api.post(
            f"/v1/members/{maya.golden_id}/consent",
            data={"action": "re_opt_in", "channel": "phone"},
            format="json",
        ).status_code
        == 400
    )

    # Explicit audited re_opt_in succeeds and writes ConsentEvent + AuditLog
    re_resp = api.post(
        f"/v1/members/{maya.golden_id}/consent",
        data={"action": "re_opt_in", "channel": "portal", "reason": "member opted back in"},
        format="json",
    )
    assert re_resp.status_code == 200
    assert ConsentEvent.objects.filter(golden_member=maya).count() == 2
    assert AuditLog.objects.filter(tenant_id="cobalt-springs").exists()

    # Non-admin agent token cannot trigger ingest run
    assert api.post("/v1/ingest/run", data={"mode": "file"}, format="json").status_code == 403

    # Admin cannot pass disallowed directory like "config"
    api.credentials(HTTP_AUTHORIZATION="Bearer cobalt-admin")
    assert (
        api.post(
            "/v1/ingest/run", data={"mode": "file", "data_dir": "config"}, format="json"
        ).status_code
        == 400
    )


@pytest.mark.django_db
def test_merger_row_lock_never_clobbers_realtime_opt_out() -> None:
    member_rec = parse_member_record(
        {
            "member_key": "SYN-RACE-1",
            "source": "orchard",
            "event_time": "2026-12-20T10:00:00Z",
            "first_name": "Race",
            "last_name": "Test",
            "dob": "1972-01-01",
            "phone": "555-000-1111",
            "contact_prefs": {"do_not_contact": False},
        }
    )
    run_ingest_pipeline(
        tenant_id="cobalt-springs",
        client=InMemoryOrchardClient(
            members=[member_rec.raw_payload],
        ),
    )
    stale_snapshot = GoldenMember.objects.get(tenant_id="cobalt-springs", first_name="Race")
    assert stale_snapshot.do_not_contact is False

    # Simulate concurrent real-time opt-out committing while batch holds stale_snapshot
    apply_consent_event(
        tenant_id="cobalt-springs",
        golden_id=stale_snapshot.golden_id,
        action="opt_out",
        channel="phone",
        actor="agent-1",
        reason="opt out during batch",
        correlation_id="race-corr",
    )

    newer_batch_rec = parse_member_record(
        {
            "member_key": "SYN-RACE-1",
            "source": "orchard",
            "event_time": "2026-12-25T10:00:00Z",
            "first_name": "Race",
            "last_name": "Test",
            "dob": "1972-01-01",
            "phone": "555-999-8888",
            "contact_prefs": {"do_not_contact": False},
        }
    )
    merge_member_into_golden(stale_snapshot, newer_batch_rec)

    fresh = GoldenMember.objects.get(pk=stale_snapshot.pk)
    assert fresh.phone == "5559998888"
    assert fresh.do_not_contact is True  # real-time opt-out MUST survive!


@pytest.mark.django_db
@override_settings(TENANT_API_KEYS=TEST_KEYS)
def test_out_of_order_re_opt_in_rejected_with_409() -> None:
    member = {
        "member_key": "SYN-ORD-1",
        "source": "orchard",
        "event_time": "2026-12-20T10:00:00Z",
        "first_name": "Grace",
        "last_name": "Park",
        "dob": "1976-04-04",
    }
    run_ingest_pipeline(tenant_id="cobalt-springs", client=InMemoryOrchardClient(members=[member]))
    grace = GoldenMember.objects.get(tenant_id="cobalt-springs", first_name="Grace")

    api = APIClient()
    api.credentials(HTTP_AUTHORIZATION="Bearer cobalt-agent")

    assert (
        api.post(
            f"/v1/members/{grace.golden_id}/consent",
            data={
                "action": "opt_out",
                "channel": "phone",
                "reason": "stop",
                "event_time": "2026-12-28T10:00:00Z",
            },
            format="json",
        ).status_code
        == 200
    )

    # Delayed re_opt_in with older event_time MUST be rejected (409)
    stale_re = api.post(
        f"/v1/members/{grace.golden_id}/consent",
        data={
            "action": "re_opt_in",
            "channel": "portal",
            "reason": "delayed old event",
            "event_time": "2026-12-25T10:00:00Z",
        },
        format="json",
    )
    assert stale_re.status_code == 409
    grace.refresh_from_db()
    assert grace.do_not_contact is True


@pytest.mark.django_db
def test_orphan_claim_replayed_when_second_source_links_to_existing_golden() -> None:
    base_member = {
        "member_key": "SYN-M-200",
        "source": "orchard",
        "event_time": "2026-12-20T10:00:00Z",
        "first_name": "Liam",
        "last_name": "Chen",
        "dob": "1971-06-15",
        "care_gaps": [{"measure": "COL-E", "status": "open", "event_time": "2026-12-20T10:00:00Z"}],
    }
    orphan_ehr_claim = {
        "claim_id": "EHR-C-99",
        "member_key": "SYN-EHR-200",
        "source": "orchard_ehr",
        "measure": "COL-E",
        "claim_status": "paid",
        "qualifying": True,
        "event_time": "2026-12-21T10:00:00Z",
    }
    run_ingest_pipeline(
        tenant_id="cobalt-springs",
        source_name="orchard",
        client=InMemoryOrchardClient(members=[base_member]),
    )
    run_ingest_pipeline(
        tenant_id="cobalt-springs",
        source_name="orchard_ehr",
        client=InMemoryOrchardClient(members=[], claims=[orphan_ehr_claim]),
    )
    assert ReviewQueueItem.objects.filter(
        source="orchard_ehr", reason_code="orphan_claim_waiting_for_member", status="open"
    ).count() == 1

    # Second-source member arrives -> links to EXISTING Liam (is_new=False, is_new_link=True)
    ehr_member = {
        "member_key": "SYN-EHR-200",
        "source": "orchard_ehr",
        "event_time": "2026-12-22T10:00:00Z",
        "first_name": "Liam",
        "last_name": "Chen",
        "dob": "1971-06-15",
    }
    res = run_ingest_pipeline(
        tenant_id="cobalt-springs",
        source_name="orchard_ehr",
        client=InMemoryOrchardClient(members=[ehr_member]),
    )
    assert res["counts"]["orphan_claims_replayed"] == 1
    liam = GoldenMember.objects.get(tenant_id="cobalt-springs", first_name="Liam")
    col = CareGap.objects.get(golden_member=liam, measure_code="COL-E")
    assert col.status == "closed"
    assert col.qualifying_claim_id == "EHR-C-99"


@pytest.mark.django_db
def test_circuit_breaker_skips_metadata_refresh() -> None:
    bad_rows = [{"member_key": f"BAD-{i}", "extra_unknown": "x"} for i in range(11)]
    good_row = {
        "member_key": "OK-1",
        "event_time": "2026-12-20T10:00:00Z",
        "extra_unknown": "x",
    }
    client = InMemoryOrchardClient(members=bad_rows + [good_row])
    res = run_ingest_pipeline(
        tenant_id="cobalt-springs",
        client=client,
        circuit_breaker_ratio=0.5,
        min_records_for_breaker=10,
    )
    assert res["status"] == "aborted_circuit_breaker"
    assert client.metadata_calls == 1  # initial fetch only; no wasted drift refresh


@pytest.mark.django_db
@override_settings(TENANT_API_KEYS=TEST_KEYS)
def test_inactive_tenant_is_rejected() -> None:
    from ingest.authentication import clear_tenant_active_cache

    clear_tenant_active_cache()
    Tenant.objects.create(tenant_id="cobalt-springs", name="Cobalt", is_active=False)
    api = APIClient()
    api.credentials(HTTP_AUTHORIZATION="Bearer cobalt-agent")
    assert api.get("/v1/outreach/eligible?measure=BCS-E").status_code == 401
    clear_tenant_active_cache()


@pytest.mark.django_db
@override_settings(TENANT_API_KEYS=TEST_KEYS)
def test_health_ready_search_admin_status_and_metrics() -> None:
    sample_dir = Path(__file__).resolve().parent.parent.parent / "sample_data"
    run_ingest_pipeline(
        tenant_id="cobalt-springs", client=OrchardFileClient(sample_dir), mode="file"
    )

    api = APIClient()
    root_resp = api.get("/")
    assert root_resp.status_code == 200
    assert json.loads(root_resp.content)["status"] == "ok"
    assert api.get("/health").status_code == 200
    assert json.loads(api.get("/health").content) == {"status": "ok"}

    ready = api.get("/ready")
    assert ready.status_code == 200
    assert json.loads(ready.content) == {"status": "ready", "database": "ok"}

    # POST search keeps PHI out of URLs and stays strictly tenant-scoped
    api.credentials(HTTP_AUTHORIZATION="Bearer cobalt-agent")
    s_resp = api.post(
        "/v1/members/search",
        data={"phone": "(555) 100-9999", "measure": "COL-E", "outreach_eligible": True},
        format="json",
    )
    assert s_resp.status_code == 200
    s_body = json.loads(s_resp.content)
    assert {r["first_name"] for r in s_body["results"]} == {"Maya", "Arjun"}
    assert "experimental_extra_field" not in s_resp.content.decode("utf-8")

    # Other tenant gets zero matches for same search criteria
    api.credentials(HTTP_AUTHORIZATION="Bearer other-agent")
    other_search = api.post("/v1/members/search", data={"last_name": "Rao"}, format="json")
    assert other_search.status_code == 200
    assert json.loads(other_search.content)["results"] == []

    # Agent cannot access admin status or Prometheus metrics
    api.credentials(HTTP_AUTHORIZATION="Bearer cobalt-agent")
    assert api.get("/v1/admin/status").status_code == 403
    assert api.get("/metrics").status_code == 403

    # Admin status & metrics return strictly PHI-free aggregates
    api.credentials(HTTP_AUTHORIZATION="Bearer cobalt-admin")
    st = api.get("/v1/admin/status")
    assert st.status_code == 200
    st_text = st.content.decode("utf-8")
    st_json = json.loads(st_text)
    assert st_json["counts"]["golden_members"] == 4
    assert st_json["counts"]["suppressed_do_not_contact"] == 1
    assert st_json["counts"]["suppressed_deceased"] == 1
    assert "Maya" not in st_text and "5551009999" not in st_text

    mt = api.get("/metrics")
    assert mt.status_code == 200
    mt_text = mt.content.decode("utf-8")
    assert 'cobalt_golden_members_total{tenant="cobalt-springs"} 4' in mt_text
    assert "Maya" not in mt_text


@pytest.mark.django_db
@override_settings(TENANT_API_KEYS=TEST_KEYS)
def test_real_attached_exports_ingest_idempotency_and_outcomes() -> None:
    real_dir = Path(__file__).resolve().parent.parent.parent / "data"
    client = OrchardFileClient(real_dir)

    r1 = run_ingest_pipeline(tenant_id="cobalt-springs", client=client, mode="file")
    assert r1["status"] == "completed"
    # 112 v1 members + 6 v2 records (5 overlapping/duplicate + 1 new SYN-M-900417) = 118 seen
    assert r1["counts"]["members_seen"] == 118
    assert r1["counts"]["members_raw_new"] == 118
    assert r1["counts"]["claims_seen"] == 4
    assert r1["counts"]["claims_raw_new"] == 4
    assert r1["counts"]["dlq_count"] == 0
    assert r1["counts"]["golden_members_created"] == 113  # 112 v1 + 1 new v2 (Lenora Quillfeather)
    assert r1["counts"]["unknown_field_names"] == []

    # Second run is 100% idempotent
    r2 = run_ingest_pipeline(tenant_id="cobalt-springs", client=client, mode="file")
    assert r2["counts"]["members_raw_new"] == 0
    assert r2["counts"]["claims_raw_new"] == 0
    assert r2["counts"]["golden_members_created"] == 0
    assert r2["counts"]["golden_members_updated"] == 0

    # Verify exact data quality counts across combined v1 + v2 exports
    qs = GoldenMember.objects.filter(tenant_id="cobalt-springs")
    assert qs.count() == 113
    # 7 v1 opt-outs + 1 new v2 revoked consent (SYN-M-092125) = 8
    assert qs.filter(do_not_contact=True).count() == 8
    assert qs.filter(enrollment_status="deceased").count() == 3
    assert qs.filter(enrollment_status="pending").count() == 4
    # 5 v1 invalid phones + 1 new v2 empty phone_e164 (SYN-M-900417) = 6
    assert qs.filter(phone_valid=False).count() == 6

    api = APIClient()
    api.credentials(HTTP_AUTHORIZATION="Bearer cobalt-agent")

    # 99 v1 eligible - 1 newly revoked (SYN-M-092125) + 1 new v2 eligible (SYN-M-900417) = 99
    elig = api.post(
        "/v1/members/search",
        data={"outreach_eligible": True, "limit": 200},
        format="json",
    )
    assert elig.status_code == 200
    assert len(json.loads(elig.content)["results"]) == 99

    # 1) Member in BOTH v1 & v2 (SYN-M-092125): null/omitted names preserved, v2 consent revoked suppresses!
    ashby_link = MemberLink.objects.get(
        tenant_id="cobalt-springs", source="orchard", member_key="SYN-M-092125"
    )
    ashby = json.loads(api.get(f"/v1/members/{ashby_link.golden_member_id}").content)
    assert ashby["first_name"] == "Francisco"
    assert ashby["last_name"] == "Ashby"
    assert ashby["risk_level"] == "High"
    assert ashby["phone"] == "8165550142"
    assert ashby["do_not_contact"] is True
    assert ashby["outreach_eligible"] is False
    assert "do_not_contact" in ashby["suppression_reasons"]
    assert ashby["last_contact_at_utc"] == "2026-11-30T20:00:00+00:00"
    assert ashby["last_contact_outcome"] == "no_answer"

    # 2) Stale v2 record (SYN-M-851460: 2026-12-18 < v1 2026-12-21): v1 wins on risk/phone/gap,
    #    while v2 populates previously-null last_contact_at
    iverson_link = MemberLink.objects.get(
        tenant_id="cobalt-springs", source="orchard", member_key="SYN-M-851460"
    )
    iverson = json.loads(api.get(f"/v1/members/{iverson_link.golden_member_id}").content)
    assert iverson["risk_level"] == "Very High"
    assert iverson["phone"] == "7135550174"
    assert {g["measure"]: g["status"] for g in iverson["care_gaps"]}["COL-E"] == "open"
    assert iverson["last_contact_at_utc"] == "2026-12-01T10:00:00+00:00"
    assert iverson["last_contact_outcome"] == "reached"

    # 3) Deceased stays locked even with v2 consent.outreach=granted (SYN-M-659452)
    meiling_link = MemberLink.objects.get(
        tenant_id="cobalt-springs", source="orchard", member_key="SYN-M-659452"
    )
    meiling = json.loads(api.get(f"/v1/members/{meiling_link.golden_member_id}").content)
    assert meiling["enrollment_status"] == "deceased"
    assert meiling["outreach_eligible"] is False
    assert "deceased" in meiling["suppression_reasons"]
    assert meiling["last_contact_outcome"] == "reached"  # v2 null did NOT wipe v1

    # 4) Newer v2 record with OLDER last_contact (SYN-M-338477): updates phone/risk, keeps newer v1 contact time
    prewitt_link = MemberLink.objects.get(
        tenant_id="cobalt-springs", source="orchard", member_key="SYN-M-338477"
    )
    prewitt = json.loads(api.get(f"/v1/members/{prewitt_link.golden_member_id}").content)
    assert prewitt["risk_level"] == "Moderate"
    assert prewitt["phone"] == "8165550177"
    assert prewitt["last_contact_at_utc"] == "2026-12-26T06:00:00+00:00"
    assert prewitt["last_contact_outcome"] == "voicemail"

    # 5) Brand-new v2-only member (SYN-M-900417): empty phone_e164 flagged, preferred_language preserved
    lenora_link = MemberLink.objects.get(
        tenant_id="cobalt-springs", source="orchard", member_key="SYN-M-900417"
    )
    lenora = json.loads(api.get(f"/v1/members/{lenora_link.golden_member_id}").content)
    assert lenora["first_name"] == "Lenora"
    assert lenora["last_name"] == "Quillfeather"
    assert lenora["phone"] == ""
    assert lenora["phone_valid"] is False
    assert "invalid_or_missing_phone" in lenora["data_quality_flags"]
    assert lenora["preferred_language"] == "es"
    assert lenora["outreach_eligible"] is True

    # Contradictory prefs member SYN-M-732821 (phone=true, sms=true, do_not_contact=true) MUST be suppressed
    # and have both channel preferences cleared (most restrictive wins).
    elizabeth_link = MemberLink.objects.get(
        tenant_id="cobalt-springs", source="orchard", member_key="SYN-M-732821"
    )
    elizabeth_resp = json.loads(
        api.get(f"/v1/members/{elizabeth_link.golden_member_id}").content
    )
    assert elizabeth_resp["outreach_eligible"] is False
    assert "do_not_contact" in elizabeth_resp["suppression_reasons"]
    assert elizabeth_resp["contact_prefs"] == {
        "phone": False,
        "sms": False,
        "do_not_contact": True,
    }

    # Informational claims (AWV/FLU) must NOT close BCS-E or COL-E gaps
    ophelia_link = MemberLink.objects.get(
        tenant_id="cobalt-springs", source="orchard", member_key="SYN-M-837361"
    )
    ophelia_col = CareGap.objects.get(golden_member_id=ophelia_link.golden_member_id, measure_code="COL-E")
    assert ophelia_col.status == "open"

    # Persist an outreach outcome via POST /v1/members/<golden_id>/outcomes (metadata.json note)
    out_resp = api.post(
        f"/v1/members/{ophelia_link.golden_member_id}/outcomes",
        data={
            "outcome": "reached",
            "channel": "phone",
            "measure": "COL-E",
            "occurred_at": "2026-12-28T14:00:00-05:00",
        },
        format="json",
    )
    assert out_resp.status_code == 201
    updated_ophelia = json.loads(api.get(f"/v1/members/{ophelia_link.golden_member_id}").content)
    assert updated_ophelia["last_contact_outcome"] == "reached"
    assert updated_ophelia["last_contact_at_utc"] == "2026-12-28T19:00:00+00:00"


@pytest.mark.django_db
@override_settings(TENANT_API_KEYS=TEST_KEYS)
def test_v2_consent_most_restrictive_wins_and_preserves_channel_prefs() -> None:
    # Member 1: v1 has sms=True, phone=True, dnc=False. Newer v2 consent="granted" MUST preserve sms=True.
    v1_sms = {
        "member_key": "SYN-CONS-1",
        "source": "orchard",
        "event_time": "2026-12-20T10:00:00Z",
        "first_name": "Nora",
        "last_name": "Lee",
        "dob": "1970-01-01",
        "contact_prefs": {"phone": True, "sms": True, "do_not_contact": False},
    }
    v2_granted_newer = {
        "member_id": "SYN-CONS-1",
        "schema_version": "2.0",
        "source_updated_at": "2026-12-26T10:00:00Z",
        "risk_tier": "HIGH",
        "consent": {"outreach": "granted", "updated_at": "2026-12-26T10:00:00Z"},
        "last_contact": {"at": "2026-12-25T10:00:00Z", "outcome": "no_answer"},
    }
    # Newer last_contact timestamp with missing outcome MUST clear stale "no_answer".
    v2_newer_contact_no_outcome = {
        "member_id": "SYN-CONS-1",
        "schema_version": "2.0",
        "source_updated_at": "2026-12-27T10:00:00Z",
        "last_contact": {"at": "2026-12-27T09:00:00Z", "outcome": None},
    }
    # Same last_contact timestamp backfills missing outcome.
    v2_same_contact_with_outcome = {
        "member_id": "SYN-CONS-1",
        "schema_version": "2.0",
        "source_updated_at": "2026-12-27T11:00:00Z",
        "last_contact": {"at": "2026-12-27T09:00:00Z", "outcome": "reached"},
    }
    # Member 2: newer v1 dnc=False, OLDER v2 consent="revoked" -> most restrictive wins regardless of timestamp!
    v1_newer_open = {
        "member_key": "SYN-CONS-2",
        "source": "orchard",
        "event_time": "2026-12-28T10:00:00Z",
        "first_name": "Omar",
        "last_name": "Patel",
        "dob": "1968-02-02",
        "contact_prefs": {"phone": True, "sms": True, "do_not_contact": False},
    }
    v2_older_revoked = {
        "member_id": "SYN-CONS-2",
        "schema_version": "2.0",
        "source_updated_at": "2026-12-10T10:00:00Z",
        "consent": {"outreach": "revoked", "updated_at": "2026-12-10T10:00:00Z"},
    }
    # Newer v2 granted still MUST NOT undo revoked.
    v2_newest_granted = {
        "member_id": "SYN-CONS-2",
        "schema_version": "2.0",
        "source_updated_at": "2026-12-30T10:00:00Z",
        "consent": {"outreach": "granted", "updated_at": "2026-12-30T10:00:00Z"},
    }

    run_ingest_pipeline(
        tenant_id="cobalt-springs",
        client=InMemoryOrchardClient(
            members=[
                v1_sms,
                v2_granted_newer,
                v2_newer_contact_no_outcome,
                v2_same_contact_with_outcome,
                v1_newer_open,
                v2_older_revoked,
                v2_newest_granted,
            ]
        ),
    )
    nora = GoldenMember.objects.get(tenant_id="cobalt-springs", first_name="Nora")
    assert nora.do_not_contact is False
    assert nora.pref_phone is True
    assert nora.pref_sms is True  # preserved under v2 consent="granted"
    assert nora.last_contact_outcome == "reached"

    omar = GoldenMember.objects.get(tenant_id="cobalt-springs", first_name="Omar")
    assert omar.do_not_contact is True
    assert omar.pref_phone is False
    assert omar.pref_sms is False

    # Real-time opt-out on Nora MUST also clear pref_phone and pref_sms.
    apply_consent_event(
        tenant_id="cobalt-springs",
        golden_id=nora.golden_id,
        action="opt_out",
        channel="phone",
        actor="agent-1",
        reason="requested stop",
        correlation_id="opt-out-prefs",
    )
    nora.refresh_from_db()
    assert nora.do_not_contact is True
    assert nora.pref_phone is False
    assert nora.pref_sms is False


@pytest.mark.django_db
def test_last_contact_outcome_cleared_when_newer_timestamp_has_empty_outcome() -> None:
    first = parse_member_record(
        {
            "member_key": "SYN-LC-1",
            "event_time": "2026-12-20T10:00:00Z",
            "last_contact_at": "2026-12-19T10:00:00Z",
            "last_contact_outcome": "wrong_number",
        }
    )
    second = parse_member_record(
        {
            "member_id": "SYN-LC-1",
            "source_updated_at": "2026-12-22T10:00:00Z",
            "last_contact": {"at": "2026-12-21T10:00:00Z", "outcome": None},
        }
    )
    run_ingest_pipeline(
        tenant_id="cobalt-springs",
        client=InMemoryOrchardClient(members=[first.raw_payload, second.raw_payload]),
    )
    link = MemberLink.objects.get(tenant_id="cobalt-springs", member_key="SYN-LC-1")
    link.golden_member.refresh_from_db()
    assert link.golden_member.last_contact_outcome == ""
