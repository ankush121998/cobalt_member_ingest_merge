from __future__ import annotations

from datetime import date
from typing import Any, Dict, List, Optional
from uuid import UUID

from django.db.models import Count

from ingest.adapters.orchard_adapter import normalize_phone
from ingest.models import (
    AuditLog,
    CareGap,
    DLQRecord,
    GoldenMember,
    IngestRun,
    MemberLink,
    MetadataSnapshot,
    RawRecord,
    ReviewQueueItem,
)

MAX_QUEUE_LIMIT = 200


def _suppression_reasons(member: GoldenMember) -> List[str]:
    reasons: List[str] = []
    if member.do_not_contact:
        reasons.append("do_not_contact")
    if member.enrollment_status == GoldenMember.ENROLLMENT_DECEASED:
        reasons.append("deceased")
    if member.enrollment_status == GoldenMember.ENROLLMENT_PENDING:
        reasons.append("enrollment_pending")
    return reasons


def _data_quality_flags(member: GoldenMember) -> List[str]:
    flags: List[str] = []
    if not member.phone_valid or not member.phone:
        flags.append("invalid_or_missing_phone")
    if member.last_contact_outcome == "wrong_number":
        flags.append("last_outcome_wrong_number")
    return flags


def _serialize_member_dict(member: GoldenMember, gaps: List[CareGap]) -> Dict[str, Any]:
    reasons = _suppression_reasons(member)
    has_open_gap = any(g.status == CareGap.STATUS_OPEN for g in gaps)
    # Build safe provenance summary (no raw values, only source + event_time_utc).
    provenance_summary = {
        field_name: {
            "source": meta.get("source", ""),
            "event_time_utc": meta.get("event_time_utc", ""),
        }
        for field_name, meta in (member.field_provenance or {}).items()
    }
    return {
        "golden_id": str(member.golden_id),
        "first_name": member.first_name,
        "last_name": member.last_name,
        "sex": member.sex,
        "birth_year": member.birth_year,
        "dob": member.dob.isoformat() if member.dob else None,
        "phone": member.phone,
        "phone_valid": member.phone_valid,
        "email": member.email,
        "address": {
            "line1": member.address_line1,
            "city": member.city,
            "state": member.state,
            "postal_code": member.postal_code,
        },
        "preferred_language": member.preferred_language,
        "care_manager": member.care_manager,
        "risk_level": member.risk_level,
        "last_contact_at_utc": (
            member.last_contact_at_utc.isoformat() if member.last_contact_at_utc else None
        ),
        "last_contact_outcome": member.last_contact_outcome or None,
        "contact_prefs": {
            "phone": member.pref_phone,
            "sms": member.pref_sms,
            "do_not_contact": member.do_not_contact,
        },
        "enrollment_status": member.enrollment_status,
        "do_not_contact": member.do_not_contact,
        "outreach_eligible": (len(reasons) == 0 and has_open_gap),
        "suppression_reasons": reasons,
        "data_quality_flags": _data_quality_flags(member),
        "care_gaps": [
            {
                "measure": g.measure_code,
                "status": g.status,
                "last_event_time_utc": g.last_event_time_utc.isoformat(),
                "qualifying_claim_id": g.qualifying_claim_id or None,
            }
            for g in gaps
        ],
        "provenance": provenance_summary,
    }


def get_member_for_agent(
    *,
    tenant_id: str,
    golden_id: UUID,
    actor: str,
    correlation_id: str,
) -> Optional[Dict[str, Any]]:
    """
    Indexed single-member lookup strictly scoped to tenant_id.
    Applies hard suppressions at query time so real-time opt-outs block outreach immediately.
    """
    member = (
        GoldenMember.objects.filter(tenant_id=tenant_id, golden_id=golden_id)
        .prefetch_related("care_gaps")
        .first()
    )
    if member is None:
        return None

    gaps = sorted(
        [g for g in member.care_gaps.all() if g.tenant_id == tenant_id],
        key=lambda g: g.measure_code,
    )
    AuditLog.objects.create(
        tenant_id=tenant_id,
        actor=actor,
        action="member_lookup",
        opaque_resource_id=str(member.golden_id),
        correlation_id=correlation_id,
        status_code=200,
    )
    return _serialize_member_dict(member, gaps)


def list_eligible_outreach(
    *,
    tenant_id: str,
    measure_code: str,
    limit: int = 50,
    cursor: Optional[UUID] = None,
    actor: str,
    correlation_id: str,
) -> Dict[str, Any]:
    """
    Keyset-paginated queue of outreach-safe members for a measure (BCS-E / COL-E).
    Excludes do_not_contact=True and enrollment_status="deceased" at query time.

    Queries via CareGap (unique on tenant_id, golden_member, measure_code) with
    select_related("golden_member") and NO DISTINCT, allowing Postgres to use
    idx_care_gap_queue directly instead of sorting wide GoldenMember/JSON rows.
    """
    clamped_limit = max(1, min(limit, MAX_QUEUE_LIMIT))
    qs = (
        CareGap.objects.filter(
            tenant_id=tenant_id,
            measure_code=measure_code,
            status=CareGap.STATUS_OPEN,
            golden_member__tenant_id=tenant_id,
            golden_member__do_not_contact=False,
        )
        .exclude(
            golden_member__enrollment_status__in=[
                GoldenMember.ENROLLMENT_DECEASED,
                GoldenMember.ENROLLMENT_PENDING,
            ]
        )
        .select_related("golden_member")
        .order_by("golden_member_id")
    )
    if cursor is not None:
        qs = qs.filter(golden_member_id__gt=cursor)

    # Fetch limit + 1 to know if a next page exists without an expensive COUNT(*).
    gap_rows = list(qs.prefetch_related("golden_member__care_gaps")[: clamped_limit + 1])
    has_more = len(gap_rows) > clamped_limit
    page_gaps = gap_rows[:clamped_limit]

    results = []
    for gap_row in page_gaps:
        member = gap_row.golden_member
        gaps = sorted(
            [g for g in member.care_gaps.all() if g.tenant_id == tenant_id],
            key=lambda g: g.measure_code,
        )
        results.append(_serialize_member_dict(member, gaps))

    next_cursor = str(page_gaps[-1].golden_member_id) if has_more and page_gaps else None
    AuditLog.objects.create(
        tenant_id=tenant_id,
        actor=actor,
        action="outreach_queue_list",
        opaque_resource_id="",
        correlation_id=correlation_id,
        status_code=200,
        detail_code=measure_code,
    )
    return {"results": results, "next_cursor": next_cursor, "has_more": has_more}


def search_members_for_agent(
    *,
    tenant_id: str,
    filters: Dict[str, Any],
    limit: int = 50,
    cursor: Optional[UUID] = None,
    actor: str,
    correlation_id: str,
) -> Dict[str, Any]:
    """
    Tenant-scoped member search accepting criteria via POST JSON body so
    member-identifying data (PHI) never appears in URLs or access logs.
    """
    clamped_limit = max(1, min(limit, MAX_QUEUE_LIMIT))
    qs = GoldenMember.objects.filter(tenant_id=tenant_id)

    first_name = str(filters.get("first_name") or "").strip()
    if first_name:
        qs = qs.filter(first_name__iexact=first_name)

    last_name = str(filters.get("last_name") or "").strip()
    if last_name:
        qs = qs.filter(last_name__iexact=last_name)

    dob_val = filters.get("dob")
    if isinstance(dob_val, date):
        qs = qs.filter(dob=dob_val)
    elif isinstance(dob_val, str) and dob_val.strip():
        qs = qs.filter(dob=date.fromisoformat(dob_val.strip()))

    phone_raw = filters.get("phone")
    if isinstance(phone_raw, str) and phone_raw.strip():
        qs = qs.filter(phone=normalize_phone(phone_raw))

    email_raw = filters.get("email")
    if isinstance(email_raw, str) and email_raw.strip():
        qs = qs.filter(email__iexact=email_raw.strip())

    enrollment_status = str(filters.get("enrollment_status") or "").strip().lower()
    if enrollment_status:
        qs = qs.filter(enrollment_status=enrollment_status)

    measure = str(filters.get("measure") or "").strip().upper()
    if measure:
        qs = qs.filter(
            care_gaps__tenant_id=tenant_id,
            care_gaps__measure_code=measure,
            care_gaps__status=CareGap.STATUS_OPEN,
        )

    outreach_eligible = filters.get("outreach_eligible")
    if outreach_eligible is True:
        qs = qs.filter(
            do_not_contact=False,
            care_gaps__tenant_id=tenant_id,
            care_gaps__status=CareGap.STATUS_OPEN,
        ).exclude(
            enrollment_status__in=[
                GoldenMember.ENROLLMENT_DECEASED,
                GoldenMember.ENROLLMENT_PENDING,
            ]
        )

    qs = qs.order_by("golden_id")
    if measure or outreach_eligible is True:
        qs = qs.distinct()
    if cursor is not None:
        qs = qs.filter(golden_id__gt=cursor)

    rows = list(qs.prefetch_related("care_gaps")[: clamped_limit + 1])
    has_more = len(rows) > clamped_limit
    page_rows = rows[:clamped_limit]

    results = []
    for member in page_rows:
        gaps = sorted(
            [g for g in member.care_gaps.all() if g.tenant_id == tenant_id],
            key=lambda g: g.measure_code,
        )
        results.append(_serialize_member_dict(member, gaps))

    next_cursor = str(page_rows[-1].golden_id) if has_more and page_rows else None
    AuditLog.objects.create(
        tenant_id=tenant_id,
        actor=actor,
        action="member_search",
        opaque_resource_id="",
        correlation_id=correlation_id,
        status_code=200,
        detail_code=f"results={len(results)}",
    )
    return {"results": results, "next_cursor": next_cursor, "has_more": has_more}


def get_admin_status(*, tenant_id: str) -> Dict[str, Any]:
    """PHI-free operational status snapshot scoped strictly to one tenant."""
    gap_rows = (
        CareGap.objects.filter(tenant_id=tenant_id)
        .values("measure_code", "status")
        .annotate(total=Count("id"))
        .order_by("measure_code", "status")
    )
    gap_summary: Dict[str, Dict[str, int]] = {}
    for row in gap_rows:
        gap_summary.setdefault(row["measure_code"], {})[row["status"]] = row["total"]

    latest_meta = (
        MetadataSnapshot.objects.filter(tenant_id=tenant_id)
        .order_by("-fetched_at_utc")
        .first()
    )
    latest_runs = [
        {
            "run_id": str(r.run_id),
            "source": r.source,
            "mode": r.mode,
            "status": r.status,
            "counts": r.counts,
            "started_at_utc": r.started_at_utc.isoformat(),
            "finished_at_utc": r.finished_at_utc.isoformat() if r.finished_at_utc else None,
        }
        for r in IngestRun.objects.filter(tenant_id=tenant_id).order_by("-started_at_utc")[:5]
    ]
    merge_rules = dict(
        MemberLink.objects.filter(tenant_id=tenant_id)
        .values_list("match_rule")
        .annotate(total=Count("id"))
    )

    return {
        "tenant_id": tenant_id,
        "counts": {
            "raw_records": RawRecord.objects.filter(tenant_id=tenant_id).count(),
            "golden_members": GoldenMember.objects.filter(tenant_id=tenant_id).count(),
            "suppressed_do_not_contact": GoldenMember.objects.filter(
                tenant_id=tenant_id, do_not_contact=True
            ).count(),
            "suppressed_deceased": GoldenMember.objects.filter(
                tenant_id=tenant_id, enrollment_status=GoldenMember.ENROLLMENT_DECEASED
            ).count(),
            "suppressed_pending": GoldenMember.objects.filter(
                tenant_id=tenant_id, enrollment_status=GoldenMember.ENROLLMENT_PENDING
            ).count(),
            "invalid_or_missing_phone": GoldenMember.objects.filter(
                tenant_id=tenant_id, phone_valid=False
            ).count(),
            "informational_claims": RawRecord.objects.filter(
                tenant_id=tenant_id, record_type=RawRecord.RECORD_TYPE_CLAIM
            ).count(),
            "member_links_by_rule": merge_rules,
            "care_gaps": gap_summary,
            "open_dlq": DLQRecord.objects.filter(tenant_id=tenant_id, resolved=False).count(),
            "open_review_queue": ReviewQueueItem.objects.filter(
                tenant_id=tenant_id, status=ReviewQueueItem.STATUS_OPEN
            ).count(),
        },
        "metadata": (
            {
                "source": latest_meta.source,
                "schema_hash": latest_meta.schema_hash,
                "fetched_at_utc": latest_meta.fetched_at_utc.isoformat(),
            }
            if latest_meta
            else None
        ),
        "latest_ingest_runs": latest_runs,
    }


def render_prometheus_metrics(*, tenant_id: str) -> str:
    """Tenant-scoped PHI-free metrics in Prometheus text exposition format."""
    status_data = get_admin_status(tenant_id=tenant_id)
    counts = status_data["counts"]
    lines = [
        "# HELP cobalt_raw_records_total Total immutable raw source records ingested.",
        "# TYPE cobalt_raw_records_total gauge",
        f'cobalt_raw_records_total{{tenant="{tenant_id}"}} {counts["raw_records"]}',
        "# HELP cobalt_golden_members_total Total merged golden member records.",
        "# TYPE cobalt_golden_members_total gauge",
        f'cobalt_golden_members_total{{tenant="{tenant_id}"}} {counts["golden_members"]}',
        "# HELP cobalt_suppressed_members_total Suppressed golden members by reason.",
        "# TYPE cobalt_suppressed_members_total gauge",
        f'cobalt_suppressed_members_total{{tenant="{tenant_id}",reason="do_not_contact"}} {counts["suppressed_do_not_contact"]}',
        f'cobalt_suppressed_members_total{{tenant="{tenant_id}",reason="deceased"}} {counts["suppressed_deceased"]}',
        "# HELP cobalt_dlq_open_total Unresolved quarantined DLQ records.",
        "# TYPE cobalt_dlq_open_total gauge",
        f'cobalt_dlq_open_total{{tenant="{tenant_id}"}} {counts["open_dlq"]}',
        "# HELP cobalt_review_queue_open_total Open ambiguous match / orphan claim items.",
        "# TYPE cobalt_review_queue_open_total gauge",
        f'cobalt_review_queue_open_total{{tenant="{tenant_id}"}} {counts["open_review_queue"]}',
        "# HELP cobalt_care_gaps_total Materialized care gaps by measure and status.",
        "# TYPE cobalt_care_gaps_total gauge",
    ]
    for measure_code, statuses in sorted(counts["care_gaps"].items()):
        for gap_status, total in sorted(statuses.items()):
            lines.append(
                f'cobalt_care_gaps_total{{tenant="{tenant_id}",measure="{measure_code}",status="{gap_status}"}} {total}'
            )
    return "\n".join(lines) + "\n"
