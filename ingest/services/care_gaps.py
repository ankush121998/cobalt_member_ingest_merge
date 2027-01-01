from __future__ import annotations

from datetime import date, datetime
from typing import Dict, List, Optional, Set

from ingest.adapters.orchard_adapter import CanonicalClaimRecord, CanonicalGapSignal
from ingest.models import CareGap, CareGapLedger, GoldenMember
from ingest.time_utils import utc_now

# Deterministic ordering when two ledger events share the exact same UTC timestamp.
_EVENT_KIND_ORDER: Dict[str, int] = {
    CareGapLedger.KIND_WORKLIST_OPEN: 10,
    CareGapLedger.KIND_WORKLIST_CLOSED: 20,
    CareGapLedger.KIND_CLAIM_DENIED: 30,
    CareGapLedger.KIND_CLAIM_PAID: 40,
    CareGapLedger.KIND_CLAIM_REVERSED: 50,
    CareGapLedger.KIND_CLAIM_VOIDED: 60,
}


def map_claim_to_event_kind(claim: CanonicalClaimRecord) -> Optional[str]:
    """Map an Orchard claim status to a CareGapLedger event kind (None = no gap effect)."""
    if claim.claim_status == "paid":
        return CareGapLedger.KIND_CLAIM_PAID if claim.qualifying else None
    if claim.claim_status == "denied":
        return CareGapLedger.KIND_CLAIM_DENIED
    if claim.claim_status == "reversed":
        return CareGapLedger.KIND_CLAIM_REVERSED
    if claim.claim_status == "voided":
        return CareGapLedger.KIND_CLAIM_VOIDED
    # Pending claims neither close nor reopen gaps until adjudicated.
    return None


def recompute_care_gap(tenant_id: str, golden: GoldenMember, measure_code: str) -> Optional[CareGap]:
    """
    Deterministically replay the CareGapLedger for (tenant_id, golden, measure_code).

    Rules:
    - Paid qualifying claim adds claim_id to active paid_claims -> gap is CLOSED.
    - Denied claim never closes a gap and never removes another paid claim's credit.
    - Reversed / voided claim removes THAT claim_id from paid_claims; the gap
      reopens ONLY if no other qualifying paid claim remains.
    - Out-of-order arrivals always converge because events replay in UTC event_time order.
    """
    events: List[CareGapLedger] = list(
        CareGapLedger.objects.filter(
            tenant_id=tenant_id,
            golden_member=golden,
            measure_code=measure_code,
        )
    )
    if not events:
        return None

    events.sort(
        key=lambda e: (
            e.event_time_utc,
            _EVENT_KIND_ORDER.get(e.event_kind, 0),
            e.payload_hash,
        )
    )

    paid_claims: Dict[str, datetime] = {}
    revoked_claims: Set[str] = set()
    latest_worklist_status: Optional[str] = None
    last_event_time_utc = events[0].event_time_utc

    for event in events:
        last_event_time_utc = event.event_time_utc
        if event.event_kind == CareGapLedger.KIND_WORKLIST_OPEN:
            latest_worklist_status = CareGap.STATUS_OPEN
        elif event.event_kind == CareGapLedger.KIND_WORKLIST_CLOSED:
            latest_worklist_status = CareGap.STATUS_CLOSED
        elif event.event_kind == CareGapLedger.KIND_CLAIM_PAID:
            paid_claims[event.event_id] = event.event_time_utc
            revoked_claims.discard(event.event_id)
        elif event.event_kind in (
            CareGapLedger.KIND_CLAIM_REVERSED,
            CareGapLedger.KIND_CLAIM_VOIDED,
        ):
            paid_claims.pop(event.event_id, None)
            revoked_claims.add(event.event_id)
        elif event.event_kind == CareGapLedger.KIND_CLAIM_DENIED:
            # Denied claim does not close a gap and does not undo a separate paid claim.
            continue

    qualifying_claim_id = ""
    if paid_claims:
        # Pick the claim with the latest paid UTC timestamp (deterministic claim_id tie-break).
        qualifying_claim_id = max(paid_claims.items(), key=lambda kv: (kv[1], kv[0]))[0]
        final_status = CareGap.STATUS_CLOSED
    elif revoked_claims:
        final_status = CareGap.STATUS_OPEN
    elif latest_worklist_status is not None:
        final_status = latest_worklist_status
    else:
        final_status = CareGap.STATUS_OPEN

    gap, _ = CareGap.objects.update_or_create(
        tenant_id=tenant_id,
        golden_member=golden,
        measure_code=measure_code,
        defaults={
            "status": final_status,
            "last_event_time_utc": last_event_time_utc,
            "qualifying_claim_id": qualifying_claim_id,
            "updated_at_utc": utc_now(),
        },
    )
    return gap


def record_worklist_gap_signal(
    tenant_id: str,
    golden: GoldenMember,
    source: str,
    member_key: str,
    signal: CanonicalGapSignal,
    payload_hash: str,
    *,
    recompute: bool = True,
) -> Optional[CareGap]:
    kind = (
        CareGapLedger.KIND_WORKLIST_CLOSED
        if signal.status == CareGap.STATUS_CLOSED
        else CareGapLedger.KIND_WORKLIST_OPEN
    )
    CareGapLedger.objects.get_or_create(
        tenant_id=tenant_id,
        source=source,
        event_id=f"worklist:{member_key}",
        measure_code=signal.measure_code,
        event_time_utc=signal.event_time_utc,
        payload_hash=payload_hash,
        defaults={
            "golden_member": golden,
            "event_kind": kind,
            "service_date": None,
        },
    )
    return recompute_care_gap(tenant_id, golden, signal.measure_code) if recompute else None


def record_claim_gap_event(
    tenant_id: str,
    golden: GoldenMember,
    claim: CanonicalClaimRecord,
    *,
    recompute: bool = True,
) -> Optional[CareGap]:
    kind = map_claim_to_event_kind(claim)
    if kind is None:
        return None
    CareGapLedger.objects.get_or_create(
        tenant_id=tenant_id,
        source=claim.source,
        event_id=claim.claim_id,
        measure_code=claim.measure_code,
        event_time_utc=claim.event_time_utc,
        payload_hash=claim.payload_hash,
        defaults={
            "golden_member": golden,
            "event_kind": kind,
            "service_date": claim.service_date if isinstance(claim.service_date, date) else None,
        },
    )
    return recompute_care_gap(tenant_id, golden, claim.measure_code) if recompute else None
