from __future__ import annotations

from typing import Tuple

from ingest.adapters.orchard_adapter import CanonicalMemberRecord
from ingest.models import GoldenMember, MemberLink, ReviewQueueItem
from ingest.time_utils import utc_now


def resolve_or_create_golden_member(
    tenant_id: str,
    record: CanonicalMemberRecord,
) -> Tuple[GoldenMember, bool, bool, bool]:
    """
    Resolve a canonical member record to a GoldenMember within the same tenant.

    Rules (favoring ~0 false merges over recall):
    1. Existing (tenant_id, source, member_key) link -> deterministic within-source match.
    2. Across sources, match ONLY on exact deterministic match_key_exact
       (normalized first + last + DOB). If exactly 1 match exists, link it.
       If >1 matches exist, do NOT auto-merge; create a new GoldenMember and
       queue for steward review.
    3. Shared phone or shared address alone NEVER triggers a merge (protects
       household members/spouses/twins). Creates a new GoldenMember and logs
       an open ReviewQueueItem for visibility.

    Returns: (golden_member, is_new_golden_member, is_new_link, queued_for_review)
    """
    existing_link = (
        MemberLink.objects.select_related("golden_member")
        .filter(
            tenant_id=tenant_id,
            source=record.source,
            member_key=record.member_key,
        )
        .first()
    )
    if existing_link is not None:
        return existing_link.golden_member, False, False, False

    queued_for_review = False
    now = utc_now()

    if record.match_key_exact:
        exact_candidates = list(
            GoldenMember.objects.filter(
                tenant_id=tenant_id,
                match_key_exact=record.match_key_exact,
            ).order_by("created_at_utc")[:2]
        )
        if len(exact_candidates) == 1:
            golden = exact_candidates[0]
            MemberLink.objects.create(
                tenant_id=tenant_id,
                source=record.source,
                member_key=record.member_key,
                golden_member=golden,
                match_rule="exact_deterministic_key",
                match_confidence="exact",
                linked_at_utc=now,
            )
            return golden, False, True, False
        if len(exact_candidates) > 1:
            golden = GoldenMember.objects.create(
                tenant_id=tenant_id,
                match_key_exact=record.match_key_exact,
                created_at_utc=now,
                updated_at_utc=now,
            )
            MemberLink.objects.create(
                tenant_id=tenant_id,
                source=record.source,
                member_key=record.member_key,
                golden_member=golden,
                match_rule="ambiguous_held_separate",
                match_confidence="new",
                linked_at_utc=now,
            )
            ReviewQueueItem.objects.create(
                tenant_id=tenant_id,
                source=record.source,
                candidate_member_key=record.member_key,
                candidate_golden_member=exact_candidates[0],
                reason_code="multiple_exact_key_matches",
                signal_fields=["first_name", "last_name", "dob"],
            )
            return golden, True, True, True

    # Never merge on phone or address alone; record review signal if a household/shared match exists.
    signal_fields = []
    candidate_for_review = None
    if record.phone:
        phone_match = (
            GoldenMember.objects.filter(tenant_id=tenant_id, phone=record.phone)
            .order_by("created_at_utc")
            .first()
        )
        if phone_match is not None:
            candidate_for_review = phone_match
            signal_fields.append("phone")
    if record.postal_code and record.address_line1:
        addr_match = (
            GoldenMember.objects.filter(
                tenant_id=tenant_id,
                postal_code=record.postal_code,
                address_line1__iexact=record.address_line1,
            )
            .order_by("created_at_utc")
            .first()
        )
        if addr_match is not None:
            candidate_for_review = candidate_for_review or addr_match
            signal_fields.append("address")

    golden = GoldenMember.objects.create(
        tenant_id=tenant_id,
        match_key_exact=record.match_key_exact,
        created_at_utc=now,
        updated_at_utc=now,
    )
    MemberLink.objects.create(
        tenant_id=tenant_id,
        source=record.source,
        member_key=record.member_key,
        golden_member=golden,
        match_rule="new_source_key",
        match_confidence="new",
        linked_at_utc=now,
    )

    if signal_fields:
        ReviewQueueItem.objects.create(
            tenant_id=tenant_id,
            source=record.source,
            candidate_member_key=record.member_key,
            candidate_golden_member=candidate_for_review,
            reason_code="shared_contact_not_merged",
            signal_fields=signal_fields,
        )
        queued_for_review = True

    return golden, True, True, queued_for_review
