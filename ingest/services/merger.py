from __future__ import annotations

from datetime import date, datetime
from typing import Any, Dict, List, Tuple

from django.db import transaction

from ingest.adapters.orchard_adapter import CanonicalMemberRecord, build_exact_match_key
from ingest.models import GoldenMember
from ingest.time_utils import parse_to_utc, utc_now

# Deterministic source priority used ONLY as a tie-break when event_time_utc is identical.
SOURCE_PRIORITY: Dict[str, int] = {
    "orchard": 100,
    "orchard_eligibility": 110,
    "orchard_ehr": 90,
}
DEFAULT_SOURCE_PRIORITY = 50

MERGEABLE_FIELDS: Tuple[str, ...] = (
    "first_name",
    "last_name",
    "sex",
    "birth_year",
    "dob",
    "phone",
    "email",
    "address_line1",
    "city",
    "state",
    "postal_code",
    "preferred_language",
    "care_manager",
    "risk_level",
    "pref_phone",
    "pref_sms",
    "enrollment_status",
)


def _comparison_key(event_time_utc: datetime, source: str, payload_hash: str) -> Tuple[datetime, int, str]:
    priority = SOURCE_PRIORITY.get(source, DEFAULT_SOURCE_PRIORITY)
    return (event_time_utc, priority, payload_hash)


def _stored_comparison_key(prov: Dict[str, Any]) -> Tuple[datetime, int, str]:
    return (
        parse_to_utc(prov["event_time_utc"]),
        int(prov.get("source_priority", DEFAULT_SOURCE_PRIORITY)),
        str(prov.get("payload_hash", "")),
    )


def _is_populated(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, str):
        return bool(value.strip())
    return True


def merge_member_into_golden(
    golden: GoldenMember,
    record: CanonicalMemberRecord,
    *,
    is_new: bool = False,
) -> bool:
    """
    Merge a canonical member record into `golden` using per-field newest event time (UTC),
    never arrival time, with deterministic tie-break: (event_time_utc, source_priority, payload_hash).

    Safety overrides:
    - `do_not_contact = True` is monotonically sticky: most restrictive value wins
      regardless of timestamp; batch records with False / "granted" NEVER clear it.
      Opt-out also clears `pref_phone` and `pref_sms`.
      (Only an explicit, audited re_opt_in via consent.py may clear do_not_contact.)
    - Channel preferences (`pref_phone`/`pref_sms`) are preserved when a v2 record
      carries `consent.outreach="granted"` without an explicit `contact_prefs` block.
    - `enrollment_status = "deceased"` is sticky: stale/batch records with active/inactive NEVER clear it.

    Returns True if any field on `golden` changed.

    Acquires a row-level lock (`select_for_update`) inside a transaction for existing rows
    and persists only modified columns via `update_fields` so concurrent real-time
    consent opt-outs can never be overwritten by a stale in-memory batch snapshot.
    """
    with transaction.atomic():
        locked = (
            golden
            if is_new
            else GoldenMember.objects.select_for_update().get(pk=golden.pk)
        )
        provenance: Dict[str, Any] = dict(locked.field_provenance or {})
        incoming_key = _comparison_key(record.event_time_utc, record.source, record.payload_hash)
        incoming_priority = SOURCE_PRIORITY.get(record.source, DEFAULT_SOURCE_PRIORITY)
        changed = False
        updated_fields: List[str] = []

        for field_name in MERGEABLE_FIELDS:
            # Preserve existing channel preferences when omitted (e.g. v2 consent="granted").
            if field_name in ("pref_phone", "pref_sms") and not record.channel_prefs_present:
                continue
            # Never re-enable channel preferences on a member who is already opted out.
            if field_name in ("pref_phone", "pref_sms") and (locked.do_not_contact or record.do_not_contact):
                continue

            incoming_val = getattr(record, field_name)
            if not _is_populated(incoming_val):
                continue

            # Sticky deceased lock: never resurrect a deceased member from batch data.
            if (
                field_name == "enrollment_status"
                and locked.enrollment_status == GoldenMember.ENROLLMENT_DECEASED
                and incoming_val != GoldenMember.ENROLLMENT_DECEASED
            ):
                continue

            existing_prov = provenance.get(field_name)
            should_update = existing_prov is None or incoming_key > _stored_comparison_key(existing_prov)

            if should_update:
                current_val = getattr(locked, field_name)
                if current_val != incoming_val:
                    setattr(locked, field_name, incoming_val)
                    updated_fields.append(field_name)
                    changed = True
                if (
                    field_name == "enrollment_status"
                    and incoming_val == GoldenMember.ENROLLMENT_DECEASED
                    and locked.deceased_locked_at_utc is None
                ):
                    locked.deceased_locked_at_utc = record.event_time_utc
                    updated_fields.append("deceased_locked_at_utc")
                    changed = True
                provenance[field_name] = {
                    "source": record.source,
                    "source_record_id": record.member_key,
                    "event_time_utc": record.event_time_utc.isoformat(),
                    "source_priority": incoming_priority,
                    "payload_hash": record.payload_hash,
                }

        # Keep phone_valid strictly in sync whenever a phone field was supplied (v1 `phone` or v2 `phone_e164`).
        raw_phone_present = isinstance(record.raw_payload, dict) and (
            "phone" in record.raw_payload or "phone_e164" in record.raw_payload
        )
        desired_phone_valid = bool(locked.phone)
        if raw_phone_present and locked.phone_valid != desired_phone_valid:
            locked.phone_valid = desired_phone_valid
            updated_fields.append("phone_valid")
            changed = True

        # Merge last_contact_at_utc / last_contact_outcome by newest contact timestamp (independent of snapshot_date).
        if record.last_contact_at_utc is not None:
            if (
                locked.last_contact_at_utc is None
                or record.last_contact_at_utc > locked.last_contact_at_utc
            ):
                locked.last_contact_at_utc = record.last_contact_at_utc
                updated_fields.append("last_contact_at_utc")
                changed = True
                # Keep outcome strictly paired with the winning timestamp (never leak an old outcome).
                if locked.last_contact_outcome != record.last_contact_outcome:
                    locked.last_contact_outcome = record.last_contact_outcome
                    updated_fields.append("last_contact_outcome")
                provenance["last_contact_at_utc"] = {
                    "source": record.source,
                    "source_record_id": record.member_key,
                    "event_time_utc": record.last_contact_at_utc.isoformat(),
                    "source_priority": incoming_priority,
                    "payload_hash": record.payload_hash,
                }
            elif (
                record.last_contact_at_utc == locked.last_contact_at_utc
                and not locked.last_contact_outcome
                and record.last_contact_outcome
            ):
                locked.last_contact_outcome = record.last_contact_outcome
                updated_fields.append("last_contact_outcome")
                changed = True

        # Sticky opt-out rule: most restrictive value wins regardless of timestamp.
        # Both v1 do_not_contact=True and v2 consent.outreach="revoked" lock opt-out and clear channel prefs.
        if record.do_not_contact:
            consent_ts = record.consent_updated_at_utc or record.event_time_utc
            if not locked.do_not_contact:
                locked.do_not_contact = True
                updated_fields.append("do_not_contact")
                changed = True
            if locked.pref_phone:
                locked.pref_phone = False
                updated_fields.append("pref_phone")
                changed = True
            if locked.pref_sms:
                locked.pref_sms = False
                updated_fields.append("pref_sms")
                changed = True
            if locked.consent_updated_at_utc is None or consent_ts > locked.consent_updated_at_utc:
                locked.consent_updated_at_utc = consent_ts
                updated_fields.append("consent_updated_at_utc")
                provenance["do_not_contact"] = {
                    "source": record.source,
                    "source_record_id": record.member_key,
                    "event_time_utc": consent_ts.isoformat(),
                    "source_priority": incoming_priority,
                    "payload_hash": record.payload_hash,
                }
                changed = True

        recomputed_key = build_exact_match_key(
            locked.first_name,
            locked.last_name,
            locked.dob if isinstance(locked.dob, date) else None,
            locked.birth_year,
        )
        if recomputed_key and locked.match_key_exact != recomputed_key:
            locked.match_key_exact = recomputed_key
            updated_fields.append("match_key_exact")
            changed = True

        if provenance != (locked.field_provenance or {}):
            locked.field_provenance = provenance
            updated_fields.append("field_provenance")

        if updated_fields:
            locked.updated_at_utc = utc_now()
            updated_fields.append("updated_at_utc")
            locked.save(update_fields=sorted(set(updated_fields)))
        return changed
