from __future__ import annotations

import logging
from datetime import datetime
from typing import Dict, Optional
from uuid import UUID

from django.db import transaction

from ingest.logging_utils import hash_identifier, log_safe
from ingest.models import AuditLog, ConsentEvent, GoldenMember, OutreachOutcome
from ingest.time_utils import utc_now

logger = logging.getLogger(__name__)


class ConsentMemberNotFoundError(LookupError):
    """Raised when the opaque golden_id does not exist within the caller's tenant."""


class ConsentValidationError(ValueError):
    """Raised when a consent update is missing required audit fields."""


class ConsentConflictError(RuntimeError):
    """Raised when an out-of-order re_opt_in tries to override a newer opt_out."""


def apply_consent_event(
    *,
    tenant_id: str,
    golden_id: UUID,
    action: str,
    channel: str,
    actor: str,
    reason: str,
    correlation_id: str,
    event_time_utc: Optional[datetime] = None,
) -> GoldenMember:
    """
    Real-time synchronous consent write path.

    - opt_out: Immediately sets do_not_contact=True inside an ACID row-locked transaction.
      Subsequent batch exports with do_not_contact=False CANNOT clear it.
    - re_opt_in: Only explicit, audited action (non-empty actor & reason) clears opt-out.
    """
    if action not in (ConsentEvent.ACTION_OPT_OUT, ConsentEvent.ACTION_RE_OPT_IN):
        raise ConsentValidationError("action must be 'opt_out' or 're_opt_in'.")
    if not actor.strip():
        raise ConsentValidationError("actor is required.")
    if action == ConsentEvent.ACTION_RE_OPT_IN and not reason.strip():
        raise ConsentValidationError("reason is required for explicit re_opt_in.")

    effective_time = event_time_utc or utc_now()

    with transaction.atomic():
        member = (
            GoldenMember.objects.select_for_update()
            .filter(tenant_id=tenant_id, golden_id=golden_id)
            .first()
        )
        if member is None:
            raise ConsentMemberNotFoundError("Member not found for tenant.")

        # Prevent delayed/out-of-order re_opt_in from clearing a newer opt_out.
        if (
            action == ConsentEvent.ACTION_RE_OPT_IN
            and member.do_not_contact
            and member.consent_updated_at_utc is not None
            and effective_time < member.consent_updated_at_utc
        ):
            raise ConsentConflictError(
                "Cannot apply re_opt_in older than the latest recorded opt_out."
            )

        new_dnc = action == ConsentEvent.ACTION_OPT_OUT
        update_fields = ["do_not_contact", "field_provenance", "updated_at_utc"]
        member.do_not_contact = new_dnc
        if new_dnc:
            # Opt-out clears both channel preferences to match v2 consent.outreach="revoked".
            if member.pref_phone:
                member.pref_phone = False
                update_fields.append("pref_phone")
            if member.pref_sms:
                member.pref_sms = False
                update_fields.append("pref_sms")
        if member.consent_updated_at_utc is None or effective_time >= member.consent_updated_at_utc:
            member.consent_updated_at_utc = effective_time
            update_fields.append("consent_updated_at_utc")

        provenance: Dict[str, object] = dict(member.field_provenance or {})
        provenance["do_not_contact"] = {
            "source": "realtime_consent_api",
            "source_record_id": correlation_id,
            "event_time_utc": effective_time.isoformat(),
            "source_priority": 1000,
            "action": action,
        }
        member.field_provenance = provenance
        member.updated_at_utc = utc_now()
        member.save(update_fields=update_fields)

        ConsentEvent.objects.create(
            tenant_id=tenant_id,
            golden_member=member,
            action=action,
            channel=channel.strip() or "api",
            actor=actor.strip(),
            reason=reason.strip() or action,
            event_time_utc=effective_time,
            correlation_id=correlation_id,
        )
        AuditLog.objects.create(
            tenant_id=tenant_id,
            actor=actor.strip(),
            action=f"consent_{action}",
            opaque_resource_id=str(member.golden_id),
            correlation_id=correlation_id,
            status_code=200,
            detail_code=channel.strip() or "api",
        )

    log_safe(
        logger,
        logging.INFO,
        "Consent event applied synchronously",
        event="consent_updated",
        tenant_id=tenant_id,
        opaque_id_hash=hash_identifier(str(golden_id)),
        action=action,
        correlation_id=correlation_id,
    )
    return member


def record_outreach_outcome(
    *,
    tenant_id: str,
    golden_id: UUID,
    outcome: str,
    channel: str,
    measure_code: str,
    actor: str,
    correlation_id: str,
    occurred_at_utc: Optional[datetime] = None,
) -> OutreachOutcome:
    """Persist an outreach outcome (fulfills metadata.json POST /v1/outcomes note)."""
    effective_time = occurred_at_utc or utc_now()
    with transaction.atomic():
        member = (
            GoldenMember.objects.select_for_update()
            .filter(tenant_id=tenant_id, golden_id=golden_id)
            .first()
        )
        if member is None:
            raise ConsentMemberNotFoundError("Member not found for tenant.")

        entry = OutreachOutcome.objects.create(
            tenant_id=tenant_id,
            golden_member=member,
            measure_code=measure_code.strip().upper(),
            channel=channel.strip().lower() or "phone",
            outcome=outcome.strip().lower(),
            actor=actor.strip(),
            occurred_at_utc=effective_time,
            correlation_id=correlation_id,
        )
        if (
            member.last_contact_at_utc is None
            or effective_time >= member.last_contact_at_utc
        ):
            member.last_contact_at_utc = effective_time
            member.last_contact_outcome = entry.outcome
            member.updated_at_utc = utc_now()
            member.save(update_fields=["last_contact_at_utc", "last_contact_outcome", "updated_at_utc"])

        AuditLog.objects.create(
            tenant_id=tenant_id,
            actor=actor.strip(),
            action="outreach_outcome_recorded",
            opaque_resource_id=str(member.golden_id),
            correlation_id=correlation_id,
            status_code=201,
            detail_code=entry.outcome,
        )
    return entry
