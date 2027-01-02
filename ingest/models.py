from __future__ import annotations

import uuid

from django.db import models
from django.db.models import Q
from django.db.models.functions import Lower

from ingest.time_utils import utc_now


class Tenant(models.Model):
    tenant_id = models.CharField(max_length=64, primary_key=True)
    name = models.CharField(max_length=255)
    is_active = models.BooleanField(default=True)
    created_at_utc = models.DateTimeField(default=utc_now)

    class Meta:
        db_table = "tenants"


class MetadataSnapshot(models.Model):
    tenant_id = models.CharField(max_length=64)
    source = models.CharField(max_length=64)
    schema_hash = models.CharField(max_length=64)
    payload = models.JSONField()
    fetched_at_utc = models.DateTimeField(default=utc_now)

    class Meta:
        db_table = "metadata_snapshots"
        constraints = [
            models.UniqueConstraint(
                fields=["tenant_id", "source", "schema_hash"],
                name="uq_metadata_tenant_source_hash",
            ),
        ]
        indexes = [
            models.Index(
                fields=["tenant_id", "source", "-fetched_at_utc"],
                name="idx_metadata_latest",
            ),
        ]


class IngestRun(models.Model):
    run_id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    tenant_id = models.CharField(max_length=64)
    source = models.CharField(max_length=64)
    mode = models.CharField(max_length=32)  # file | incremental | full
    status = models.CharField(max_length=32)  # running | completed | aborted_circuit_breaker | failed
    counts = models.JSONField(default=dict)
    correlation_id = models.CharField(max_length=64)
    started_at_utc = models.DateTimeField(default=utc_now)
    finished_at_utc = models.DateTimeField(null=True, blank=True)

    class Meta:
        db_table = "ingest_runs"
        indexes = [
            models.Index(fields=["tenant_id", "-started_at_utc"], name="idx_ingest_runs_recent"),
        ]


class RawRecord(models.Model):
    """Immutable append-only raw source record for exact idempotency, replay, and lineage."""

    RECORD_TYPE_MEMBER = "member"
    RECORD_TYPE_CLAIM = "claim"
    RECORD_TYPE_CHOICES = [
        (RECORD_TYPE_MEMBER, "Member"),
        (RECORD_TYPE_CLAIM, "Claim"),
    ]

    tenant_id = models.CharField(max_length=64)
    source = models.CharField(max_length=64)
    record_type = models.CharField(max_length=16, choices=RECORD_TYPE_CHOICES)
    source_record_id = models.CharField(max_length=128)  # member_key or claim_id
    member_key = models.CharField(max_length=128)
    event_time_utc = models.DateTimeField()
    payload_hash = models.CharField(max_length=64)
    raw_payload = models.JSONField()
    unknown_fields = models.JSONField(default=list)
    ingested_at_utc = models.DateTimeField(default=utc_now)

    class Meta:
        db_table = "raw_records"
        constraints = [
            models.UniqueConstraint(
                fields=[
                    "tenant_id",
                    "source",
                    "record_type",
                    "source_record_id",
                    "event_time_utc",
                    "payload_hash",
                ],
                name="uq_raw_idempotency_key",
            ),
        ]
        indexes = [
            models.Index(
                fields=["tenant_id", "source", "member_key", "record_type"],
                name="idx_raw_tenant_member",
            ),
        ]


class DLQRecord(models.Model):
    """Quarantined records that failed breaking schema validation (never log PHI values)."""

    tenant_id = models.CharField(max_length=64)
    source = models.CharField(max_length=64)
    record_type = models.CharField(max_length=16)
    source_record_id_hash = models.CharField(max_length=64, blank=True, default="")
    error_code = models.CharField(max_length=64)
    failing_field = models.CharField(max_length=128, blank=True, default="")
    payload_shape = models.JSONField(default=dict)  # field names -> type names only (no PHI values)
    resolved = models.BooleanField(default=False)
    created_at_utc = models.DateTimeField(default=utc_now)

    class Meta:
        db_table = "dlq_records"
        indexes = [
            models.Index(
                fields=["tenant_id", "-created_at_utc"],
                name="idx_dlq_open",
                condition=Q(resolved=False),
            ),
        ]


class GoldenMember(models.Model):
    """Single trusted merged view of a member within a tenant."""

    ENROLLMENT_ACTIVE = "active"
    ENROLLMENT_INACTIVE = "inactive"
    ENROLLMENT_PENDING = "pending"
    ENROLLMENT_DECEASED = "deceased"

    golden_id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    tenant_id = models.CharField(max_length=64)

    # Deterministic exact cross-source match key (never phone/address alone).
    match_key_exact = models.CharField(max_length=256, blank=True, default="")

    first_name = models.CharField(max_length=128, blank=True, default="")
    last_name = models.CharField(max_length=128, blank=True, default="")
    sex = models.CharField(max_length=8, blank=True, default="")
    birth_year = models.IntegerField(null=True, blank=True)
    dob = models.DateField(null=True, blank=True)
    phone = models.CharField(max_length=32, blank=True, default="")
    phone_valid = models.BooleanField(default=True)
    email = models.CharField(max_length=255, blank=True, default="")
    address_line1 = models.CharField(max_length=255, blank=True, default="")
    city = models.CharField(max_length=128, blank=True, default="")
    state = models.CharField(max_length=32, blank=True, default="")
    postal_code = models.CharField(max_length=20, blank=True, default="")
    preferred_language = models.CharField(max_length=32, blank=True, default="en")
    care_manager = models.CharField(max_length=128, blank=True, default="")
    risk_level = models.CharField(max_length=32, blank=True, default="")

    last_contact_at_utc = models.DateTimeField(null=True, blank=True)
    last_contact_outcome = models.CharField(max_length=64, blank=True, default="")
    pref_phone = models.BooleanField(default=True)
    pref_sms = models.BooleanField(default=False)

    enrollment_status = models.CharField(max_length=32, default=ENROLLMENT_ACTIVE)
    do_not_contact = models.BooleanField(default=False)
    consent_updated_at_utc = models.DateTimeField(null=True, blank=True)
    deceased_locked_at_utc = models.DateTimeField(null=True, blank=True)

    # Per-field provenance: {field_name: {source, source_record_id, event_time_utc, source_priority, payload_hash}}
    field_provenance = models.JSONField(default=dict)

    created_at_utc = models.DateTimeField(default=utc_now)
    updated_at_utc = models.DateTimeField(default=utc_now)

    class Meta:
        db_table = "golden_members"
        indexes = [
            models.Index(
                fields=["tenant_id", "enrollment_status", "do_not_contact"],
                name="idx_golden_suppressions",
            ),
            models.Index(
                fields=["tenant_id", "match_key_exact"],
                name="idx_golden_match_key",
                condition=~Q(match_key_exact=""),
            ),
            models.Index(
                fields=["tenant_id", "phone"],
                name="idx_golden_phone_signal",
                condition=~Q(phone=""),
            ),
            models.Index(
                "tenant_id",
                Lower("last_name"),
                name="idx_golden_last_name_lower",
                condition=~Q(last_name=""),
            ),
        ]


class MemberLink(models.Model):
    """Stable within-source member_key → opaque golden_id mapping."""

    tenant_id = models.CharField(max_length=64)
    source = models.CharField(max_length=64)
    member_key = models.CharField(max_length=128)
    golden_member = models.ForeignKey(
        GoldenMember, on_delete=models.PROTECT, related_name="source_links", db_index=False
    )
    match_rule = models.CharField(max_length=64)
    match_confidence = models.CharField(max_length=32)  # exact | new
    linked_at_utc = models.DateTimeField(default=utc_now)

    class Meta:
        db_table = "member_links"
        constraints = [
            models.UniqueConstraint(
                fields=["tenant_id", "source", "member_key"],
                name="uq_member_link_source_key",
            ),
        ]
        indexes = [
            models.Index(fields=["tenant_id", "golden_member"], name="idx_link_golden"),
        ]


class ReviewQueueItem(models.Model):
    """Ambiguous matches or orphan claims held safely without risky auto-merges."""

    STATUS_OPEN = "open"
    STATUS_RESOLVED = "resolved"
    STATUS_DISMISSED = "dismissed"

    tenant_id = models.CharField(max_length=64)
    source = models.CharField(max_length=64)
    candidate_member_key = models.CharField(max_length=128)
    candidate_golden_member = models.ForeignKey(
        GoldenMember,
        on_delete=models.PROTECT,
        null=True,
        blank=True,
        related_name="review_items",
        db_index=False,
    )
    reason_code = models.CharField(max_length=64)
    signal_fields = models.JSONField(default=list)
    status = models.CharField(max_length=32, default=STATUS_OPEN)
    created_at_utc = models.DateTimeField(default=utc_now)

    class Meta:
        db_table = "review_queue"
        indexes = [
            models.Index(
                fields=["tenant_id", "-created_at_utc"],
                name="idx_review_open",
                condition=Q(status="open"),
            ),
        ]


class CareGapLedger(models.Model):
    """Append-only event ledger for BCS-E and COL-E care-gap reconciliation."""

    KIND_WORKLIST_OPEN = "worklist_open"
    KIND_WORKLIST_CLOSED = "worklist_closed"
    KIND_CLAIM_PAID = "claim_paid"
    KIND_CLAIM_DENIED = "claim_denied"
    KIND_CLAIM_REVERSED = "claim_reversed"
    KIND_CLAIM_VOIDED = "claim_voided"

    tenant_id = models.CharField(max_length=64)
    golden_member = models.ForeignKey(
        GoldenMember, on_delete=models.PROTECT, related_name="care_gap_events", db_index=False
    )
    measure_code = models.CharField(max_length=16)  # BCS-E | COL-E
    source = models.CharField(max_length=64)
    event_id = models.CharField(max_length=128)  # claim_id or worklist member event id
    event_kind = models.CharField(max_length=32)
    event_time_utc = models.DateTimeField()
    service_date = models.DateField(null=True, blank=True)
    payload_hash = models.CharField(max_length=64)
    recorded_at_utc = models.DateTimeField(default=utc_now)

    class Meta:
        db_table = "care_gap_ledger"
        constraints = [
            models.UniqueConstraint(
                fields=[
                    "tenant_id",
                    "source",
                    "event_id",
                    "measure_code",
                    "event_time_utc",
                    "payload_hash",
                ],
                name="uq_gap_ledger_idempotent",
            ),
        ]
        indexes = [
            models.Index(
                fields=["tenant_id", "golden_member", "measure_code", "event_time_utc"],
                name="idx_gap_ledger_replay",
            ),
        ]


class CareGap(models.Model):
    """Materialized care-gap status derived deterministically by replaying CareGapLedger."""

    STATUS_OPEN = "open"
    STATUS_CLOSED = "closed"

    tenant_id = models.CharField(max_length=64)
    golden_member = models.ForeignKey(
        GoldenMember, on_delete=models.PROTECT, related_name="care_gaps", db_index=False
    )
    measure_code = models.CharField(max_length=16)  # BCS-E | COL-E
    status = models.CharField(max_length=16, default=STATUS_OPEN)
    last_event_time_utc = models.DateTimeField()
    qualifying_claim_id = models.CharField(max_length=128, blank=True, default="")
    updated_at_utc = models.DateTimeField(default=utc_now)

    class Meta:
        db_table = "care_gaps"
        constraints = [
            models.UniqueConstraint(
                fields=["tenant_id", "golden_member", "measure_code"],
                name="uq_care_gap_member_measure",
            ),
        ]
        indexes = [
            models.Index(
                fields=["tenant_id", "measure_code", "status", "golden_member"],
                name="idx_care_gap_queue",
            ),
        ]


class ConsentEvent(models.Model):
    """Immutable log of explicit opt-out and audited re-opt-in actions."""

    ACTION_OPT_OUT = "opt_out"
    ACTION_RE_OPT_IN = "re_opt_in"

    tenant_id = models.CharField(max_length=64)
    golden_member = models.ForeignKey(
        GoldenMember, on_delete=models.PROTECT, related_name="consent_events", db_index=False
    )
    action = models.CharField(max_length=32)
    channel = models.CharField(max_length=64)
    actor = models.CharField(max_length=128)
    reason = models.CharField(max_length=255)
    event_time_utc = models.DateTimeField()
    correlation_id = models.CharField(max_length=64)
    created_at_utc = models.DateTimeField(default=utc_now)

    class Meta:
        db_table = "consent_events"
        indexes = [
            models.Index(
                fields=["tenant_id", "golden_member", "-event_time_utc"],
                name="idx_consent_history",
            ),
        ]


class AuditLog(models.Model):
    """PHI-free audit log (default 6-year HIPAA retention assumption)."""

    tenant_id = models.CharField(max_length=64)
    actor = models.CharField(max_length=128)
    action = models.CharField(max_length=64)
    opaque_resource_id = models.CharField(max_length=128, blank=True, default="")
    correlation_id = models.CharField(max_length=64)
    status_code = models.IntegerField(default=200)
    detail_code = models.CharField(max_length=64, blank=True, default="")
    created_at_utc = models.DateTimeField(default=utc_now)

    class Meta:
        db_table = "audit_logs"
        indexes = [
            models.Index(fields=["tenant_id", "-created_at_utc"], name="idx_audit_recent"),
        ]


class OutreachOutcome(models.Model):
    """Persisted outreach outcomes (fulfills metadata.json POST /v1/outcomes note)."""

    tenant_id = models.CharField(max_length=64)
    golden_member = models.ForeignKey(
        GoldenMember, on_delete=models.PROTECT, related_name="outreach_outcomes", db_index=False
    )
    measure_code = models.CharField(max_length=16, blank=True, default="")
    channel = models.CharField(max_length=32, default="phone")
    outcome = models.CharField(max_length=64)  # reached | voicemail | no_answer | wrong_number | declined
    actor = models.CharField(max_length=128)
    occurred_at_utc = models.DateTimeField()
    correlation_id = models.CharField(max_length=64)
    created_at_utc = models.DateTimeField(default=utc_now)

    class Meta:
        db_table = "outreach_outcomes"
        indexes = [
            models.Index(
                fields=["tenant_id", "golden_member", "-occurred_at_utc"],
                name="idx_outcomes_history",
            ),
        ]
