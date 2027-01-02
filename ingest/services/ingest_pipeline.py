from __future__ import annotations

import logging
import time
from typing import Any, Dict, List, Optional, Tuple

from django.conf import settings
from django.db import IntegrityError, transaction
from django.db.models import Exists, OuterRef

from ingest.adapters.orchard_adapter import (
    AdapterValidationError,
    CanonicalClaimRecord,
    CanonicalMemberRecord,
    parse_claim_record,
    parse_member_record,
    summarize_payload_shape,
)
from ingest.logging_utils import hash_identifier, log_safe, new_correlation_id
from ingest.models import (
    AuditLog,
    CareGap,
    CareGapLedger,
    DLQRecord,
    GoldenMember,
    IngestRun,
    MemberLink,
    MetadataSnapshot,
    RawRecord,
    ReviewQueueItem,
    Tenant,
)
from ingest.services.care_gaps import (
    recompute_care_gap,
    record_claim_gap_event,
    record_worklist_gap_signal,
)
from ingest.services.matcher import resolve_or_create_golden_member
from ingest.services.merger import merge_member_into_golden
from ingest.services.orchard_client import OrchardClientProtocol
from ingest.time_utils import utc_now

logger = logging.getLogger(__name__)


def _record_dlq(
    *,
    tenant_id: str,
    source: str,
    record_type: str,
    raw_payload: Any,
    error: AdapterValidationError,
    correlation_id: str,
) -> None:
    id_hint = ""
    if isinstance(raw_payload, dict):
        raw_id = (
            raw_payload.get("member_key")
            or raw_payload.get("member_id")
            or raw_payload.get("claim_id")
        )
        if isinstance(raw_id, str) and raw_id.strip():
            id_hint = hash_identifier(raw_id.strip())

    if not DLQRecord.objects.filter(
        tenant_id=tenant_id,
        source=source,
        record_type=record_type,
        source_record_id_hash=id_hint,
        error_code=error.error_code,
        failing_field=error.failing_field,
        resolved=False,
    ).exists():
        DLQRecord.objects.create(
            tenant_id=tenant_id,
            source=source,
            record_type=record_type,
            source_record_id_hash=id_hint,
            error_code=error.error_code,
            failing_field=error.failing_field,
            payload_shape=summarize_payload_shape(raw_payload),
        )
    log_safe(
        logger,
        logging.WARNING,
        "Quarantined invalid record to DLQ",
        event="dlq_quarantined",
        tenant_id=tenant_id,
        source=source,
        record_type=record_type,
        opaque_id_hash=id_hint,
        error_code=error.error_code,
        field_name=error.failing_field,
        correlation_id=correlation_id,
    )


def _insert_raw_idempotent(
    *,
    tenant_id: str,
    record_type: str,
    source: str,
    source_record_id: str,
    member_key: str,
    event_time_utc: Any,
    payload_hash: str,
    raw_payload: Dict[str, Any],
    unknown_fields: Tuple[str, ...],
) -> bool:
    """Insert an immutable RawRecord; returns True if newly inserted, False if duplicate replay."""
    try:
        with transaction.atomic():
            RawRecord.objects.create(
                tenant_id=tenant_id,
                source=source,
                record_type=record_type,
                source_record_id=source_record_id,
                member_key=member_key,
                event_time_utc=event_time_utc,
                payload_hash=payload_hash,
                raw_payload=raw_payload,
                unknown_fields=list(unknown_fields),
            )
        return True
    except IntegrityError:
        return False


def _sync_metadata_snapshot(
    tenant_id: str,
    source: str,
    client: OrchardClientProtocol,
    correlation_id: str,
) -> Tuple[Optional[str], bool]:
    payload = client.fetch_metadata()
    if not payload:
        return None, False

    schema_hash = getattr(client, "metadata_hash", None) or ""
    if not schema_hash:
        return None, False

    latest = (
        MetadataSnapshot.objects.filter(tenant_id=tenant_id, source=source)
        .order_by("-fetched_at_utc")
        .first()
    )
    drifted = latest is not None and latest.schema_hash != schema_hash
    snap, created = MetadataSnapshot.objects.get_or_create(
        tenant_id=tenant_id,
        source=source,
        schema_hash=schema_hash,
        defaults={"payload": payload},
    )
    if not created and drifted:
        # Refresh fetched_at_utc on schema revert (e.g. A -> B -> A) so latest stays accurate.
        snap.fetched_at_utc = utc_now()
        snap.save(update_fields=["fetched_at_utc"])
    if drifted:
        log_safe(
            logger,
            logging.WARNING,
            "Orchard metadata schema drift detected",
            event="metadata_drift",
            tenant_id=tenant_id,
            source=source,
            schema_hash=schema_hash,
            correlation_id=correlation_id,
        )
    return schema_hash, drifted


def _replay_orphan_claims_for_member(
    tenant_id: str,
    source: str,
    member_key: str,
    golden: Any,
) -> int:
    """Re-evaluate claims that arrived before their corresponding member record."""
    orphan_rows = RawRecord.objects.filter(
        tenant_id=tenant_id,
        source=source,
        record_type=RawRecord.RECORD_TYPE_CLAIM,
        member_key=member_key,
    ).order_by("event_time_utc")

    replayed = 0
    touched_measures = set()
    for row in orphan_rows:
        try:
            claim = parse_claim_record(row.raw_payload, default_source=source)
        except AdapterValidationError:
            continue
        record_claim_gap_event(tenant_id, golden, claim, recompute=False)
        touched_measures.add(claim.measure_code)
        replayed += 1

    for measure_code in sorted(touched_measures):
        recompute_care_gap(tenant_id, golden, measure_code)

    if replayed:
        ReviewQueueItem.objects.filter(
            tenant_id=tenant_id,
            source=source,
            candidate_member_key=member_key,
            reason_code="orphan_claim_waiting_for_member",
            status=ReviewQueueItem.STATUS_OPEN,
        ).update(status=ReviewQueueItem.STATUS_RESOLVED, candidate_golden_member=golden)
    return replayed


def run_ingest_pipeline(
    *,
    tenant_id: str,
    client: OrchardClientProtocol,
    source_name: str = "orchard",
    mode: str = "file",
    since_utc: Optional[str] = None,
    actor: str = "ingest-scheduler",
    correlation_id: Optional[str] = None,
    circuit_breaker_ratio: Optional[float] = None,
    min_records_for_breaker: Optional[int] = None,
) -> Dict[str, Any]:
    """
    Execute an end-to-end idempotent Orchard ingest run for a single tenant.

    Safety guarantees:
    1. Fetches metadata once (never per page) and detects schema drift via hash.
    2. Validates all rows against orchard_adapter BEFORE merging (circuit breaker
       aborts merging the whole batch if > ratio of rows fail breaking validation).
    3. Additive unknown fields are preserved in raw_payload, excluded from agent API,
       and logged by field name only (zero PHI values).
    4. Claims arriving before their member are stored immutably and automatically
       replayed once the member arrives.
    """
    corr_id = correlation_id or new_correlation_id()
    start = time.monotonic()
    cb_ratio = (
        settings.INGEST_CIRCUIT_BREAKER_RATIO
        if circuit_breaker_ratio is None
        else circuit_breaker_ratio
    )
    cb_min = (
        settings.INGEST_CIRCUIT_BREAKER_MIN_RECORDS
        if min_records_for_breaker is None
        else min_records_for_breaker
    )

    Tenant.objects.get_or_create(tenant_id=tenant_id, defaults={"name": tenant_id})
    run = IngestRun.objects.create(
        tenant_id=tenant_id,
        source=source_name,
        mode=mode,
        status="running",
        correlation_id=corr_id,
    )

    counts: Dict[str, Any] = {
        "members_seen": 0,
        "members_raw_new": 0,
        "members_duplicate_skipped": 0,
        "golden_members_created": 0,
        "golden_members_updated": 0,
        "review_queued": 0,
        "claims_seen": 0,
        "claims_raw_new": 0,
        "claims_duplicate_skipped": 0,
        "orphan_claims_queued": 0,
        "orphan_claims_replayed": 0,
        "dlq_count": 0,
        "unknown_field_names": [],
        "metadata_drifted": False,
    }

    try:
        _, drifted = _sync_metadata_snapshot(tenant_id, source_name, client, corr_id)
        counts["metadata_drifted"] = drifted

        # Phase 1: fetch & validate all incoming records before merging (enables circuit breaker).
        valid_members: List[CanonicalMemberRecord] = []
        valid_claims: List[CanonicalClaimRecord] = []
        unknown_field_set = set()

        for raw_member in client.iter_members(since_utc=since_utc):
            counts["members_seen"] += 1
            try:
                parsed = parse_member_record(raw_member, default_source=source_name)
            except AdapterValidationError as exc:
                counts["dlq_count"] += 1
                _record_dlq(
                    tenant_id=tenant_id,
                    source=source_name,
                    record_type=RawRecord.RECORD_TYPE_MEMBER,
                    raw_payload=raw_member,
                    error=exc,
                    correlation_id=corr_id,
                )
                continue
            unknown_field_set.update(parsed.unknown_fields)
            valid_members.append(parsed)

        for raw_claim in client.fetch_recent_claims(since_utc=since_utc):
            counts["claims_seen"] += 1
            try:
                parsed_claim = parse_claim_record(raw_claim, default_source=source_name)
            except AdapterValidationError as exc:
                counts["dlq_count"] += 1
                _record_dlq(
                    tenant_id=tenant_id,
                    source=source_name,
                    record_type=RawRecord.RECORD_TYPE_CLAIM,
                    raw_payload=raw_claim,
                    error=exc,
                    correlation_id=corr_id,
                )
                continue
            unknown_field_set.update(parsed_claim.unknown_fields)
            valid_claims.append(parsed_claim)

        total_seen = counts["members_seen"] + counts["claims_seen"]
        if total_seen >= cb_min and (counts["dlq_count"] / float(total_seen)) > cb_ratio:
            if unknown_field_set:
                counts["unknown_field_names"] = sorted(unknown_field_set)
            run.status = "aborted_circuit_breaker"
            run.counts = counts
            run.finished_at_utc = utc_now()
            run.save()
            AuditLog.objects.create(
                tenant_id=tenant_id,
                actor=actor,
                action="ingest_circuit_breaker",
                opaque_resource_id=str(run.run_id),
                correlation_id=corr_id,
                status_code=422,
                detail_code="dlq_ratio_exceeded",
            )
            log_safe(
                logger,
                logging.ERROR,
                "Ingest batch halted by schema circuit breaker",
                event="ingest_circuit_breaker",
                tenant_id=tenant_id,
                source=source_name,
                run_id=str(run.run_id),
                counts=counts,
                correlation_id=corr_id,
            )
            return {"run_id": str(run.run_id), "status": run.status, "counts": counts}

        if unknown_field_set:
            counts["unknown_field_names"] = sorted(unknown_field_set)
            log_safe(
                logger,
                logging.WARNING,
                "Additive unknown fields observed; preserved in raw store only",
                event="schema_additive_fields",
                tenant_id=tenant_id,
                source=source_name,
                field_names=sorted(unknown_field_set),
                correlation_id=corr_id,
            )
            # Only refresh metadata AFTER passing the circuit breaker (client cooldown applies).
            _sync_metadata_snapshot(tenant_id, source_name, client, corr_id)

        # Phase 2: immutable raw insert + idempotent member matching/merging.
        newly_linked_keys: List[Tuple[str, str, Any]] = []
        gaps_to_recompute: Dict[Tuple[Any, str], Any] = {}
        for member_rec in valid_members:
            inserted = _insert_raw_idempotent(
                tenant_id=tenant_id,
                record_type=RawRecord.RECORD_TYPE_MEMBER,
                source=member_rec.source,
                source_record_id=member_rec.member_key,
                member_key=member_rec.member_key,
                event_time_utc=member_rec.event_time_utc,
                payload_hash=member_rec.payload_hash,
                raw_payload=member_rec.raw_payload,
                unknown_fields=member_rec.unknown_fields,
            )
            if not inserted:
                counts["members_duplicate_skipped"] += 1
                continue

            counts["members_raw_new"] += 1
            with transaction.atomic():
                golden, is_new, is_new_link, queued = resolve_or_create_golden_member(
                    tenant_id, member_rec
                )
                if is_new:
                    counts["golden_members_created"] += 1
                if is_new_link:
                    newly_linked_keys.append((member_rec.source, member_rec.member_key, golden))
                if queued:
                    counts["review_queued"] += 1
                changed = merge_member_into_golden(golden, member_rec, is_new=is_new)
                if changed and not is_new:
                    counts["golden_members_updated"] += 1
                for gap_signal in member_rec.care_gaps:
                    record_worklist_gap_signal(
                        tenant_id,
                        golden,
                        member_rec.source,
                        member_rec.member_key,
                        gap_signal,
                        member_rec.payload_hash,
                        recompute=False,
                    )
                    gaps_to_recompute[(golden.pk, gap_signal.measure_code)] = golden

        # Replay any previously orphaned claims for newly linked keys (including links to existing GoldenMembers).
        for src, mkey, golden in newly_linked_keys:
            counts["orphan_claims_replayed"] += _replay_orphan_claims_for_member(
                tenant_id, src, mkey, golden
            )

        # Phase 3: immutable claim insert + care-gap ledger append.
        for claim_rec in valid_claims:
            inserted = _insert_raw_idempotent(
                tenant_id=tenant_id,
                record_type=RawRecord.RECORD_TYPE_CLAIM,
                source=claim_rec.source,
                source_record_id=claim_rec.claim_id,
                member_key=claim_rec.member_key,
                event_time_utc=claim_rec.event_time_utc,
                payload_hash=claim_rec.payload_hash,
                raw_payload=claim_rec.raw_payload,
                unknown_fields=claim_rec.unknown_fields,
            )
            if not inserted:
                counts["claims_duplicate_skipped"] += 1
                continue

            counts["claims_raw_new"] += 1
            link = (
                MemberLink.objects.select_related("golden_member")
                .filter(
                    tenant_id=tenant_id,
                    source=claim_rec.source,
                    member_key=claim_rec.member_key,
                )
                .first()
            )
            if link is None:
                # Claim arrived before member: preserved in raw_records and queued once for auto-replay.
                if not ReviewQueueItem.objects.filter(
                    tenant_id=tenant_id,
                    source=claim_rec.source,
                    candidate_member_key=claim_rec.member_key,
                    reason_code="orphan_claim_waiting_for_member",
                    status=ReviewQueueItem.STATUS_OPEN,
                ).exists():
                    ReviewQueueItem.objects.create(
                        tenant_id=tenant_id,
                        source=claim_rec.source,
                        candidate_member_key=claim_rec.member_key,
                        reason_code="orphan_claim_waiting_for_member",
                        signal_fields=["member_key"],
                    )
                counts["orphan_claims_queued"] += 1
                continue

            record_claim_gap_event(tenant_id, link.golden_member, claim_rec, recompute=False)
            gaps_to_recompute[(link.golden_member.pk, claim_rec.measure_code)] = link.golden_member

        # Crash-recovery: find any (golden_member_id, measure_code) present in CareGapLedger
        # but missing from materialized CareGap via SQL NOT EXISTS (never loads full tables into RAM).
        missing_pairs = list(
            CareGapLedger.objects.filter(tenant_id=tenant_id)
            .exclude(
                Exists(
                    CareGap.objects.filter(
                        tenant_id=tenant_id,
                        golden_member_id=OuterRef("golden_member_id"),
                        measure_code=OuterRef("measure_code"),
                    )
                )
            )
            .values_list("golden_member_id", "measure_code")
            .distinct()
        )
        if missing_pairs:
            missing_goldens = {
                g.pk: g
                for g in GoldenMember.objects.filter(
                    tenant_id=tenant_id, pk__in=[gid for gid, _ in missing_pairs]
                )
            }
            for gid, mcode in missing_pairs:
                golden_obj = missing_goldens.get(gid)
                if golden_obj is not None:
                    gaps_to_recompute[(gid, mcode)] = golden_obj

        # Recompute each affected (golden_member, measure_code) once per batch.
        for (_, measure_code), golden in gaps_to_recompute.items():
            recompute_care_gap(tenant_id, golden, measure_code)

        run.status = "completed"
        run.counts = counts
        run.finished_at_utc = utc_now()
        run.save()
        AuditLog.objects.create(
            tenant_id=tenant_id,
            actor=actor,
            action="ingest_run_completed",
            opaque_resource_id=str(run.run_id),
            correlation_id=corr_id,
            status_code=200,
        )
    except Exception:
        run.status = "failed"
        run.counts = counts
        run.finished_at_utc = utc_now()
        run.save()
        log_safe(
            logger,
            logging.ERROR,
            "Ingest run failed",
            event="ingest_failed",
            tenant_id=tenant_id,
            source=source_name,
            run_id=str(run.run_id),
            correlation_id=corr_id,
        )
        raise

    duration_ms = round((time.monotonic() - start) * 1000, 2)
    log_safe(
        logger,
        logging.INFO,
        "Ingest run completed",
        event="ingest_completed",
        tenant_id=tenant_id,
        source=source_name,
        run_id=str(run.run_id),
        mode=mode,
        counts=counts,
        duration_ms=duration_ms,
        correlation_id=corr_id,
    )
    return {"run_id": str(run.run_id), "status": run.status, "counts": counts}
