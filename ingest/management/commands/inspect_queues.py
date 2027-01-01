from __future__ import annotations

import json
from typing import Any

from django.core.management.base import BaseCommand

from ingest.models import DLQRecord, GoldenMember, IngestRun, RawRecord, ReviewQueueItem


class Command(BaseCommand):
    help = "Inspect tenant ingest runs, DLQ summary, and review queue (strictly PHI-free)."

    def add_arguments(self, parser: Any) -> None:
        parser.add_argument("--tenant", required=True, help="Tenant identifier.")

    def handle(self, *args: Any, **options: Any) -> None:
        tenant_id = options["tenant"]
        dlq_items = list(
            DLQRecord.objects.filter(tenant_id=tenant_id, resolved=False)
            .order_by("-created_at_utc")[:20]
            .values(
                "id",
                "source",
                "record_type",
                "source_record_id_hash",
                "error_code",
                "failing_field",
                "payload_shape",
                "created_at_utc",
            )
        )
        review_items = list(
            ReviewQueueItem.objects.filter(tenant_id=tenant_id, status=ReviewQueueItem.STATUS_OPEN)
            .order_by("-created_at_utc")[:20]
            .values(
                "id",
                "source",
                "reason_code",
                "signal_fields",
                "candidate_golden_member_id",
                "created_at_utc",
            )
        )
        latest_runs = list(
            IngestRun.objects.filter(tenant_id=tenant_id)
            .order_by("-started_at_utc")[:5]
            .values("run_id", "mode", "status", "counts", "started_at_utc", "finished_at_utc")
        )

        output = {
            "tenant_id": tenant_id,
            "summary": {
                "raw_records_total": RawRecord.objects.filter(tenant_id=tenant_id).count(),
                "golden_members_total": GoldenMember.objects.filter(tenant_id=tenant_id).count(),
                "open_dlq_total": DLQRecord.objects.filter(
                    tenant_id=tenant_id, resolved=False
                ).count(),
                "open_review_total": ReviewQueueItem.objects.filter(
                    tenant_id=tenant_id, status=ReviewQueueItem.STATUS_OPEN
                ).count(),
            },
            "latest_runs": latest_runs,
            "open_dlq_sample": dlq_items,
            "open_review_sample": review_items,
        }
        self.stdout.write(json.dumps(output, indent=2, default=str, sort_keys=True))
