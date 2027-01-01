from __future__ import annotations

import json
import math
import time
import uuid
from datetime import date, timedelta
from typing import Any, List

from django.core.management.base import BaseCommand
from django.db import transaction

from ingest.models import AuditLog, CareGap, GoldenMember
from ingest.services.query import get_member_for_agent, list_eligible_outreach
from ingest.time_utils import utc_now


def _percentile(values: List[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = max(0, min(len(ordered) - 1, math.ceil((pct / 100.0) * len(ordered)) - 1))
    return round(ordered[idx], 2)


class Command(BaseCommand):
    help = "Benchmark single-member lookup and eligible-queue reads against p95 < 200ms SLA."

    def add_arguments(self, parser: Any) -> None:
        parser.add_argument("--seed", type=int, default=1000, help="Temporary members to seed.")
        parser.add_argument("--iterations", type=int, default=100, help="Lookup iterations.")

    def handle(self, *args: Any, **options: Any) -> None:
        tenant_id = f"bench-{uuid.uuid4().hex[:8]}"
        seed_count = max(10, options["seed"])
        iterations = max(10, options["iterations"])
        now = utc_now()

        try:
            with transaction.atomic():
                members = [
                    GoldenMember(
                        tenant_id=tenant_id,
                        first_name=f"Member{i}",
                        last_name="Synth",
                        dob=date(1970, 1, 1) + timedelta(days=i % 3650),
                        enrollment_status="deceased" if i % 20 == 0 else "active",
                        do_not_contact=(i % 10 == 0),
                        created_at_utc=now,
                        updated_at_utc=now,
                    )
                    for i in range(seed_count)
                ]
                GoldenMember.objects.bulk_create(members, batch_size=500)
                seeded_ids = list(
                    GoldenMember.objects.filter(tenant_id=tenant_id).values_list(
                        "golden_id", flat=True
                    )
                )
                gaps = [
                    CareGap(
                        tenant_id=tenant_id,
                        golden_member_id=gid,
                        measure_code="BCS-E" if idx % 2 == 0 else "COL-E",
                        status="open",
                        last_event_time_utc=now,
                        updated_at_utc=now,
                    )
                    for idx, gid in enumerate(seeded_ids)
                ]
                CareGap.objects.bulk_create(gaps, batch_size=500)

            lookup_ms: List[float] = []
            for i in range(iterations):
                gid = seeded_ids[i % len(seeded_ids)]
                t0 = time.perf_counter()
                get_member_for_agent(
                    tenant_id=tenant_id,
                    golden_id=gid,
                    actor="benchmark",
                    correlation_id=f"bench-{i}",
                )
                lookup_ms.append((time.perf_counter() - t0) * 1000.0)

            queue_ms: List[float] = []
            cursor = None
            for i in range(min(20, iterations)):
                t0 = time.perf_counter()
                page = list_eligible_outreach(
                    tenant_id=tenant_id,
                    measure_code="BCS-E",
                    limit=50,
                    cursor=cursor,
                    actor="benchmark",
                    correlation_id=f"bench-q-{i}",
                )
                queue_ms.append((time.perf_counter() - t0) * 1000.0)
                cursor = uuid.UUID(page["next_cursor"]) if page["next_cursor"] else None

            result = {
                "seeded_members": seed_count,
                "iterations": iterations,
                "sla_p95_ms": 200.0,
                "member_lookup_ms": {
                    "p50": _percentile(lookup_ms, 50),
                    "p95": _percentile(lookup_ms, 95),
                    "p99": _percentile(lookup_ms, 99),
                    "meets_sla": _percentile(lookup_ms, 95) < 200.0,
                },
                "eligible_queue_ms": {
                    "p50": _percentile(queue_ms, 50),
                    "p95": _percentile(queue_ms, 95),
                    "p99": _percentile(queue_ms, 99),
                    "meets_sla": _percentile(queue_ms, 95) < 200.0,
                },
            }
            self.stdout.write(json.dumps(result, indent=2, sort_keys=True))
        finally:
            CareGap.objects.filter(tenant_id=tenant_id).delete()
            AuditLog.objects.filter(tenant_id=tenant_id).delete()
            GoldenMember.objects.filter(tenant_id=tenant_id).delete()
