from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from django.conf import settings
from django.core.management.base import BaseCommand

from ingest.services.ingest_pipeline import run_ingest_pipeline
from ingest.services.orchard_client import OrchardFileClient, build_orchard_http_client


class Command(BaseCommand):
    help = "Run an idempotent Orchard ingest-and-merge batch for a tenant (PHI-free output)."

    def add_arguments(self, parser: Any) -> None:
        parser.add_argument("--tenant", required=True, help="Tenant identifier (e.g. cobalt-springs).")
        parser.add_argument("--source", default="orchard", help="Source name tag.")
        parser.add_argument(
            "--mode",
            choices=["file", "api"],
            default="file",
            help="Use local JSON export files or live Orchard HTTP API.",
        )
        parser.add_argument(
            "--data-dir",
            default=str(settings.BASE_DIR / "sample_data"),
            help="Directory containing metadata.json, members*.json, claims*.json.",
        )
        parser.add_argument(
            "--since-utc",
            default=None,
            help="Optional ISO-8601 UTC delta timestamp for incremental sync.",
        )

    def handle(self, *args: Any, **options: Any) -> None:
        mode = options["mode"]
        if mode == "file":
            client = OrchardFileClient(Path(options["data_dir"]))
            result = run_ingest_pipeline(
                tenant_id=options["tenant"],
                client=client,
                source_name=options["source"],
                mode=mode,
                since_utc=options["since_utc"],
                actor="cli:run_orchard_ingest",
            )
        else:
            with build_orchard_http_client() as client:
                result = run_ingest_pipeline(
                    tenant_id=options["tenant"],
                    client=client,
                    source_name=options["source"],
                    mode=mode,
                    since_utc=options["since_utc"],
                    actor="cli:run_orchard_ingest",
                )
        self.stdout.write(json.dumps(result, indent=2, sort_keys=True))
