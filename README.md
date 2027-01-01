# Cobalt Springs Member Ingest & Merge Service

Multi-tenant, idempotent **Django 4.2 LTS + Django REST Framework (DRF)** service backed by **PostgreSQL** (both locally and in production). It ingests Orchard member and claim exports idempotently, merges golden records without false merges, reconciles `BCS-E` and `COL-E` care gaps via an event ledger, enforces real-time sticky opt-outs, and serves outreach-safe APIs (`p95 < 200 ms`).

> **Real build-stage data loaded:** `data/` contains the 7 attached synthetic exports (`members_page_1..5.json`, `recent_claims.json`, `metadata.json`). `sample_data/` is kept only for regression tests covering malformed/DLQ, out-of-order, and multi-source claim scenarios.

---

## Endpoints

| Method | Path | Auth | Purpose |
|---|---|---|---|
| `GET` | `/health` | Public | Liveness probe (no DB hit, zero PHI) |
| `GET` | `/ready` | Public | Readiness probe (`SELECT 1` on PostgreSQL, zero PHI) |
| `GET` | `/v1/members/<golden_id>` | Bearer (`agent`/`admin`) | Lookup merged golden record by opaque UUID |
| `POST` | `/v1/members/search` | Bearer (`agent`/`admin`) | Tenant-scoped search via JSON body (keeps PHI out of URLs) |
| `GET` | `/v1/outreach/eligible` | Bearer (`agent`/`admin`) | Keyset-paginated `BCS-E`/`COL-E` outreach-safe queue |
| `POST` | `/v1/members/<golden_id>/consent` | Bearer (`agent`/`admin`) | Real-time synchronous opt-out / audited `re_opt_in` |
| `POST` | `/v1/members/<golden_id>/outcomes` | Bearer (`agent`/`admin`) | Persist outreach outcomes (`metadata.json` note) |
| `GET` | `/v1/admin/status` | Bearer (`admin`) | PHI-free operational counts, merge stats, and latest runs |
| `GET` | `/metrics` | Bearer (`admin`) | Stretch: Prometheus text metrics (zero PHI) |
| `POST` | `/v1/ingest/run` | Bearer (`admin`) | Trigger an idempotent ingest batch (returns metrics only) |

---

## Run Steps

### Local (PostgreSQL required)
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# Edit .env with a real DJANGO_SECRET_KEY and local PostgreSQL credentials
createdb cobalt_member_ingest
python manage.py migrate
python manage.py run_orchard_ingest --tenant cobalt-springs --mode file --data-dir data
# Run a second time to verify idempotency (members_raw_new=0, claims_raw_new=0):
python manage.py run_orchard_ingest --tenant cobalt-springs --mode file --data-dir data
python manage.py runserver 0.0.0.0:8000
```

### Tests & Benchmarks
```bash
pytest
python manage.py inspect_queues --tenant cobalt-springs
python manage.py benchmark_reads --seed 5000 --iterations 100
```

### Docker Compose
```bash
cp .env.example .env
docker compose up --build -d
docker compose --profile tools run --rm ingest-sample
```

### Free Cloud Deployment (Aiven PostgreSQL + Render)
1. Create a free **Aiven** PostgreSQL service and copy its `postgres://...?sslmode=require` URI (`settings.py` preserves `sslmode` from `DATABASE_URL`).
2. Push this repo to GitHub (never commit `.env`).
3. Create a **Render Web Service** (Docker runtime, Free tier, Health Check Path: `/ready`). The `Dockerfile` automatically runs `python manage.py migrate --noinput` and binds `0.0.0.0:${PORT:-8000}` with Gunicorn (`--workers 2 --threads 4` to stay safely under Aiven's 20-connection free cap).
4. Configure env vars on Render: `DJANGO_SECRET_KEY`, `DJANGO_DEBUG=false`, `DJANGO_ALLOWED_HOSTS`, `DATABASE_URL`, and `TENANT_API_KEYS` (with fresh strong tokens).

---

## Assumptions
- **Scope & deadline:** `BCS-E` and `COL-E` care gaps from Orchard exports (`/v1/members`, `/v1/claims/recent`, `/v1/metadata`) for the remaining ~5 weeks of the measure year.
- **API contract:** Production serves 25 records/page at `<= 3 req/s`; full 269k-member scans take ~60 min (`5M` rows ≈ 18.5 hrs), so 15-min freshness assumes `updated_since` deltas + overlapping claims windows paired with a nightly baseline. Auth uses Bearer tokens; `429`/`5xx` use `Retry-After`/exponential backoff.
- **Matching & safety:** `member_key` is stable per source; cross-source matching uses exact normalized `(first_name, last_name, dob)` only (~0 false merges, no golden test set). Paid qualifying claims close gaps; denied don't; reversals reopen only if no other qualifying paid claim remains. Missing `enrollment_status` and `qualifying` default conservatively.
- **Compliance & ops:** All access is tenant-scoped; no PHI in logs or URLs; Django Admin disabled; 6-year HIPAA audit-log retention baseline.

## What We Cut
- **Worklist / steward review UI:** Deferred (not required; queue is exposed via `inspect_queues` and `review_queue` table).
- **Manual unmerge / split endpoint:** Deferred post-v1 (links are preserved in `member_links` so unmerging is feasible later).
- **Fuzzy / probabilistic matching & extra sources:** Deferred until a labeled golden test set and additional source specs exist.
- **Streaming infrastructure (Kafka/Spark/Celery):** Avoided to keep costs modest; single Postgres + scheduled management command satisfies SLA.
- **Chunked streaming ingest:** Phase 1 buffers validated delta batches in memory to enable the batch circuit breaker cleanly; switch to chunked staging before running massive single-shot baselines.

## How We Handled Problems in the Data (Findings from `data/`)
- **112 members across 5 pages (`snapshot_date: 2026-12-21`):** All 112 `member_key`s are unique (`105 active`, `4 pending`, `3 deceased`, `7 do_not_contact=true`; `SYN-M-362113` is both `pending` and `do_not_contact`). We treat `pending` as suppressed (`enrollment_pending`), leaving **99 outreach-eligible** members (`COL-E`: 76 open, `BCS-E`: 56 open).
- **32 valid phone numbers shared across 2–3 different people:** Shared phone/address **never** triggers a merge (`golden_members_created: 112`, `0` false merges); **40** review signals were safely queued in `review_queue`.
- **5 invalid/missing phone values kept without dropping members:** `SYN-M-971400` (`"N/A"`), `SYN-M-784174` (`""`), `SYN-M-973609` (`"(713) 555-01"`), `SYN-M-703089` (`"000-000-0000"`), and `SYN-M-677825` (`"5550100"`) are normalized to `""`, marked `phone_valid=false`, and surfaced via `data_quality_flags: ["invalid_or_missing_phone"]`.
- **Contradictory contact preferences (`SYN-M-732821`):** Has `phone: true, sms: true, do_not_contact: true`; `do_not_contact: true` always wins and suppresses outreach.
- **Mixed timezone offsets & post-snapshot timestamps:** `last_contact_at` arrives with `Z` (67), `-05:00` (16), `-06:00` (7), and `null` (22)—normalized strictly to UTC. Two timestamps (`SYN-M-313053`, `SYN-M-338477`) are dated `2026-12-26/27` (after `snapshot_date 2026-12-21`) and are merged independently by newest `last_contact_at_utc`.
- **4 informational claims in `recent_claims.json` (`3 AWV`, `1 FLU`):** Stored idempotently in `raw_records` as `claim_status="informational"` without DLQ errors and without falsely closing `BCS-E`/`COL-E` gaps.
- **Idempotency & late/out-of-order rules:** Immutable `raw_records` unique key makes replays safe no-ops (Run 2: `0` new rows, `112` members + `4` claims skipped). Concurrent batch merges lock `GoldenMember` with `select_for_update()` and save only changed `update_fields`; delayed `re_opt_in` older than latest `opt_out` returns `409 Conflict`.
- **Schema drift & bad rows:** `/v1/metadata` is cached and hashed (never fetched per page). Unknown additive fields stay in `raw_payload` (excluded from API serializers; names logged only). Breaking rows go to deduplicated `dlq_records` with a batch circuit breaker.
- **`POST /v1/outcomes` gap noted in `metadata.json`:** Implemented as `POST /v1/members/<golden_id>/outcomes` backed by `outreach_outcomes`.

---

## Architecture Note (≤ 300 words)

Today, a single PostgreSQL instance handles 269k members per tenant with ACID merges, tenant-scoped composite indexes, row-locked real-time consent, and p95 reads well under 200 ms. Scaling to 5M source records per tenant without blowing the 3 req/s upstream cap or crashing workers requires decoupling ingestion from merging with a durable queue and explicit backpressure.

A lightweight producer polls Orchard deltas (updated_since) plus overlapping claims windows, rate-limited globally via token bucket, writing validated chunks to immutable storage and enqueuing compact (tenant_id, raw_record_id) work items into a bounded queue (e.g., SQS or Redis Streams, partitioned by tenant_id). Stateless merge workers consume in bounded micro-batches, locking one golden_member row at a time. When queue depth crosses a high-water mark, the producer slows or pauses non-critical baseline polling (backpressure), while the synchronous consent write path bypasses the queue so opt-outs always commit immediately. Poison messages move to the DLQ after bounded retries, and idempotency keys make every redelivery a safe no-op. Partition raw_records and audit_logs by tenant_id and event month to keep hot indexes small.

What PostgreSQL gives up: compared to distributed log/OLAP stores (Kafka, ClickHouse, Cassandra), a single Postgres primary gives up unbounded horizontal write throughput, native multi-region active-active writes, and cheap petabyte-scale analytical scans. Read replicas and partitioning push that ceiling well beyond 5M records/tenant before sharding or introducing Kafka becomes worth the added cost and operational complexity.

---

## AI-Usage Note (≤ 150 words)

I used an AI coding assistant (Antigravity / Gemini) to scaffold the Django 4.2 + DRF project structure, PostgreSQL models, idempotent ingest pipeline, rate-limited Orchard client, test suite, and deployment files, and to draft the kickoff discovery questions.

What I caught or rejected: (1) Rejected two unsafe stakeholder requests flagged during discovery—logging full member records to the browser console in production and emailing a nightly PHI CSV to personal Gmail. (2) Caught an architectural performance issue during local PostgreSQL benchmarking: using .distinct() over wide GoldenMember JSON rows pushed the eligible-queue p95 to 248.59 ms; rewriting it via CareGap dropped p95 to 64.62 ms. (3) Caught a live MultipleObjectsReturned crash in DLQ deduplication on repeated runs.

What I did myself: chose Django + DRF and PostgreSQL (including locally), set commit/deployment decisions (Aiven + Render), validated every constraint, reviewed bugs/redundancy, and verified end-to-end behavior.
