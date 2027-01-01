# Cobalt Springs Member Ingest & Merge Service

Multi-tenant, idempotent **Django 4.2 LTS + Django REST Framework (DRF)** service backed by **PostgreSQL** (both locally and in production). It ingests Orchard member and claim exports idempotently, merges golden records without false merges, reconciles `BCS-E` and `COL-E` care gaps via an append-only event ledger, enforces real-time sticky opt-outs, and serves outreach-safe APIs (`p95 < 200 ms`).

- **Live Deployment:** https://cobalt-member-ingest-merge.onrender.com *(Render Web Service + Aiven PostgreSQL, synthetic data only)*
- **Public Repository:** https://github.com/ankush121998/cobalt_member_ingest_merge
- **Health / Readiness:** `GET /health` · `GET /ready`

> **Data layout:** `data/` holds the 7 attached synthetic stage exports (`members_page_1..5.json`, `recent_claims.json`, `metadata.json`). `sample_data/` is kept solely for regression tests covering malformed/DLQ records, late/out-of-order updates, and multi-source claim reversals.

---

## API Endpoints

| Method | Path | Auth | Purpose |
|---|---|---|---|
| `GET` | `/` | Public | PHI-free service info & endpoint catalog |
| `GET` | `/health` | Public | Liveness probe (no DB query, zero PHI) |
| `GET` | `/ready` | Public | Readiness probe (`SELECT 1` on PostgreSQL, zero PHI) |
| `GET` | `/v1/members/<golden_id>` | Bearer (`agent`/`admin`) | Lookup merged golden record by opaque UUID |
| `POST` | `/v1/members/search` | Bearer (`agent`/`admin`) | Tenant-scoped search via JSON body (no PHI in URLs) |
| `GET` | `/v1/outreach/eligible` | Bearer (`agent`/`admin`) | Keyset-paginated `BCS-E` / `COL-E` outreach-safe queue |
| `POST` | `/v1/members/<golden_id>/consent` | Bearer (`agent`/`admin`) | Real-time synchronous sticky opt-out / audited `re_opt_in` |
| `POST` | `/v1/members/<golden_id>/outcomes` | Bearer (`agent`/`admin`) | Persist outreach outcomes (`metadata.json` note) |
| `GET` | `/v1/admin/status` | Bearer (`admin`) | PHI-free operational counts, merge stats, and latest runs |
| `GET` | `/metrics` | Bearer (`admin`) | Stretch: Prometheus text metrics (zero PHI) |
| `POST` | `/v1/ingest/run` | Bearer (`admin`) | Trigger an idempotent ingest batch (returns metrics only) |

---

## Run Steps

### 1. Local Development (PostgreSQL required)
```bash
git clone https://github.com/ankush121998/cobalt_member_ingest_merge.git
cd cobalt_member_ingest_merge
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
# Edit .env: set a random DJANGO_SECRET_KEY and local PostgreSQL credentials
createdb cobalt_member_ingest
python manage.py migrate
```

Ingest the 7 attached exports (`data/`) twice to prove idempotency:
```bash
python manage.py run_orchard_ingest --tenant cobalt-springs --mode file --data-dir data
python manage.py run_orchard_ingest --tenant cobalt-springs --mode file --data-dir data
# Run 1 -> members_raw_new=112, claims_raw_new=4, dlq_count=0
# Run 2 -> members_raw_new=0, claims_raw_new=0, members_duplicate_skipped=112
```

Start the API server:
```bash
python manage.py runserver 0.0.0.0:8000
```

### 2. Tests, Queue Inspection & Latency Benchmark
```bash
pytest                                                        # 31 tests (PostgreSQL)
python manage.py inspect_queues --tenant cobalt-springs       # PHI-free DLQ / review summary
python manage.py benchmark_reads --seed 5000 --iterations 100 # Verified p95 < 200ms
```

Measured locally on **PostgreSQL 16** (5,000 seeded members):
- `member_lookup` **p95:** `1.47 ms` (SLA `< 200 ms`)
- `eligible_queue` **p95:** `64.62 ms` (SLA `< 200 ms`, down from `248.59 ms` after removing `DISTINCT` across wide JSON rows)

### 3. Docker Compose
```bash
cp .env.example .env
docker compose up --build -d
docker compose --profile tools run --rm ingest-sample
```

### 4. Production Free-Tier Deploy (Aiven PostgreSQL + Render)
1. Provision a free **Aiven** PostgreSQL service and copy its `postgres://...?sslmode=require` URI (`config/settings.py` preserves `sslmode`, `sslrootcert`, and `connect_timeout` from `DATABASE_URL`).
2. Create a **Render Web Service** connected to `main` (**Runtime:** `Docker`, **Instance Type:** `Free`, **Health Check Path:** `/ready`). The `Dockerfile` runs `python manage.py migrate --noinput` automatically and binds `0.0.0.0:${PORT:-8000}` with Gunicorn (`--workers 2 --threads 4 --timeout 120`, staying comfortably below Aiven’s 20-connection free limit).
3. Configure environment variables in Render (never commit real secrets):
   - `DJANGO_SECRET_KEY` — long random secret (required when `DJANGO_DEBUG=false`)
   - `DJANGO_DEBUG` — `false`
   - `DJANGO_ALLOWED_HOSTS` — `cobalt-member-ingest-merge.onrender.com`
   - `DATABASE_URL` — Aiven PostgreSQL Service URI
   - `TENANT_API_KEYS` — JSON map of strong random Bearer tokens → `{tenant_id, actor, role}`
   - `DB_CONN_MAX_AGE` — `30`

### 5. Calling the Deployed API
```bash
export APP_URL="https://cobalt-member-ingest-merge.onrender.com"
export ADMIN_TOKEN="<your-admin-bearer-token>"
export AGENT_TOKEN="<your-cobalt-agent-bearer-token>"

# Health & readiness
curl "$APP_URL/health"
curl "$APP_URL/ready"

# Idempotent ingest (Run 2 reports members_raw_new=0, claims_raw_new=0)
curl -X POST "$APP_URL/v1/ingest/run" \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"mode":"file","data_dir":"data"}'

# Admin status & Prometheus metrics (zero PHI)
curl -H "Authorization: Bearer $ADMIN_TOKEN" "$APP_URL/v1/admin/status"
curl -H "Authorization: Bearer $ADMIN_TOKEN" "$APP_URL/metrics"

# Eligible COL-E queue (keyset paginated)
curl -H "Authorization: Bearer $AGENT_TOKEN" \
  "$APP_URL/v1/outreach/eligible?measure=COL-E&limit=5"

# Search via POST body (no PHI in URLs)
curl -X POST "$APP_URL/v1/members/search" \
  -H "Authorization: Bearer $AGENT_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"last_name":"Iverson","outreach_eligible":true}'

# Real-time sticky opt-out
curl -X POST "$APP_URL/v1/members/<golden_id>/consent" \
  -H "Authorization: Bearer $AGENT_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"action":"opt_out","channel":"phone","reason":"member requested stop"}'

# Record outreach outcome (metadata.json note)
curl -X POST "$APP_URL/v1/members/<golden_id>/outcomes" \
  -H "Authorization: Bearer $AGENT_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"outcome":"reached","channel":"phone","measure":"COL-E"}'
```

---

## Assumptions
- **Scope & deadline:** v1 covers Orchard exports (`/v1/members`, `/v1/claims/recent`, `/v1/metadata`) focused on **`BCS-E`** and **`COL-E`** care gaps with ~5 weeks left in the measure year.
- **Latency & cost split:** 15-minute batch polling is acceptable for members, claims, and screenings; **opt-outs/consent** require a synchronous real-time path. Single managed PostgreSQL + lightweight scheduled command keeps infra modest (`p95 < 200 ms` reads).
- **Orchard rate-limit math:** At `25` records/page and `<= 3 req/s`, a full `269,000`-member scan takes **~60 minutes** (`5M` source records ≈ **18.5 hours**). Hitting 15-min freshness therefore assumes `updated_since` deltas + overlapping claims windows paired with a nightly baseline (or higher Orchard limits: `>= 100/page` or `>= 12 req/s`).
- **Matching & accuracy:** No golden test set exists; target **~0 false merges** (false merges risk wrong-person HIPAA disclosure). `member_key` is stable *within* a source; cross-source linking uses exact normalized `(first_name, last_name, dob_or_birth_year)` only—never phone or address alone.
- **Enrollment & claims defaults:** `pending` enrollment is treated as suppressed (`enrollment_pending`) until active. Qualifying paid claims close gaps; denied claims do not; reversals/voids reopen only if no other qualifying paid claim remains. Missing `enrollment_status` stays blank (does not overwrite `inactive`), and missing `qualifying` defaults to `false`.
- **Compliance & privacy:** All data and queries are strictly tenant-scoped; no PHI in logs or URLs; Django Admin and DRF browsable API are disabled; 6-year HIPAA audit-log retention assumed. Two unsafe requests were explicitly rejected during discovery: production browser-console PHI logging and nightly PHI CSV emails to personal Gmail.
- **Free-tier usage:** Render + Aiven free tiers are for **synthetic data only** (no BAA / HIPAA production PHI).

---

## Cuts (What We Deferred Post-v1)
- **Worklist / steward review UI:** Not required; ambiguous matches and DLQ rows are inspected via `inspect_queues`, `GET /v1/admin/status`, and Postgres tables.
- **Manual unmerge / split API:** Deferred; `member_links` preserves exact rule/source lineage so unmerging is straightforward later.
- **Fuzzy / probabilistic matching & additional sources:** Deferred until a labeled golden set and additional source specs exist.
- **Streaming infra (Kafka / Spark / Celery):** Intentionally avoided to keep cost and ops complexity low for v1.
- **Chunked streaming ingest:** Phase 1 buffers validated delta batches in memory so the batch circuit breaker can abort before merging; switch to chunked staging for massive single-shot baselines.
- **Kubernetes manifest:** Skipped to stay lean; `Dockerfile` and `docker-compose.yml` cover local and cloud deployment.

---

## Data Handling (Findings from the 7 Attached Files)
- **112 members across `members_page_1..5.json` (`snapshot_date: 2026-12-21`):** All 112 `member_key`s are unique (`105 active`, `4 pending`, `3 deceased`, `7 do_not_contact=true`; `SYN-M-362113` is both `pending` and opted out). Suppressing `do_not_contact`, `deceased`, and `pending` leaves **99 outreach-eligible** members (`BCS-E`: 56 open, `COL-E`: 76 open).
- **32 valid phone numbers shared across 2–3 different people:** Phone/address alone **never** merges (`golden_members_created: 112`, `0` false merges); **40** review signals were safely queued in `review_queue`.
- **5 invalid/missing phones kept without dropping members:** `SYN-M-971400` (`"N/A"`), `SYN-M-784174` (`""`), `SYN-M-973609` (`"(713) 555-01"`), `SYN-M-703089` (`"000-000-0000"`), and `SYN-M-677825` (`"5550100"`) normalize to `""`, set `phone_valid=false`, and surface `data_quality_flags: ["invalid_or_missing_phone"]`.
- **Contradictory preferences (`SYN-M-732821`):** Has `phone: true, sms: true, do_not_contact: true`; `do_not_contact: true` always wins and hard-suppresses outreach.
- **Mixed timezone offsets & post-snapshot timestamps:** `last_contact_at` contains `Z` (67), `-05:00` (16), `-06:00` (7), and `null` (22)—normalized strictly to UTC. Two records (`SYN-M-313053`, `SYN-M-338477`) have timestamps after `snapshot_date` (`2026-12-26/27`) and merge independently by newest `last_contact_at_utc`.
- **4 informational claims (`recent_claims.json`: 3 `AWV`, 1 `FLU`):** Stored idempotently in `raw_records` as `claim_status="informational"` with `0` DLQ errors and **no** false closures on `BCS-E`/`COL-E`.
- **Idempotency, ordering & concurrency:** Immutable `raw_records` unique constraint `(tenant_id, source, record_type, source_record_id, event_time_utc, payload_hash)` prevents duplicates. Per-field newest UTC `event_time` wins (tie-break: `(event_time_utc, source_priority, payload_hash)`). Row-locked `select_for_update()` merges save only modified `update_fields`, preventing stale batches from overwriting real-time opt-outs. Delayed `re_opt_in` older than latest `opt_out` returns `409 Conflict`.
- **Crash recovery after worker timeout:** Re-running ingest automatically detects and backfills any `(golden_member, measure_code)` present in `care_gap_ledger` but missing from materialized `care_gaps` (verified after a live Render 30s timeout; Gunicorn timeout raised to `120s`).
- **Schema drift & bad rows:** `/v1/metadata` is cached and hashed (never fetched per page). Unknown additive fields stay in `raw_payload` (excluded from API serializers; field names logged only). Breaking rows are quarantined to deduplicated `dlq_records` with a batch circuit breaker that aborts before wasting metadata refreshes.

---

## Architecture Note (≤ 300 words)

Today, a single PostgreSQL instance handles 269k members per tenant with ACID merges, tenant-scoped composite indexes, row-locked real-time consent, and p95 reads well under 200 ms. Scaling to 5M source records per tenant without blowing the 3 req/s upstream cap or crashing workers requires decoupling ingestion from merging with a durable queue and explicit backpressure.

A lightweight producer polls Orchard deltas (updated_since) plus overlapping claims windows, rate-limited globally via token bucket, writing validated chunks to immutable storage and enqueuing compact (tenant_id, raw_record_id) work items into a bounded queue (e.g., SQS or Redis Streams, partitioned by tenant_id). Stateless merge workers consume in bounded micro-batches, locking one golden_member row at a time. When queue depth crosses a high-water mark, the producer slows or pauses non-critical baseline polling (backpressure), while the synchronous consent write path bypasses the queue so opt-outs always commit immediately. Poison messages move to the DLQ after bounded retries, and idempotency keys make every redelivery a safe no-op. Partition raw_records and audit_logs by tenant_id and event month to keep hot indexes small.

What PostgreSQL gives up: compared to distributed log/OLAP stores (Kafka, ClickHouse, Cassandra), a single Postgres primary gives up unbounded horizontal write throughput, native multi-region active-active writes, and cheap petabyte-scale analytical scans. Read replicas and partitioning push that ceiling well beyond 5M records/tenant before sharding or introducing Kafka becomes worth the added cost and operational complexity.

---

## AI-Usage Note (≤ 150 words)

I used an AI coding assistant (Antigravity / Gemini) to scaffold the Django 4.2 + DRF project, PostgreSQL models, idempotent ingest pipeline, rate-limited Orchard client, test suite, and deployment files, and to draft discovery questions.

What I caught or rejected: (1) Rejected two unsafe stakeholder requests—logging full member records to the browser console in production and emailing a nightly PHI CSV to personal Gmail. (2) Caught a local benchmark regression where .distinct() over wide GoldenMember JSON rows pushed eligible-queue p95 to 248.59 ms; querying via CareGap dropped it to 64.62 ms. (3) Caught a live MultipleObjectsReturned DLQ crash and a Render/Aiven 30s Gunicorn timeout leaving care_gaps half-materialized (added automatic ledger-to-gap crash recovery).

What I did myself: chose Django + DRF and PostgreSQL (including locally), set Aiven + Render deployment and commit strategy, verified every constraint, and tested live endpoints.
