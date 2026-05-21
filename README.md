# multi-tenant-saas
# Batch Text Analyzer

High-throughput multi-tenant text analysis backend. Accepts large batches of text, processes them concurrently against a third-party API, and exposes real-time status and result endpoints.

---

## Quick Start

```bash
# 1. Clone and enter the repo
git clone <your-repo>
cd batch-analyzer

# 2. Copy env file and set your third-party API URL/key
cp .env.example .env
# Edit THIRD_PARTY_API_URL and THIRD_PARTY_API_KEY as needed

# 3. Start everything
docker compose up --build

# API is now at http://localhost:8000
# The third-party mock should be running at :8080
```

---

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `THIRD_PARTY_API_URL` | `http://host.docker.internal:8080` | URL of the mock third-party API |
| `THIRD_PARTY_API_KEY` | `test-key` | API key for the third-party service |
| `DATABASE_URL` | *(set in compose)* | Async PostgreSQL URL |
| `REDIS_URL` | *(set in compose)* | Redis URL for rate limiting |
| `CELERY_BROKER_URL` | *(set in compose)* | Redis URL for Celery broker |
| `CHUNK_SIZE` | `50` | Items per chunk task |
| `MAX_CONCURRENCY` | `10` | Max concurrent item calls per chunk |
| `MAX_ITEM_RETRIES` | `5` | Retries before permanent failure |
| `DEFAULT_RATE_LIMIT_CAPACITY` | `100` | Token bucket capacity per tenant |
| `DEFAULT_RATE_LIMIT_REFILL_RATE` | `10.0` | Tokens/second refill rate |

---

## API

### Submit a Batch

```
POST /batches
X-Tenant-ID: my-tenant
Idempotency-Key: unique-request-id-123
Content-Type: application/json

{
  "items": ["text one", "text two", "text three"]
}
```

**Response 202:**
```json
{
  "batch_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "pending",
  "total_items": 3
}
```

- Same key + same payload → `202` with original `batch_id` (no duplicate work)
- Same key + different payload → `409 Conflict`

---

### Get Batch Status

```
GET /batches/{batch_id}
X-Tenant-ID: my-tenant
```

```json
{
  "batch_id": "550e8400-...",
  "tenant_id": "my-tenant",
  "status": "processing",
  "total": 1000,
  "done": 420,
  "failed": 3,
  "created_at": "2025-01-01T00:00:00Z",
  "updated_at": "2025-01-01T00:01:23Z"
}
```

Possible `status` values: `pending` | `processing` | `completed` | `partially_failed` | `failed`

---

### Get Results (queryable while running)

```
GET /batches/{batch_id}/results
X-Tenant-ID: my-tenant
```

```json
{
  "batch_id": "...",
  "status": "processing",
  "items": [
    {"item_id": "...", "item_index": 0, "status": "succeeded", "result": "positive"},
    {"item_id": "...", "item_index": 1, "status": "succeeded", "result": "neutral"}
  ]
}
```

---

### Get Failures

```
GET /batches/{batch_id}/failures
X-Tenant-ID: my-tenant
```

```json
{
  "batch_id": "...",
  "status": "partially_failed",
  "failures": [
    {
      "item_id": "...",
      "item_index": 7,
      "attempt_count": 5,
      "last_error": "Exhausted 5 retries. Last error: HTTP 500: ..."
    }
  ]
}
```

---

### Health Check

```
GET /health
→ {"status": "ok"}
```

---

## Running Tests

```bash
# Install dependencies locally (or run inside the container)
pip install -r requirements.txt

# Run all tests
pytest

# Run specific test files
pytest tests/test_idempotency.py -v
pytest tests/test_rate_limiter.py -v
pytest tests/test_partial_failure.py -v
pytest tests/test_third_party_client.py -v
```

Tests use SQLite in-memory + fakeredis — no real infrastructure needed.

---

## Design Notes

### Idempotency (two layers)

**Request level:** Every `POST /batches` requires an `Idempotency-Key` header. We store `(tenant_id, idempotency_key) → (batch_id, payload_hash)` in a Postgres table. On replay:
- Same payload → return original `batch_id`, skip task dispatch
- Different payload → `409 Conflict`

**Item level:** Each `BatchItem` has an explicit `status` column (`pending → processing → succeeded/failed`). Before calling the third-party API, we persist `status=processing`. On retry/crash recovery, any item already in `succeeded` or `failed` is skipped. Items stuck in `processing` are reclaimed to `pending` when the batch task restarts.

### Rate Limiting

Lua script in Redis implements a token bucket atomically. The script reads the current token count + last refill timestamp, refills proportional to elapsed time, and either consumes a token or rejects — all in a single round-trip. This is correct under concurrent workers sharing Redis.

Workers spin-wait for tokens with exponential backoff (capped at 5s) rather than dropping work.

### Async Processing

`process_batch` (Celery, queue=`batches`) → fans out N `process_chunk` tasks (queue=`chunks`).  
Each `process_chunk` uses `asyncio.Semaphore` to bound in-flight third-party calls.

- `task_acks_late=True` + `task_reject_on_worker_lost=True` ensures tasks re-queue on worker crash
- Batch orchestrator reclaims stale `processing` items on every invocation

### Partial Failure

`recompute_batch_status` counts items by status after each chunk completes:
- All done → `completed`
- Some done, some failed → `partially_failed`  
- All failed → `failed`
- Any pending/processing → `processing`

Results endpoint always returns completed items, regardless of overall batch state.