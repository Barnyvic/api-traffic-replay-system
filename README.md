# ReplayFlow: API Traffic Capture & Replay

Capture real HTTP traffic from a running service, store a sanitised copy, replay it against a local or
staging environment, and compare the original and replayed responses.

The full spec is in [`docs/ReplayFlow_PRD.docx`](docs/ReplayFlow_PRD.docx). Read it before changing scope.

## Status

Phase 1 (capture) is built. Progress against the PRD's MVP build order (section 14.1):

- [x] 1. Two simple test services: a source API and a replay target (`examples/`)
- [x] 2. Go collector that forwards a request and captures the response
- [x] 3. Persist a sanitised request/response record in PostgreSQL
- [x] 4. Endpoint to retrieve a capture by ID
- [ ] 5. Replay endpoint that sends the stored request to localhost
- [ ] 6. Persist the replay result
- [ ] 7. Status-code and JSON response comparison
- [ ] 8. Integration tests: failures, timeouts, large payloads, redaction (capture side done)

## How capture works

```
client -> collector -> upstream service
              |
              +-- bounded queue -> sanitise -> PostgreSQL <- admin API <- you
```

- The collector is a streaming reverse proxy. It forwards the request and returns the upstream response
  unchanged; it never waits for storage.
- Capture is **fail-open**: if the queue is full or Postgres is down, traffic still flows, the capture is
  dropped and counted (`GET /__replayflow/stats`).
- Everything is sanitised **before** it is stored: sensitive headers (Authorization, Cookie, Set-Cookie,
  API keys, ...), sensitive URL query parameters, and sensitive JSON fields at any depth (password, pin, otp,
  token, secret, cvv, card number, ...). Each capture records the policy version that was applied.
- Only JSON bodies are stored. A body that is too large, not valid JSON, compressed, of another content type,
  or cut short is **omitted** and the reason is recorded (`bodyOmitted`). Bodies are never truncated, because a
  truncated JSON document could neither be stored nor redacted reliably.

Limits you should know about: redaction works on field names, URL query parameters and headers. A secret
sitting inside a free-text string value, or in a URL path segment, is not detected. Account details are not
redacted by default; add them with JSON path rules in a custom policy.

## Layout

```
cmd/
  collector/       Traffic Collector (capture path)
  api/             Admin API, /admin/v1
  replay-worker/   Replay Worker (replay path, scaffold)
internal/
  sanitization/    header, URL and JSON redaction with a versioned policy
  capture/         capture record, sanitising builder, bounded fail-open pipeline
  collector/       streaming reverse proxy that feeds the pipeline
  storage/         PostgreSQL pool, migration runner, capture repository
  admin/           authenticated /admin/v1 handlers for captures
  config/          environment parsing
  server/          shared /healthz + graceful-shutdown HTTP runner
  replay comparator scheduler worker queue environment metrics   later phases
examples/
  source-api/      demo "production" API          :9000
  replay-target/   demo replay target (slightly different on purpose)   :9001
migrations/        PostgreSQL schema, embedded in the binaries and applied at start-up
tests/integration  end-to-end tests against a real Postgres
docs/              the PRD
```

## Run it

You need Go 1.25+ **or** Docker.

```bash
docker compose up -d --build

# send traffic through the collector (it forwards to the demo source API)
curl -si -X POST http://127.0.0.1:8080/payments?access_token=abc \
  -H 'Content-Type: application/json' -H 'Authorization: Bearer my-secret' \
  -d '{"accountId":"acc_1","amount":2500,"currency":"NGN","pin":"1234"}'
# the response carries X-Capture-Id: <uuid>

# read the sanitised capture back through the admin API
export TOKEN=dev-admin-token-change-me      # ADMIN_TOKEN from docker-compose.yml / .env
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8081/admin/v1/captures | jq
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8081/admin/v1/captures/cap_<uuid>/request | jq

docker compose down -v
```

| Service | Port | Notes |
|---|---|---|
| collector | 8080 | proxies everything except its own `/__replayflow/healthz` and `/__replayflow/stats` |
| api | 8081 | `/healthz` (open) and `/admin/v1/*` (bearer token) |
| replay-worker | 8082 | scaffold: `/healthz` only |
| source-api | 9000 | demo |
| replay-target | 9001 | demo |
| postgres | 55432 | migrations are applied by the collector and API at start-up |

Everything binds to `127.0.0.1`. Postgres uses 55432 so it will not clash with one already on 5432.

### Admin API

All routes need `Authorization: Bearer <ADMIN_TOKEN>` (at least 16 characters; the API refuses to start
without one). Capture ids look like `cap_<uuid>`; a bare uuid is accepted too.

| Method | Path | |
|---|---|---|
| GET | `/admin/v1/captures` | filters: `service`, `environment`, `method`, `path` (`/orders*` for a prefix), `status`, `requestId`, `from`, `to` (RFC 3339), `limit` (1-200), `cursor` |
| GET | `/admin/v1/captures/{id}` | metadata |
| GET | `/admin/v1/captures/{id}/request` | sanitised request |
| GET | `/admin/v1/captures/{id}/response` | sanitised response |
| DELETE | `/admin/v1/captures/{id}` | |

### Configuration

| Variable | Used by | Default |
|---|---|---|
| `DATABASE_URL` | collector, api | required |
| `ADMIN_TOKEN` | api | required, 16+ chars |
| `UPSTREAM_URL` | collector | required, e.g. `http://source-api:9000` |
| `SERVICE_NAME`, `ENVIRONMENT_NAME` | collector | `unknown`, `local` |
| `MAX_BODY_BYTES` | collector | 1048576 |
| `CAPTURE_QUEUE_SIZE`, `CAPTURE_WORKERS` | collector | 1000, 4 |
| `UPSTREAM_TIMEOUT` | collector | `30s` (time to first response byte) |
| `EXPOSE_CAPTURE_ID` | collector | `false` (adds an `X-Capture-Id` response header) |
| `RUN_MIGRATIONS` | collector, api | `true` |
| `COLLECTOR_ADDR`, `API_ADDR`, `WORKER_ADDR` | each | `:8080`, `:8081`, `:8082` |

## Tests

```bash
make check              # vet + unit tests (no database needed)
make test-integration   # starts Postgres via compose, uses a separate replayflow_test database
```

Without Go: `docker run --rm -v "$PWD":/src -w /src golang:1.25 go test ./...`.
The integration and storage tests skip themselves unless `REPLAYFLOW_TEST_DATABASE_URL` is set; they
truncate the `captures` table, so point them at a throwaway database.

## Design rules worth remembering (from the PRD)

- Capture must never block or break the live request path: bounded queues, fail-open by default.
- Replay is always an explicit action against an approved, enabled environment. Production is never a
  default target.
- Secrets (Authorization, Cookie, PINs, OTPs, passwords) are redacted before storage and never replayed.
- Target URLs are validated against SSRF / DNS-rebinding; mutating methods need an explicit policy check.
- Do not add RabbitMQ or Redis until the MVP shows a concrete need.
