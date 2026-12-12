# ReplayFlow: API Traffic Capture & Replay

Capture real HTTP traffic from a running service, store a sanitised copy, replay it against a local or
staging environment, and compare the original and replayed responses.

The full spec is in [`docs/ReplayFlow_PRD.docx`](docs/ReplayFlow_PRD.docx). Read it before changing scope.

## Status

Phases 1 (capture), 2 (replay), 3 (comparison) and 4 (collections and advanced replay) are built. Progress against the PRD's MVP build order (section 14.1):

- [x] 1. Two simple test services: a source API and a replay target (`examples/`)
- [x] 2. Go collector that forwards a request and captures the response
- [x] 3. Persist a sanitised request/response record in PostgreSQL
- [x] 4. Endpoint to retrieve a capture by ID
- [x] 5. Replay endpoint that sends the stored request to localhost
- [x] 6. Persist the replay result
- [x] 7. Status-code and JSON response comparison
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

## How replay works

```
you -> admin API -> bounded job queue -> replay worker -> SSRF-guarded HTTP client -> target environment
                                              |
                                              +-- sanitised result -> PostgreSQL
```

1. **Register an environment** (a replay target). It is disabled by default, only GET/HEAD/OPTIONS are allowed
   by default, and a production environment cannot be enabled unless the operator sets `ALLOW_PRODUCTION_REPLAY`.
2. **Create a replay** for a capture and an environment. The job is queued (`202`) and runs in the API process
   with a bounded number of workers.
3. **Read the result**: status, response, duration, and the final target URL (sanitised).

What protects you:

- **Destination guard.** Every connection, including each redirect hop, is checked *at dial time* against the
  address it actually resolves to, and the connection goes to that checked address, so DNS cannot change between
  the check and the connection. Loopback, private (RFC 1918, ULA, CGNAT) and link-local addresses are refused
  unless the environment sets `allowInternal` (a "controlled local setup"). Cloud metadata addresses
  (169.254.169.254, 100.100.100.200, fd00:ec2::/32), multicast, reserved and documentation ranges are
  **never** reachable, even with `allowInternal`. A name that resolves to a mix of allowed and blocked addresses is
  refused. Proxy environment variables are ignored.
- **Method policy.** A method must be in the environment's `allowedMethods`, and POST/PUT/PATCH/DELETE also need
  `confirmMutating: true` on the replay, because replaying them can create duplicate transactions or change data.
- **Credentials never travel.** Only `Content-Type`, `Accept` and `Accept-Language` are copied from the capture;
  Authorization, Cookie, Host and forwarding headers are dropped. The target receives the environment's own
  credential (`credentialRef: "env:NAME"` reads the `Authorization` value from that environment variable of the API
  process). Credential-bearing header overrides are rejected, and a raw secret pasted as `credentialRef` is
  rejected too.
- **Redacted values must be replaced.** A capture holds `[REDACTED]` where secrets were. If any survive into the
  replay request (a PIN in the body, a token in the query) the replay is **skipped** and says which fields; supply
  `bodyOverrides` / `queryOverrides` (safe test values), or set `allowRedactedPlaceholders` to send them as-is.
- **Stored options are sanitised**, so a test PIN you supply as an override is not kept in the database.
- Replay requests carry `X-Replayflow-Replay`, `X-Replayflow-Replay-Id` and `X-Replayflow-Capture-Id` so the target
  can tell replay traffic apart.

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
  storage/         PostgreSQL pool, migration runner, capture/environment/replay repositories
  environment/     replay targets: validation, destination guard, credential references
  replay/          request builder, HTTP engine, bounded job runner with cancellation
  admin/           authenticated /admin/v1 handlers: captures, environments, replays
  config/          environment parsing
  server/          shared /healthz + graceful-shutdown HTTP runner
  comparator scheduler worker queue metrics   later phases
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

# replay it against the demo replay target
curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  http://127.0.0.1:8081/admin/v1/environments \
  -d '{"name":"local-target","baseUrl":"http://replay-target:9001","enabled":true,"allowInternal":true,"allowedMethods":["GET","POST"]}' | jq
curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  http://127.0.0.1:8081/admin/v1/replays \
  -d '{"captureId":"cap_<uuid>","environmentId":"env_<uuid>","options":{"confirmMutating":true,"bodyOverrides":{"pin":"0000"},"queryOverrides":{"access_token":"test"}}}' | jq
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8081/admin/v1/replays/rpl_<uuid>/results | jq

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

| Method | Path | |
|---|---|---|
| POST | `/admin/v1/environments` | `name`, `baseUrl`, `credentialRef`, `enabled`, `allowInternal`, `production`, `allowedMethods` |
| GET | `/admin/v1/environments`, `/admin/v1/environments/{id}` | ids look like `env_<uuid>` |
| PATCH | `/admin/v1/environments/{id}` | partial update; every change is re-validated |
| DELETE | `/admin/v1/environments/{id}` | `409` if it has replay history: disable it instead |
| POST | `/admin/v1/collections` | `name`, `description`, `captureIds`; ids look like `col_<uuid>` |
| GET | `/admin/v1/collections`, `/admin/v1/collections/{id}` | with the capture count |
| DELETE | `/admin/v1/collections/{id}` | `204`; replay history is kept |
| GET | `/admin/v1/collections/{id}/captures` | member ids in replay order |
| POST | `/admin/v1/collections/{id}/captures` | `captureIds` to add (duplicates ignored) |
| DELETE | `/admin/v1/collections/{id}/captures/{captureId}` | `204`; `404` if it is not a member |
| POST | `/admin/v1/replays` | `environmentId` plus **either** `captureId` **or** `collectionId`, `options` (below), and for collections `mode` and `concurrency`; returns `202` |
| GET | `/admin/v1/replays`, `/admin/v1/replays/{id}` | list filters: `status`, `environmentId`, `collectionId`, `limit`, `cursor` |
| POST | `/admin/v1/replays/{id}/cancel` | `202`; `409` if it already finished |
| GET | `/admin/v1/replays/{id}/results` | the replayed response, duration, errors, `comparisonStatus` |
| GET | `/admin/v1/replays/{id}/comparison` | the comparison report: a summary plus the differences per result |
| POST | `/admin/v1/replays/{id}/comparison` | recompute the report from stored responses with the current ignore paths; sends no traffic; `409` until the job finishes |

Replay `options`: `timeoutMs` (100-60000, default 10000), `followRedirects`, `methodOverride`, `pathOverride`,
`queryOverrides` (`null` removes a parameter), `headerOverrides`, `bodyOverrides` (a JSON merge patch; `null` removes a
field), `confirmMutating`, `allowRedactedPlaceholders`, `compareResponse` (compare the replayed response with the original; see below), `stopOnFailure` (collections only; see below).

Job and result states follow the PRD: jobs are `QUEUED`, `RUNNING`, `COMPLETED`, `PARTIALLY_COMPLETED`, `FAILED`,
`CANCELLED`; results are `SUCCEEDED` (the target answered, whatever the status code), `FAILED`, `TIMED_OUT` or
`SKIPPED`. On start-up the API marks jobs left over from a previous run as failed.

### Collections and sequence replay

A collection is a named, reusable set of captures (at most 1000), added by capture id. Replaying one creates a single
job with one result per capture, listed by `position`.

- **Replay order** is the order the requests originally arrived in (capture time, then id), not the order they were
  added to the collection.
- **`mode: "SEQUENTIAL"`** (the default) sends one request at a time in that order, so a workflow that depends on
  earlier requests behaves as it did originally. `orderingGuaranteed` is `true`.
- **`mode: "CONCURRENT"`** with `concurrency` (default 4, at most `REPLAY_MAX_CONCURRENCY`) is for independent
  requests. Requests *start* in capture order but may run and finish in any order, and the job says
  `orderingGuaranteed: false`.
- **Progress**: `GET /admin/v1/replays/{id}` reports `completedRequests`, `failedRequests`, `skippedRequests` and a
  `progress` object (`done`, `remaining`, `percent`) while the job runs.
- **Failures**: by default the job carries on after a failed or timed-out request. With `options.stopOnFailure`,
  requests that have not started are `SKIPPED` once one fails. A job where every request succeeded is `COMPLETED`,
  one where none did is `FAILED`, anything in between is `PARTIALLY_COMPLETED`.
- **Cancellation** (`POST .../cancel`) stops in-flight requests and marks the rest `SKIPPED`; the job ends `CANCELLED`.
- **Policy** is applied to every member: a method the environment does not allow, or a `POST`/`PUT`/`PATCH`/`DELETE`
  without `confirmMutating`, gives that request a `SKIPPED` result with the reason and the rest still run.
  `methodOverride` and `pathOverride` are rejected for collections.
- Pause and resume are not implemented yet.

### Comparing responses

With `compareResponse: true` each replay is compared with the original response as soon as it finishes. The
comparison is a pure function of the two stored responses, so it can be recomputed (the `POST .../comparison` call)
after changing `COMPARE_IGNORE_PATHS`.

- **Status code** differences are reported as kind `status_code`.
- **JSON bodies** are compared structurally. Object keys are order-independent, arrays are compared by position, and
  `1` equals `1.0`. Differences are `changed`, `type_changed`, `missing` (only in the original) or `added` (only in
  the replay), each with a path such as `$.items[2].id`. Large values are replaced by a size note, and a report holds
  at most 100 differences (`truncated` is set when there were more).
- **Ignored paths** (`COMPARE_IGNORE_PATHS`, comma separated) leave dynamic fields such as timestamps and generated
  ids out of the comparison. Syntax: `$.createdAt`, `$.items[*].id`, `$.meta.*`, `$['odd.key']`. Ignoring a path
  ignores everything below it.
- **Latency** is reported (`originalMs`, `replayedMs`, `deltaMs`) but never changes the status.
- Both bodies are stored redacted by the same policy, so a redacted field never shows up as a difference.

Comparison status is `MATCH`, `MISMATCH`, `NOT_COMPARABLE` (the replay got no response, or a body was not stored, for
example because it was too large or not JSON) or `ERROR`. A status-code difference is still a `MISMATCH` when a body
cannot be compared.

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
| `REPLAY_WORKERS`, `REPLAY_QUEUE_SIZE` | api | 4, 100 |
| `REPLAY_MAX_CONCURRENCY` | api | 10 (most concurrent requests one collection job may ask for; at most workers x this are in flight overall) |
| `REPLAY_MAX_RESPONSE_BYTES` | api | 1048576 |
| `ALLOW_PRODUCTION_REPLAY` | api | `false` |
| `COMPARE_IGNORE_PATHS` | api | empty, e.g. `$.createdAt,$.items[*].id` |
| `COLLECTOR_ADDR`, `API_ADDR`, `WORKER_ADDR` | each | `:8080`, `:8081`, `:8082` |

## Tests

```bash
make check              # vet + unit tests (no database needed)
make test-integration   # starts Postgres via compose, uses a separate replayflow_test database
```

Without Go: `docker run --rm -v "$PWD":/src -w /src golang:1.25 go test ./...`.
The integration and storage tests skip themselves unless `REPLAYFLOW_TEST_DATABASE_URL` is set; they
truncate the capture, environment and replay tables, so point them at a throwaway database, and run the two
packages one at a time (`-p 1`, which `make test-integration` does) because they share it.

## Design rules worth remembering (from the PRD)

- Capture must never block or break the live request path: bounded queues, fail-open by default.
- Replay is always an explicit action against an approved, enabled environment. Production is never a
  default target.
- Secrets (Authorization, Cookie, PINs, OTPs, passwords) are redacted before storage and never replayed.
- Target URLs are validated against SSRF / DNS-rebinding; mutating methods need an explicit policy check.
- Do not add RabbitMQ or Redis until the MVP shows a concrete need.
