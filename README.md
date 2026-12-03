# ReplayFlow: API Traffic Capture & Replay

Capture real HTTP traffic from a running service, store a sanitised copy, replay it against a local or
staging environment, and compare the original and replayed responses.

The full spec is in [`docs/ReplayFlow_PRD.docx`](docs/ReplayFlow_PRD.docx). Read it before changing scope.

## Status

Scaffold. The structure, shared server plumbing, schema, demo services and Docker stack exist; the
product logic does not yet. Progress against the PRD's MVP build order (section 14.1):

- [x] 1. Two simple test services: a source API and a replay target (`examples/`)
- [ ] 2. Go collector that forwards a request and captures the response
- [ ] 3. Persist a sanitised request/response record in PostgreSQL
- [ ] 4. Endpoint to retrieve a capture by ID
- [ ] 5. Replay endpoint that sends the stored request to localhost
- [ ] 6. Persist the replay result
- [ ] 7. Status-code and JSON response comparison
- [ ] 8. Integration tests: failures, timeouts, large payloads, redaction

## Layout

```
cmd/
  collector/       Traffic Collector (capture path)
  api/             Admin API, /admin/v1
  replay-worker/   Replay Worker (replay path)
internal/
  collector capture replay comparator scheduler worker
  storage queue environment sanitization metrics admin   one package per PRD component
  server/          shared /healthz + graceful-shutdown HTTP runner
examples/
  source-api/      demo "production" API          :9000
  replay-target/   demo replay target (slightly different on purpose)   :9001
migrations/        PostgreSQL schema (PRD section 10)
tests/             integration, concurrency, load
docs/              the PRD
```

The capture path and the replay path are separate programs on purpose: replay workers can be down without
affecting the collector (PRD section 6).

## Run it

You need Go 1.25+ **or** Docker.

```bash
# with Go installed
make check          # vet + tests
make run-source     # in separate terminals: run-target, run-collector, run-api, run-worker

# with Docker only (no Go needed)
docker compose up -d --build
curl http://127.0.0.1:9000/users/42    # source API
curl http://127.0.0.1:9001/users/42    # replay target: same request, slightly different response
docker compose down -v
```

| Service | Port | Notes |
|---|---|---|
| collector | 8080 | scaffold: `/healthz` only, everything else 501 |
| api | 8081 | scaffold: `/healthz`, `/admin/v1/*` returns 501 |
| replay-worker | 8082 | scaffold: `/healthz` only |
| source-api | 9000 | demo |
| replay-target | 9001 | demo |
| postgres | 55432 | schema from `migrations/0001_init.up.sql` loaded on first start |

Everything binds to `127.0.0.1`. Postgres uses 55432 so it will not clash with one already on 5432.

### Demo services

Both expose `GET /users/{id}`, `POST /payments`, `GET /slow?ms=`, `GET /error` and `GET /healthz`. The
target differs from the source on purpose (an extra `tier` field on users, `PENDING_REVIEW` instead of
`ACCEPTED` on payments) and both return dynamic fields (`requestedAt`, `createdAt`, payment ids), so the
comparison engine has real differences and real noise to deal with.

## Design rules worth remembering (from the PRD)

- Capture must never block or break the live request path: bounded queues, fail-open by default.
- Replay is always an explicit action against an approved, enabled environment. Production is never a
  default target.
- Secrets (Authorization, Cookie, PINs, OTPs, passwords) are redacted before storage and never replayed.
- Target URLs are validated against SSRF / DNS-rebinding; mutating methods need an explicit policy check.
- Do not add RabbitMQ or Redis until the MVP shows a concrete need.
