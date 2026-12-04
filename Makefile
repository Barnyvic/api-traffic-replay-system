GO ?= go
TEST_DB ?= postgres://replayflow:replayflow@127.0.0.1:55432/replayflow_test?sslmode=disable

.PHONY: build test vet fmt check test-integration run-collector run-api run-worker run-source run-target up down

build:
	$(GO) build -o bin/ ./cmd/... ./examples/source-api ./examples/replay-target

test:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

fmt:
	$(GO) fmt ./...

check: vet test

test-integration:
	docker compose up -d postgres
	until docker compose exec -T postgres pg_isready -U replayflow >/dev/null 2>&1; do sleep 1; done
	docker compose exec -T postgres psql -U replayflow -d replayflow -c "CREATE DATABASE replayflow_test" >/dev/null 2>&1 || true
	REPLAYFLOW_TEST_DATABASE_URL="$(TEST_DB)" $(GO) test -race -count=1 -p 1 ./internal/storage ./tests/integration

run-collector:
	$(GO) run ./cmd/collector

run-api:
	$(GO) run ./cmd/api

run-worker:
	$(GO) run ./cmd/replay-worker

run-source:
	$(GO) run ./examples/source-api

run-target:
	$(GO) run ./examples/replay-target

up:
	docker compose up -d --build

down:
	docker compose down
