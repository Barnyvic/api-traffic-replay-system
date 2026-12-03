GO ?= go

.PHONY: build test vet fmt check run-collector run-api run-worker run-source run-target up down

build:
	$(GO) build -o bin/ ./cmd/... ./examples/source-api ./examples/replay-target

test:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

fmt:
	$(GO) fmt ./...

check: vet test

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
