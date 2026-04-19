.PHONY: help tidy fmt build test run run-env run-dev run-prod deps-up deps-down clean

GO ?= go
APP := indexer

help:
	@echo "Targets:"
	@echo "  make tidy     - tidy go modules"
	@echo "  make fmt      - format all go files"
	@echo "  make build    - build binary to ./bin/indexer"
	@echo "  make test     - run go test ./..."
	@echo "  make run      - run indexer with current environment"
	@echo "  make run-env  - run indexer with .env.example values"
	@echo "  make run-dev  - run with config/dev.yaml"
	@echo "  make run-prod - run with config/prod.yaml"
	@echo "  make deps-up  - start postgres+kafka via docker compose"
	@echo "  make deps-down- stop docker compose dependencies"
	@echo "  make clean    - remove build artifacts"

tidy:
	$(GO) mod tidy

fmt:
	$(GO) fmt ./...

build:
	@if not exist bin mkdir bin
	$(GO) build -o bin/$(APP) ./cmd/indexer

test:
	$(GO) test ./...

run:
	$(GO) run ./cmd/indexer

run-env:
	powershell -ExecutionPolicy Bypass -Command "$$envFile='.env.example'; Get-Content $$envFile | ForEach-Object { if ($$_ -and -not $$_.StartsWith('#')) { $$kv = $$_ -split '=',2; [System.Environment]::SetEnvironmentVariable($$kv[0], $$kv[1], 'Process') } }; $(GO) run ./cmd/indexer"

run-dev:
	powershell -ExecutionPolicy Bypass -Command "$$env:INDEXER_CONFIG_PATH='config/dev.yaml'; $(GO) run ./cmd/indexer"

run-prod:
	powershell -ExecutionPolicy Bypass -Command "$$env:INDEXER_CONFIG_PATH='config/prod.yaml'; $(GO) run ./cmd/indexer"

deps-up:
	docker compose up -d

deps-down:
	docker compose down

clean:
	@if exist bin rmdir /S /Q bin
