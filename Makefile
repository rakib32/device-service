# An inherited GOROOT from another toolchain breaks the selected go binary
# (wrong stdlib, empty GOPROXY defaults), so never pass it down.
unexport GOROOT

# Prefer a local Go 1.25 SDK when present; override with `make GO=/path/to/go`.
GO ?= $(if $(wildcard $(HOME)/sdk/go1.25.8/bin/go),$(HOME)/sdk/go1.25.8/bin/go,go)
# Sub-commands (e.g. `go tool covdata` during -cover) re-invoke `go` from PATH,
# so make sure it resolves to the same toolchain.
ifneq ($(GO),go)
export PATH := $(patsubst %/,%,$(dir $(GO))):$(PATH)
endif

BINARY       := device-service
PKG          := ./...
VERSION      ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS      := -s -w -X main.version=$(VERSION)
MIGRATIONS   := migrations/postgres
POSTGRES_HOST_PORT ?= 5432
REDIS_HOST_PORT    ?= 6379
export POSTGRES_HOST_PORT REDIS_HOST_PORT VERSION
DATABASE_URL ?= postgres://devices:devices@localhost:$(POSTGRES_HOST_PORT)/devices?sslmode=disable
REDIS_ADDR   ?= localhost:$(REDIS_HOST_PORT)

# Pinned tool versions (run via `go run`, nothing to install globally).
GOLANGCI_LINT_VERSION := v2.12.2
MIGRATE_VERSION := v4.19.1
SQLC_VERSION    := v1.30.0
MOQ_VERSION     := v0.6.0
SWAG_VERSION    := v1.16.6

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show available targets
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z0-9_-]+:.*##/ {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

.PHONY: tidy
tidy: ## Tidy go.mod/go.sum
	$(GO) mod tidy

.PHONY: build
build: ## Build the service binary into ./build
	CGO_ENABLED=0 $(GO) build -trimpath -ldflags "$(LDFLAGS)" -o build/$(BINARY) ./cmd/$(BINARY)

.PHONY: run
run: ## Run the service locally (needs `make compose-up`)
	DATABASE_URL="$(DATABASE_URL)" REDIS_ADDR="$(REDIS_ADDR)" $(GO) run ./cmd/$(BINARY)

.PHONY: test
test: ## Run unit tests with the race detector and coverage
	$(GO) test -race -count=1 -cover $(PKG)

.PHONY: test-integration
test-integration: ## Run integration tests (needs Docker for testcontainers)
	$(GO) test -race -count=1 -tags integration -cover $(PKG)

.PHONY: cover
cover: ## Write an HTML coverage report (unit + integration) to coverage.html
	$(GO) test -race -count=1 -tags integration -coverprofile=coverage.out $(PKG)
	$(GO) tool cover -func=coverage.out | tail -1
	$(GO) tool cover -html=coverage.out -o coverage.html

.PHONY: vet
vet: ## Run go vet (including integration-tagged files)
	$(GO) vet -tags integration $(PKG)

.PHONY: lint
lint: ## Run golangci-lint
	$(GO) run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION) run $(PKG)

.PHONY: generate
generate: ## Regenerate moq mocks (go:generate directives)
	$(GO) generate $(PKG)

.PHONY: sqlc
sqlc: ## Regenerate type-safe query code from db/queries
	$(GO) run github.com/sqlc-dev/sqlc/cmd/sqlc@$(SQLC_VERSION) generate

.PHONY: swagger
swagger: ## Regenerate OpenAPI docs into ./docs
	$(GO) run github.com/swaggo/swag/cmd/swag@$(SWAG_VERSION) init -g cmd/$(BINARY)/main.go -o docs --parseInternal

.PHONY: migrate-up
migrate-up: ## Apply all migrations to DATABASE_URL
	$(GO) run -tags pgx5 github.com/golang-migrate/migrate/v4/cmd/migrate@$(MIGRATE_VERSION) -path $(MIGRATIONS) -database "$(subst postgres://,pgx5://,$(DATABASE_URL))" up

.PHONY: migrate-down
migrate-down: ## Roll back the last migration
	$(GO) run -tags pgx5 github.com/golang-migrate/migrate/v4/cmd/migrate@$(MIGRATE_VERSION) -path $(MIGRATIONS) -database "$(subst postgres://,pgx5://,$(DATABASE_URL))" down 1

.PHONY: migrate-create
migrate-create: ## Create a migration pair: make migrate-create name=add_x
	$(GO) run -tags pgx5 github.com/golang-migrate/migrate/v4/cmd/migrate@$(MIGRATE_VERSION) create -ext sql -dir $(MIGRATIONS) -seq $(name)

.PHONY: up
up: ## Build and start Postgres, Redis and the service (http://localhost:8080)
	docker compose up -d --build --wait postgres redis app

.PHONY: up-replicas
up-replicas: ## Like `up`, plus a second replica (http://localhost:8081)
	docker compose --profile replica up -d --build --wait

.PHONY: down
down: ## Stop the whole stack and remove volumes
	docker compose --profile replica down -v

.PHONY: logs
logs: ## Follow the service logs
	docker compose --profile replica logs -f app app-2

.PHONY: compose-up
compose-up: ## Start only Postgres and Redis (for `make run` and local tools)
	docker compose up -d --wait postgres redis

.PHONY: compose-down
compose-down: down ## Alias of `down`

.PHONY: docker-build
docker-build: ## Build the container image
	docker build --build-arg VERSION=$(VERSION) -t $(BINARY):$(VERSION) .
