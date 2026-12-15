###
# Params.
###

PROJECT_FULL_NAME := dal

HAS_GODOC := $(shell command -v godoc;)
HAS_DOCKER_COMPOSE := $(shell command -v docker-compose;)
GOLANGCI_LINT := github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0
CONFIGURER := github.com/thalesfsp/configurer@v1.7.1
CI_TARGETS := lint test coverage
SUBMODULES := sqlcommon elasticapm bolt dynamodb elasticsearch mongodb mysql postgres redis s3 sftp sqlite

# Keep Go subprocesses on the same installation when mise sets GOROOT.
ifneq ($(strip $(GOROOT)),)
export PATH := $(GOROOT)/bin:$(PATH)
endif

default: ci

###
# Validate variables.
###

ENV_FILE ?= testing.env

ifneq ($(filter development.env integration.env testing.env,$(ENV_FILE)),)
else
$(error ENV_FILE must be either "development.env" or "integration.env" or "testing.env")
endif

###
# Entries.
###

ci: $(CI_TARGETS)
ci-integration: lint test-integration coverage
ci-integration-local: lint test-integration-local coverage

coverage:
	@go tool cover -func=coverage.out && echo "Coverage OK"

deps:
	@go install golang.org/x/tools/cmd/godoc@latest

infra-start:
ifndef HAS_DOCKER_COMPOSE
	@echo "Could not find docker-compose, please install it"
endif
	@echo "Starting required infrastructure"
	@docker-compose -f resources/docker-compose.yml up -d mongodb
	@docker-compose -f resources/docker-compose.yml up -d redis
	@docker-compose -f resources/docker-compose.yml up -d elasticsearch
	@docker-compose -f resources/docker-compose.yml up -d postgres
	@docker-compose -f resources/docker-compose.yml up -d sftp

infra-stop:
ifndef HAS_DOCKER_COMPOSE
	@echo "Could not find docker-compose, please install it"
endif
	@echo "Stopping required infrastructure"
	@docker-compose -f resources/docker-compose.yml down --remove-orphans

doc:
ifndef HAS_GODOC
	@echo "Could not find godoc, installing it and any other missing tool(s)"
	@make deps
endif
	@echo "Open localhost:6060/pkg/github.com/thalesfsp/$(PROJECT_FULL_NAME)/ in your browser\n"
	@godoc -http :6060

lint:
	@go run $(GOLANGCI_LINT) run --timeout 10m -v -c .golangci.yml ./... && \
	for m in $(SUBMODULES); do \
		echo "=== lint $$m ===" && \
		(cd $$m && go run $(GOLANGCI_LINT) run --timeout 10m -v -c ../.golangci.yml ./...) || exit 1; \
	done && echo "Lint OK"

graphify:
	@graphify extract . --code-only && graphify cluster-only . --no-label && echo "Graphify OK"

test:
	@ENVIRONMENT="testing" go run $(CONFIGURER) l d -f testing.env -- go test -timeout 30s -short -v -race -cover \
	-coverprofile=coverage.out ./... && \
	for m in $(SUBMODULES); do \
		echo "=== test $$m ===" && \
		(cd $$m && ENVIRONMENT="testing" go run $(CONFIGURER) l d -f ../testing.env -- go test -timeout 90s -short -v -race -cover ./...) || exit 1; \
	done && echo "Test OK"

test-integration:
	@ENVIRONMENT="integration" go run $(CONFIGURER) l d -f integration.env -- go test -timeout 120s -v -race \
	-cover -coverprofile=coverage.out ./... && \
	for m in $(SUBMODULES); do \
		echo "=== integration test $$m ===" && \
		(cd $$m && ENVIRONMENT="integration" go run $(CONFIGURER) l d -f ../integration.env -- go test -timeout 180s -v -race -cover ./...) || exit 1; \
	done && echo "Integration test OK"

test-integration-local:
	@ENVIRONMENT="integration" go run $(CONFIGURER) l d -f integration-local.env -- go test -timeout 120s -v -race \
	-cover -coverprofile=coverage.out ./... && echo "Integration test OK"

.PHONY: ci \
	ci-integration \
	ci-integration-local \
	coverage \
	deps \
	graphify \
	infra-start \
	infra-stop \
	doc \
	lint \
	test \
	test-integration \
	test-integration-local
