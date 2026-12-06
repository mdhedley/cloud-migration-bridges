.DEFAULT_GOAL := help

.PHONY: help build-compass test-go test-bridge sync-manifests build-wasm-docker test-unit test-integration test-e2e test-sdk-canary test-frameworks test-queries test-crypto-fuzz test-chaos test-storage-gauntlet test-protocol-torture test-bilingual-fuzz test-asl-events test-cohort-unit lint fmt-check cohort-up cohort-verify cohort-destroy bench bench-wasm

SHELL := /usr/bin/env bash
GO ?= go
PYTHON ?= python3
TERRAFORM ?= terraform
PNPM ?= pnpm
UV ?= uv
MVN ?= mvn
DOTNET ?= dotnet
DOCKER ?= docker
BRIDGE ?=
COMPASS_BIN ?= bin/bridge-compass
WASM_DOCKER_IMAGE ?= golang:1.24.13-bookworm
COHORT ?= all
GCP_REGION ?= us-central1
TTL_SECONDS ?= 2700
RUN_ID ?= local-$(shell date +%s)
EXPIRES_EPOCH ?= $(shell echo $$(( $$(date +%s) + $(TTL_SECONDS) )))
MOCKGCP_LISTEN_ADDR ?= 127.0.0.1:8099
BENCHTIME ?= 250ms
CRYPTO_FUZZTIME ?= 3s
PROTO_FUZZTIME ?= 2s
GO_MODULES := bridges bridges/pkg/bridgecore bridges/pkg/querycore conformance/mockgcp conformance/crypto-fuzz conformance/asl-and-events/go tools/bridge-compass docs/benchmarks $(patsubst %/go.mod,%,$(wildcard sdks/go/*/go.mod))

help: ## Show available targets and common variables
	@printf "Usage:\n  make <target> [VAR=value]\n\nTargets:\n"
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z0-9_.-]+:.*?## / {printf "  %-24s %s\n", $$1, $$2}' $(MAKEFILE_LIST)
	@printf "\nVariables:\n  BRIDGE=<slug>            Bridge slug for test-bridge (e.g. aws-dynamodb)\n  COHORT=<all|C-01,...>    Cohort filter for cohort-* (default: $(COHORT))\n  COMPASS_BIN=<path>       Output path for build-compass (default: $(COMPASS_BIN))\n  WASM_DOCKER_IMAGE=<img>  Docker image for build-wasm-docker (default: $(WASM_DOCKER_IMAGE))\n"

build-compass: ## Build the bridge-compass CLI binary (Go 1.24 / GOTOOLCHAIN=local)
	@mkdir -p "$(dir $(COMPASS_BIN))"
	cd tools/bridge-compass && CGO_ENABLED=0 GOWORK=off GOTOOLCHAIN=local $(GO) build -trimpath -ldflags="-s -w" -o "$(abspath $(COMPASS_BIN))" ./cmd/bridge-compass
	@echo "Built $(COMPASS_BIN)"

test-go: ## Run go vet and go test -race across all Go modules
	@set -euo pipefail; \
	for mod in $(GO_MODULES); do \
		if [ -f "$$mod/go.mod" ]; then \
			echo "==> Go vet & test -race: $$mod"; \
			(cd "$$mod" && GOWORK=off GOTOOLCHAIN=local $(GO) vet ./... && GOWORK=off GOTOOLCHAIN=local $(GO) test -race -count=1 ./...); \
		fi; \
	done

test-bridge: ## Run Go vet & race tests for a single bridge (BRIDGE=<slug>)
	@set -euo pipefail; \
	slug="$(BRIDGE)"; \
	if [ -z "$$slug" ]; then \
		echo "ERROR: BRIDGE=<slug> is required (e.g. make test-bridge BRIDGE=aws-dynamodb)" >&2; \
		echo "Valid slugs: aws-dynamodb azure-cosmos-nosql aws-sqs-sns azure-servicebus-queues aws-eventbridge azure-eventgrid aws-kinesis azure-eventhubs azure-blob-storage aws-s3-advanced secrets-config-kms serverless-runtime-shims genai-bedrock-aoai workflows-stepfunctions identity-cognito-entra bridge-asl-transpiler" >&2; \
		exit 1; \
	fi; \
	qpkg=""; \
	case "$$slug" in \
		aws-dynamodb)             pkg="ddb"; qpkg="ddbcore" ;; \
		azure-cosmos-nosql)       pkg="cosmos"; qpkg="cosmoscore" ;; \
		aws-sqs-sns)              pkg="sqssns"; qpkg="snscore" ;; \
		azure-servicebus-queues)  pkg="servicebus"; qpkg="sbcore" ;; \
		aws-eventbridge)          pkg="eventbridge" ;; \
		azure-eventgrid)          pkg="eventgrid" ;; \
		aws-kinesis)              pkg="kinesis" ;; \
		azure-eventhubs)          pkg="eventhubs" ;; \
		azure-blob-storage)       pkg="azblob" ;; \
		aws-s3-advanced)          pkg="s3adv" ;; \
		secrets-config-kms)       pkg="secretskms" ;; \
		serverless-runtime-shims) pkg="serverlessshims" ;; \
		genai-bedrock-aoai)       pkg="genai" ;; \
		workflows-stepfunctions)  pkg="workflows" ;; \
		identity-cognito-entra)   pkg="identity" ;; \
		bridge-asl-transpiler)    pkg="workflows/asl" ;; \
		*) \
			echo "ERROR: unknown BRIDGE slug '$$slug'" >&2; \
			echo "Valid slugs: aws-dynamodb azure-cosmos-nosql aws-sqs-sns azure-servicebus-queues aws-eventbridge azure-eventgrid aws-kinesis azure-eventhubs azure-blob-storage aws-s3-advanced secrets-config-kms serverless-runtime-shims genai-bedrock-aoai workflows-stepfunctions identity-cognito-entra bridge-asl-transpiler" >&2; \
			exit 1 ;; \
	esac; \
	echo "==> Go vet & test -race for bridge: $$slug (./cmd/$$slug/... ./internal/$$pkg/...)"; \
	(cd bridges && GOWORK=off GOTOOLCHAIN=local $(GO) vet "./cmd/$$slug/..." "./internal/$$pkg/..." && GOWORK=off GOTOOLCHAIN=local $(GO) test -race -count=1 "./cmd/$$slug/..." "./internal/$$pkg/..."); \
	if [ -n "$$qpkg" ]; then \
		echo "==> Go vet & test -race for querycore: ./$$qpkg/..."; \
		(cd bridges/pkg/querycore && GOWORK=off GOTOOLCHAIN=local $(GO) vet "./$$qpkg/..." && GOWORK=off GOTOOLCHAIN=local $(GO) test -race -count=1 "./$$qpkg/..."); \
	fi

sync-manifests: ## Sync manifests/*.manifest.json to bridge-compass embedded/ and regenerate docs/portal/
	@set -euo pipefail; \
	rm -f tools/bridge-compass/internal/manifests/embedded/*.manifest.json; \
	cp manifests/*.manifest.json tools/bridge-compass/internal/manifests/embedded/; \
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/generate_portal.py; \
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/generate_portal.py --check; \
	(cd tools/bridge-compass && GOWORK=off GOTOOLCHAIN=local $(GO) test -count=1 ./internal/manifests/...)

build-wasm-docker: ## Deterministically build sdks/wasm/bridge-kernel.wasm in Docker (go1.24.13 + binaryen 108) and sync portal
	@set -euo pipefail; \
	$(DOCKER) run --rm \
		-e GOTOOLCHAIN=local \
		-e HOST_UID="$$(id -u)" \
		-e HOST_GID="$$(id -g)" \
		-v "$(CURDIR):/workspace" \
		-w /workspace \
		$(WASM_DOCKER_IMAGE) \
		bash -euo pipefail -c ' \
			export DEBIAN_FRONTEND=noninteractive; \
			apt-get update -qq && apt-get install -y -qq --no-install-recommends binaryen >/dev/null; \
			wasm-opt --version | grep -q "version 108" || { echo "ERROR: expected wasm-opt version 108, got: $$(wasm-opt --version)" >&2; exit 1; }; \
			./scripts/build_wasm_kernel.sh; \
			./scripts/build_wasm_kernel.sh --check; \
			if [ -n "$${HOST_UID:-}" ] && [ -n "$${HOST_GID:-}" ]; then \
				chown "$$HOST_UID:$$HOST_GID" sdks/wasm/bridge-kernel.wasm sdks/wasm/bridge-kernel.sha256; \
			fi \
		'; \
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/generate_portal.py; \
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/generate_portal.py --check

test-unit: test-go ## Run all Layer 1 unit tests (Go, Python, TS, Java, .NET, Terraform, E2E self-test)
	@echo "==> Python SDK tests"
	cd sdks/python && PYTHONDONTWRITEBYTECODE=1 $(UV) run --frozen pytest -v
	@echo "==> TypeScript SDK tests"
	cd sdks/typescript && $(PNPM) install --frozen-lockfile && $(PNPM) run build && $(PNPM) run typecheck && $(PNPM) test
	@echo "==> Java SDK tests"
	cd sdks/java && $(MVN) -B test
	@echo "==> .NET SDK tests"
	cd sdks/dotnet && $(DOTNET) test CloudMigrationBridges.sln --configuration Release --nologo
	@echo "==> Terraform module tests (isolated temp copy)"
	@set -euo pipefail; \
	TMP_TF="$$(mktemp -d)"; \
	trap 'rm -rf "$$TMP_TF"' EXIT; \
	cp -R terraform/modules "$$TMP_TF/modules"; \
	for mod in "$$TMP_TF"/modules/*; do \
		if [ -d "$$mod" ] && [ -f "$$mod/versions.tf" ]; then \
			echo "==> Terraform test: terraform/modules/$$(basename "$$mod")"; \
			(cd "$$mod" && GOOGLE_APPLICATION_CREDENTIALS="" GOOGLE_OAUTH_ACCESS_TOKEN="" TF_IN_AUTOMATION=1 $(TERRAFORM) init -backend=false -input=false -no-color >/dev/null && $(TERRAFORM) validate -no-color && $(TERRAFORM) test -no-color); \
		fi; \
	done
	@echo "==> Conformance E2E self-test"
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/e2e/run_e2e.py --self-test

test-integration: ## Run Layer 2 integration tests against mockgcp
	@set -euo pipefail; \
	if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then \
		docker compose -f conformance/emulators/docker-compose.emulators.yml config --quiet; \
	fi; \
	TMP_BIN="$$(mktemp -d)"; \
	trap 'rm -rf "$$TMP_BIN"; if [ -n "$${MOCK_PID:-}" ]; then kill "$$MOCK_PID" 2>/dev/null || true; fi' EXIT; \
	(cd conformance/mockgcp && GOWORK=off GOTOOLCHAIN=local $(GO) build -o "$$TMP_BIN/mockgcp" ./cmd/mockgcp); \
	"$$TMP_BIN/mockgcp" --listen "$(MOCKGCP_LISTEN_ADDR)" & \
	MOCK_PID=$$!; \
	READY=0; \
	for i in $$(seq 1 40); do \
		if ! kill -0 "$$MOCK_PID" 2>/dev/null; then \
			echo "mockgcp exited prematurely" >&2; \
			exit 1; \
		fi; \
		if curl -fsS "http://$(MOCKGCP_LISTEN_ADDR)/healthz/ready" >/dev/null 2>&1; then READY=1; break; fi; \
		sleep 0.25; \
	done; \
	if [ "$$READY" -ne 1 ]; then \
		echo "mockgcp failed readiness check within 10s" >&2; \
		exit 1; \
	fi; \
	PYTHONDONTWRITEBYTECODE=1 MOCKGCP_ENDPOINT="http://$(MOCKGCP_LISTEN_ADDR)" $(PYTHON) conformance/e2e/run_e2e.py --tier 1 --feature F10; \
	PYTHONDONTWRITEBYTECODE=1 MOCKGCP_ENDPOINT="http://$(MOCKGCP_LISTEN_ADDR)" $(PYTHON) conformance/e2e/run_e2e.py --tier 2 --feature F10

test-e2e: ## Run full E2E conformance suite
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/scripts/run_full_e2e.py

lint: ## Run go vet, terraform fmt check, drift CLI check, and portal parity check
	@set -euo pipefail; \
	for mod in $(GO_MODULES) conformance/chaos conformance/bilingual-fuzz; do \
		if [ -f "$$mod/go.mod" ]; then \
			(cd "$$mod" && GOWORK=off GOTOOLCHAIN=local $(GO) vet ./...); \
		fi; \
	done
	$(TERRAFORM) fmt -check -recursive -diff terraform/ conformance/cohort/terraform/
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/scripts/check_upstream_api_drift.py --help >/dev/null
	if [ -f scripts/generate_portal.py ]; then PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/generate_portal.py --check; fi;

test-sdk-canary: ## Run polyglot latest-SDK wire-tap canary
	@set -euo pipefail; \
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/canary/polyglot/run_canary.py --report-out /tmp/sdk-canary-report.md --wire-dump-out /tmp/sdk-wire-dump.json

test-frameworks: ## Run polyglot ORM and framework conformance suite
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/frameworks/run_frameworks.py --report-out /tmp/frameworks-report.md

test-queries: ## Run clean-room query and filter conformance suite
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/queries/run_queries.py

test-crypto-fuzz: ## Run cryptographic vector verification and differential fuzzers
	@set -euo pipefail; \
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/scripts/import_crypto_vectors.py --verify; \
	(cd bridges/pkg/bridgecore && GOWORK=off GOTOOLCHAIN=local $(GO) test -race -count=1 ./auth/...); \
	(cd conformance/crypto-fuzz && GOWORK=off GOTOOLCHAIN=local $(GO) test -race -count=1 ./...); \
	(cd conformance/crypto-fuzz && GOWORK=off GOTOOLCHAIN=local $(GO) test -fuzz='^FuzzSigV4Differential$$' -fuzztime=$(CRYPTO_FUZZTIME) .); \
	(cd conformance/crypto-fuzz && GOWORK=off GOTOOLCHAIN=local $(GO) test -fuzz='^FuzzAWSChunkedSigV4Differential$$' -fuzztime=$(CRYPTO_FUZZTIME) .); \
	(cd conformance/crypto-fuzz && GOWORK=off GOTOOLCHAIN=local $(GO) test -fuzz='^FuzzAzureSASAndSharedKeyDifferential$$' -fuzztime=$(CRYPTO_FUZZTIME) .)

test-protocol-torture: ## Run protocol framing, CBOR, chunked, and AMQP torture tests
	@set -euo pipefail; \
	(cd bridges/pkg/bridgecore && GOWORK=off GOTOOLCHAIN=local $(GO) test -race -count=1 ./protocol .); \
	(cd bridges/pkg/bridgecore && GOWORK=off GOTOOLCHAIN=local $(GO) test -fuzz='^FuzzCBORDualMode$$' -fuzztime=$(PROTO_FUZZTIME) ./protocol); \
	(cd bridges/pkg/bridgecore && GOWORK=off GOTOOLCHAIN=local $(GO) test -fuzz='^FuzzEventStreamFraming$$' -fuzztime=$(PROTO_FUZZTIME) ./protocol); \
	(cd bridges/pkg/bridgecore && GOWORK=off GOTOOLCHAIN=local $(GO) test -fuzz='^FuzzAWSChunkedSplitReads$$' -fuzztime=$(PROTO_FUZZTIME) ./protocol); \
	(cd bridges && GOWORK=off GOTOOLCHAIN=local $(GO) test -race -count=1 ./internal/servicebus/amqp ./internal/eventhubs/amqp)

test-asl-events: ## Run serverless event-envelope and ASL conformance suite
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/asl-and-events/run_asl_events.py

test-chaos: ## Run chaos resilience tests
	cd conformance/chaos && GOWORK=off GOTOOLCHAIN=local $(GO) test -v -race -count=1 ./...

test-storage-gauntlet: ## Run object storage protocol gauntlet
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/storage-gauntlet/run_storage_gauntlet.py

test-bilingual-fuzz: ## Run bilingual fuzz tests
	cd conformance/bilingual-fuzz && GOWORK=off GOTOOLCHAIN=local $(GO) test -v -count=1 ./...

fmt-check: ## Check gofmt and terraform fmt formatting
	@set -euo pipefail; \
	unformatted="$$(gofmt -l bridges conformance/mockgcp conformance/crypto-fuzz conformance/chaos conformance/bilingual-fuzz conformance/asl-and-events/go tools sdks/go docs/benchmarks 2>/dev/null || true)"; \
	if [ -n "$$unformatted" ]; then \
		echo "Unformatted Go files:"; echo "$$unformatted"; exit 1; \
	fi
	$(TERRAFORM) fmt -check -recursive -diff terraform/ conformance/cohort/terraform/

cohort-up: ## Provision live GCP cohort resources
	@set -euo pipefail; \
	if [ -z "$${GCP_PROJECT_ID:-}" ]; then echo "GCP_PROJECT_ID is required for cohort-up" >&2; exit 1; fi; \
	GCP_PROJECT_ID="$${GCP_PROJECT_ID}" \
	GCP_REGION="$${GCP_REGION:-$(GCP_REGION)}" \
	COHORT_IDS="$${COHORT_IDS:-$(COHORT)}" \
	TTL_SECONDS="$${TTL_SECONDS:-$(TTL_SECONDS)}" \
	EXPIRES_EPOCH="$${EXPIRES_EPOCH:-$(EXPIRES_EPOCH)}" \
	RUN_ID="$${RUN_ID:-$(RUN_ID)}" \
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) -m conformance.cohort.runner.up

cohort-verify: ## Verify live GCP cohort applications
	@set -euo pipefail; \
	if [ -z "$${GCP_PROJECT_ID:-}" ]; then echo "GCP_PROJECT_ID is required for cohort-verify" >&2; exit 1; fi; \
	GCP_PROJECT_ID="$${GCP_PROJECT_ID}" \
	GCP_REGION="$${GCP_REGION:-$(GCP_REGION)}" \
	COHORT_IDS="$${COHORT_IDS:-$(COHORT)}" \
	TTL_SECONDS="$${TTL_SECONDS:-$(TTL_SECONDS)}" \
	EXPIRES_EPOCH="$${EXPIRES_EPOCH:-$(EXPIRES_EPOCH)}" \
	RUN_ID="$${RUN_ID:-$(RUN_ID)}" \
	PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 $(PYTHON) -m conformance.cohort.runner.verify

cohort-destroy: ## Destroy live GCP cohort resources
	@set -euo pipefail; \
	if [ -z "$${GCP_PROJECT_ID:-}" ]; then echo "GCP_PROJECT_ID is required for cohort-destroy" >&2; exit 1; fi; \
	GCP_PROJECT_ID="$${GCP_PROJECT_ID}" \
	GCP_REGION="$${GCP_REGION:-$(GCP_REGION)}" \
	COHORT_IDS="$${COHORT_IDS:-$(COHORT)}" \
	TTL_SECONDS="$${TTL_SECONDS:-$(TTL_SECONDS)}" \
	EXPIRES_EPOCH="$${EXPIRES_EPOCH:-$(EXPIRES_EPOCH)}" \
	RUN_ID="$${RUN_ID:-$(RUN_ID)}" \
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) -m conformance.cohort.runner.destroy

test-cohort-unit: ## Run cohort runner Python unit tests
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) -m unittest discover -s conformance/cohort/runner/tests -p 'test_*.py' -v

bench: ## Run Go benchmarks and check latency/allocation budgets
	@set -euo pipefail; \
	for mod in bridges bridges/pkg/bridgecore conformance/mockgcp tools/bridge-compass; do \
		if [ -f "$$mod/go.mod" ]; then \
			(cd "$$mod" && GOWORK=off GOTOOLCHAIN=local $(GO) test -bench=. -benchmem -benchtime=$(BENCHTIME) -run='^$$' ./...); \
		fi; \
	done; \
	if [ -f docs/benchmarks/check_budget.py ]; then \
		PYTHONDONTWRITEBYTECODE=1 $(PYTHON) docs/benchmarks/check_budget.py; \
	fi

bench-wasm: ## Run Wasm query kernel benchmarks
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) docs/benchmarks/wasm/run_bench_wasm.py
