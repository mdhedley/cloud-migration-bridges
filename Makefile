.PHONY: test-unit test-integration test-e2e test-sdk-canary test-frameworks test-queries test-crypto-fuzz test-chaos test-storage-gauntlet test-protocol-torture test-bilingual-fuzz test-asl-events test-cohort-unit lint fmt-check cohort-up cohort-verify cohort-destroy bench

SHELL := /usr/bin/env bash
GO ?= go
PYTHON ?= python3
TERRAFORM ?= terraform
COHORT ?= all
GCP_REGION ?= us-central1
TTL_SECONDS ?= 2700
RUN_ID ?= local-$(shell date +%s)
EXPIRES_EPOCH ?= $(shell echo $$(( $$(date +%s) + $(TTL_SECONDS) )))
MOCKGCP_LISTEN_ADDR ?= 127.0.0.1:8099
BENCHTIME ?= 250ms
CRYPTO_FUZZTIME ?= 3s
PROTO_FUZZTIME ?= 2s
GO_MODULES := bridges bridges/pkg/bridgecore conformance/mockgcp conformance/crypto-fuzz conformance/asl-and-events/go tools/bridge-compass tools/sdkgen docs/benchmarks $(patsubst %/go.mod,%,$(wildcard sdks/go/*/go.mod))

test-unit:
	@set -euo pipefail; \
	for mod in $(GO_MODULES); do \
		if [ -f "$$mod/go.mod" ]; then \
			echo "==> Go vet & test -race: $$mod"; \
			(cd "$$mod" && GOWORK=off GOTOOLCHAIN=local $(GO) vet ./... && GOWORK=off GOTOOLCHAIN=local $(GO) test -race -count=1 ./...); \
		fi; \
	done
	@echo "==> Python SDK tests"
	cd sdks/python && PYTHONDONTWRITEBYTECODE=1 uv run --frozen pytest -v
	@echo "==> TypeScript SDK tests"
	cd sdks/typescript && pnpm run build && pnpm run typecheck && pnpm test
	@echo "==> Java SDK tests"
	cd sdks/java && mvn -B test
	@echo "==> .NET SDK tests"
	cd sdks/dotnet && dotnet test GcpMigrationBridges.sln --configuration Release --nologo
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

test-integration:
	@set -euo pipefail; \
	if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then \
		docker compose -f conformance/emulators/docker-compose.emulators.yml config --quiet; \
	fi; \
	TMP_BIN="$$(mktemp -d)"; \
	trap 'rm -rf "$$TMP_BIN"; if [ -n "$${MOCK_PID:-}" ]; then kill "$$MOCK_PID" 2>/dev/null || true; fi' EXIT; \
	(cd conformance/mockgcp && GOTOOLCHAIN=local $(GO) build -o "$$TMP_BIN/mockgcp" ./cmd/mockgcp); \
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

test-e2e:
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/scripts/run_full_e2e.py

lint:
	@set -euo pipefail; \
	for mod in $(GO_MODULES) conformance/chaos conformance/bilingual-fuzz; do \
		if [ -f "$$mod/go.mod" ]; then \
			(cd "$$mod" && GOWORK=off GOTOOLCHAIN=local $(GO) vet ./...); \
		fi; \
	done
	$(TERRAFORM) fmt -check -recursive -diff terraform/ conformance/cohort/terraform/
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/scripts/check_upstream_api_drift.py --help >/dev/null
	if [ -f scripts/generate_portal.py ]; then PYTHONDONTWRITEBYTECODE=1 $(PYTHON) scripts/generate_portal.py --check; fi;
	if [ -d tools/sdkgen ]; then (cd tools/sdkgen && GOWORK=off GOTOOLCHAIN=local $(GO) run ./cmd/sdkgen --manifests-dir ../../manifests --sdks-dir ../../sdks --check); fi;

test-sdk-canary:
	@set -euo pipefail; \
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/canary/polyglot/run_canary.py --report-out /tmp/sdk-canary-report.md --wire-dump-out /tmp/sdk-wire-dump.json

test-frameworks:
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/frameworks/run_frameworks.py --report-out /tmp/frameworks-report.md

test-queries:
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/queries/run_queries.py

test-crypto-fuzz:
	@set -euo pipefail; \
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/scripts/import_crypto_vectors.py --verify; \
	(cd bridges/pkg/bridgecore && GOWORK=off GOTOOLCHAIN=local $(GO) test -race -count=1 ./auth/...); \
	(cd conformance/crypto-fuzz && GOWORK=off GOTOOLCHAIN=local $(GO) test -race -count=1 ./...); \
	(cd conformance/crypto-fuzz && GOWORK=off GOTOOLCHAIN=local $(GO) test -fuzz='^FuzzSigV4Differential$$' -fuzztime=$(CRYPTO_FUZZTIME) .); \
	(cd conformance/crypto-fuzz && GOWORK=off GOTOOLCHAIN=local $(GO) test -fuzz='^FuzzAWSChunkedSigV4Differential$$' -fuzztime=$(CRYPTO_FUZZTIME) .); \
	(cd conformance/crypto-fuzz && GOWORK=off GOTOOLCHAIN=local $(GO) test -fuzz='^FuzzAzureSASAndSharedKeyDifferential$$' -fuzztime=$(CRYPTO_FUZZTIME) .)

test-protocol-torture:
	@set -euo pipefail; \
	(cd bridges/pkg/bridgecore && GOWORK=off GOTOOLCHAIN=local $(GO) test -race -count=1 ./protocol .); \
	(cd bridges/pkg/bridgecore && GOWORK=off GOTOOLCHAIN=local $(GO) test -fuzz='^FuzzCBORDualMode$$' -fuzztime=$(PROTO_FUZZTIME) ./protocol); \
	(cd bridges/pkg/bridgecore && GOWORK=off GOTOOLCHAIN=local $(GO) test -fuzz='^FuzzEventStreamFraming$$' -fuzztime=$(PROTO_FUZZTIME) ./protocol); \
	(cd bridges/pkg/bridgecore && GOWORK=off GOTOOLCHAIN=local $(GO) test -fuzz='^FuzzAWSChunkedSplitReads$$' -fuzztime=$(PROTO_FUZZTIME) ./protocol); \
	(cd bridges && GOWORK=off GOTOOLCHAIN=local $(GO) test -race -count=1 ./internal/servicebus/amqp ./internal/eventhubs/amqp)

test-asl-events:
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/asl-and-events/run_asl_events.py

test-chaos:
	cd conformance/chaos && GOWORK=off GOTOOLCHAIN=local $(GO) test -v -race -count=1 ./...

test-storage-gauntlet:
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) conformance/storage-gauntlet/run_storage_gauntlet.py

test-bilingual-fuzz:
	cd conformance/bilingual-fuzz && GOWORK=off GOTOOLCHAIN=local $(GO) test -v -count=1 ./...

fmt-check:
	@set -euo pipefail; \
	unformatted="$$(gofmt -l bridges conformance/mockgcp conformance/crypto-fuzz conformance/chaos conformance/bilingual-fuzz conformance/asl-and-events/go tools sdks/go docs/benchmarks 2>/dev/null || true)"; \
	if [ -n "$$unformatted" ]; then \
		echo "Unformatted Go files:"; echo "$$unformatted"; exit 1; \
	fi
	$(TERRAFORM) fmt -check -recursive -diff terraform/ conformance/cohort/terraform/

cohort-up:
	@set -euo pipefail; \
	if [ -z "$${GCP_PROJECT_ID:-}" ]; then echo "GCP_PROJECT_ID is required for cohort-up" >&2; exit 1; fi; \
	GCP_PROJECT_ID="$${GCP_PROJECT_ID}" \
	GCP_REGION="$${GCP_REGION:-$(GCP_REGION)}" \
	COHORT_IDS="$${COHORT_IDS:-$(COHORT)}" \
	TTL_SECONDS="$${TTL_SECONDS:-$(TTL_SECONDS)}" \
	EXPIRES_EPOCH="$${EXPIRES_EPOCH:-$(EXPIRES_EPOCH)}" \
	RUN_ID="$${RUN_ID:-$(RUN_ID)}" \
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) -m conformance.cohort.runner.up

cohort-verify:
	@set -euo pipefail; \
	if [ -z "$${GCP_PROJECT_ID:-}" ]; then echo "GCP_PROJECT_ID is required for cohort-verify" >&2; exit 1; fi; \
	GCP_PROJECT_ID="$${GCP_PROJECT_ID}" \
	GCP_REGION="$${GCP_REGION:-$(GCP_REGION)}" \
	COHORT_IDS="$${COHORT_IDS:-$(COHORT)}" \
	TTL_SECONDS="$${TTL_SECONDS:-$(TTL_SECONDS)}" \
	EXPIRES_EPOCH="$${EXPIRES_EPOCH:-$(EXPIRES_EPOCH)}" \
	RUN_ID="$${RUN_ID:-$(RUN_ID)}" \
	PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 $(PYTHON) -m conformance.cohort.runner.verify

cohort-destroy:
	@set -euo pipefail; \
	if [ -z "$${GCP_PROJECT_ID:-}" ]; then echo "GCP_PROJECT_ID is required for cohort-destroy" >&2; exit 1; fi; \
	GCP_PROJECT_ID="$${GCP_PROJECT_ID}" \
	GCP_REGION="$${GCP_REGION:-$(GCP_REGION)}" \
	COHORT_IDS="$${COHORT_IDS:-$(COHORT)}" \
	TTL_SECONDS="$${TTL_SECONDS:-$(TTL_SECONDS)}" \
	EXPIRES_EPOCH="$${EXPIRES_EPOCH:-$(EXPIRES_EPOCH)}" \
	RUN_ID="$${RUN_ID:-$(RUN_ID)}" \
	PYTHONDONTWRITEBYTECODE=1 $(PYTHON) -m conformance.cohort.runner.destroy

test-cohort-unit:
	@PYTHONDONTWRITEBYTECODE=1 $(PYTHON) -m unittest discover -s conformance/cohort/runner/tests -p 'test_*.py' -v

bench:
	@set -euo pipefail; \
	for mod in bridges bridges/pkg/bridgecore conformance/mockgcp tools/bridge-compass; do \
		if [ -f "$$mod/go.mod" ]; then \
			(cd "$$mod" && GOWORK=off GOTOOLCHAIN=local $(GO) test -bench=. -benchmem -benchtime=$(BENCHTIME) -run='^$$' ./...); \
		fi; \
	done; \
	if [ -f docs/benchmarks/check_budget.py ]; then \
		PYTHONDONTWRITEBYTECODE=1 $(PYTHON) docs/benchmarks/check_budget.py; \
	fi
