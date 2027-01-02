SHELL := /bin/bash
.DELETE_ON_ERROR:

VERIFY_PROFILE ?= m4
ifeq ($(GITHUB_ACTIONS),true)
VERIFY_RACE ?= 0
else
VERIFY_RACE ?= 1
endif
ifeq ($(VERIFY_RACE),1)
GO_RACE_FLAG ?= -race
COVERAGE_CGO_ENABLED ?= 1
else
GO_RACE_FLAG ?=
COVERAGE_CGO_ENABLED ?= 0
endif
COVERAGE_JOBS ?= 4
SCOPED_COVERAGE_TEST_PKGS := ./cmd/chef-bridge ./internal/auth ./internal/bridge/... ./internal/control ./internal/domain ./internal/httpapi/control ./internal/nodeapi ./internal/redisstore ./internal/redistest ./internal/serverapp ./internal/telemetryapi ./internal/workerlease ./internal/wsticket ./pkg/sdk
SCOPED_COVERAGE_EXTRA_COVER_PKGS := ./pkg/sdk/control ./pkg/sdk/node ./pkg/sdk/telemetry
SCOPED_COVERAGE_COMMA := ,
SCOPED_COVERAGE_EMPTY :=
SCOPED_COVERAGE_SPACE := $(SCOPED_COVERAGE_EMPTY) $(SCOPED_COVERAGE_EMPTY)
SCOPED_COVERAGE_COVERPKG := $(subst $(SCOPED_COVERAGE_SPACE),$(SCOPED_COVERAGE_COMMA),$(strip $(SCOPED_COVERAGE_TEST_PKGS) $(SCOPED_COVERAGE_EXTRA_COVER_PKGS)))
GOLANGCI_VERSION := 2.15.0
GOLANGCI_BIN ?= .bin/golangci-lint-$(GOLANGCI_VERSION)
GOLANGCI_ARCHIVE_CACHE ?= $(CURDIR)/.bin/golangci-lint-archives
GOLANGCI_CACHE ?= $(CURDIR)/.bin/golangci-lint-cache
GOLANGCI_TMP ?= $(CURDIR)/.bin/golangci-tmp
GOLANGCI_ARCH = $(shell go env GOARCH)
GOLANGCI_SHA_amd64 := 9b7fe6a6bf6334b98decf8d86b11415ea7889afdabdd1959fdce23af2a9ebcea
GOLANGCI_SHA_arm64 := b4d8f17068b35ee6060cc2f69a16fb48740d706fbba81661c318649c114a6998

.PHONY: build build-mobile-ui verify verify-openapi verify-codegen-clean verify-ts-sdk verify-mobile-ui verify-mobile-ui-clean ensure-golangci-lint verify-lint verify-lint-go verify-unit-pbt-cov verify-cluster verify-security verify-deps verify-hygiene verify-gate verify-manifest verify-manifest-generate hooks-install review-receipt coverage-profile coverage-report test-race test-perf autoresearch-ilb

build:
	CGO_ENABLED=0 go build ./cmd/...

build-mobile-ui:
	cd packages/orchestra-sdk && npm ci --ignore-scripts --no-audit --no-fund && npm run build
	cd web/mobile && npm ci --ignore-scripts --no-audit --no-fund && npm run build

verify-mobile-ui: build-mobile-ui
	cd web/mobile && npm run lint
	cd web/mobile && npm run check
	cd web/mobile && npm test
	$(MAKE) verify-mobile-ui-clean

verify-mobile-ui-clean:
	git diff --exit-code -- internal/mobileui/dist/
	git diff --cached --exit-code HEAD -- internal/mobileui/dist/
	@untracked="$$(git ls-files --others -- internal/mobileui/dist/)" && \
	  { test -z "$$untracked" || { printf 'Untracked mobile UI dist output:\n%s\n' "$$untracked" >&2; exit 1; }; }

verify: verify-openapi verify-lint verify-unit-pbt-cov verify-cluster verify-security

verify-openapi:
	set -e; for spec in api/openapi/*-v1.yaml; do go tool vacuum lint -d -e -r api/vacuum-ruleset.yaml "$$spec"; done
	go generate ./internal/httpapi/... ./internal/mcpadapter/...
	$(MAKE) verify-codegen-clean
	go run ./tools/cmd/slo-tool check-surface-parity
	go run ./tools/cmd/gen-orchestra-ts-sdk --check

verify-codegen-clean:
	git diff --exit-code -- internal/httpapi/ pkg/sdk/ internal/mcpadapter/
	git diff --cached --exit-code HEAD -- internal/httpapi/ pkg/sdk/ internal/mcpadapter/
	@untracked="$$(git ls-files --others -- internal/httpapi/ pkg/sdk/ internal/mcpadapter/)" && \
	  { test -z "$$untracked" || { printf 'Untracked HTTP API, SDK, or MCP codegen output:\n%s\n' "$$untracked" >&2; exit 1; }; }

verify-ts-sdk:
	cd packages/orchestra-sdk && npm ci --ignore-scripts --no-audit --no-fund && npm test

ensure-golangci-lint:
	@test -n "$(GOLANGCI_SHA_$(GOLANGCI_ARCH))" || { echo 'golangci-lint requires Linux amd64 or arm64' >&2; exit 1; }
	@mkdir -p "$(dir $(GOLANGCI_BIN))" "$(GOLANGCI_ARCHIVE_CACHE)"
	@set -eu -o pipefail; \
	  tmp="$$(mktemp -d)"; staged_archive=""; staged_bin=""; trap 'rm -rf "$$tmp" "$$staged_archive" "$$staged_bin"' EXIT; \
	  asset='golangci-lint-$(GOLANGCI_VERSION)-linux-$(GOLANGCI_ARCH)'; \
	  expected_sha='$(GOLANGCI_SHA_$(GOLANGCI_ARCH))'; \
	  cached_archive="$(GOLANGCI_ARCHIVE_CACHE)/$${asset}_$${expected_sha}.tar.gz"; \
	  if [ -f "$$cached_archive" ] && printf '%s  %s\n' "$$expected_sha" "$$cached_archive" | sha256sum -c - >/dev/null 2>&1; then \
	    cp "$$cached_archive" "$$tmp/lint.tar.gz"; \
	  else \
	    if curl --help all 2>/dev/null | grep -q -- '--retry-all-errors'; then \
	      curl -fsSL --retry 5 --retry-delay 2 --connect-timeout 15 --max-time 120 --retry-all-errors "https://github.com/golangci/golangci-lint/releases/download/v$(GOLANGCI_VERSION)/$$asset.tar.gz" -o "$$tmp/lint.tar.gz"; \
	    else \
	      curl -fsSL --retry 5 --retry-delay 2 --connect-timeout 15 --max-time 120 "https://github.com/golangci/golangci-lint/releases/download/v$(GOLANGCI_VERSION)/$$asset.tar.gz" -o "$$tmp/lint.tar.gz"; \
	    fi; \
	    printf '%s  %s\n' "$$expected_sha" "$$tmp/lint.tar.gz" | sha256sum -c -; \
	    staged_archive="$$(mktemp "$$cached_archive.tmp.XXXXXX")"; \
	    install -m 0644 "$$tmp/lint.tar.gz" "$$staged_archive"; \
	    mv -f "$$staged_archive" "$$cached_archive"; \
	    staged_archive=""; \
	  fi; \
	  printf '%s  %s\n' "$$expected_sha" "$$tmp/lint.tar.gz" | sha256sum -c - >/dev/null; \
	  tar -xzf "$$tmp/lint.tar.gz" -C "$$tmp" -- "$$asset/golangci-lint"; \
	  staged_bin="$$(mktemp "$(GOLANGCI_BIN).tmp.XXXXXX")"; \
	  install -m 0755 "$$tmp/$$asset/golangci-lint" "$$staged_bin"; \
	  mv -f "$$staged_bin" "$(GOLANGCI_BIN)"; \
	  staged_bin=""

verify-lint: ensure-golangci-lint
	@mkdir -p $(GOLANGCI_TMP)
	tools/check-agent-skills.sh
	tools/check-tooling-hygiene.sh
	tools/check-unused-deps.sh
	go run ./tools/check-file-budgets
	go run ./tools/check-test-complexity
	go run ./tools/check-domain-exports
	go run ./tools/check-test-only-prod-funcs
	go run ./tools/check-runtime-flake-guards
	CGO_ENABLED=1 TMPDIR=$(GOLANGCI_TMP) GOLANGCI_LINT_CACHE=$(GOLANGCI_CACHE) $(GOLANGCI_BIN) run ./...
	CGO_ENABLED=1 TMPDIR=$(GOLANGCI_TMP) GOLANGCI_LINT_CACHE=$(GOLANGCI_CACHE) $(GOLANGCI_BIN) run --build-tags integration ./tests/integration/...
	(cd third_party/auth-go && CGO_ENABLED=1 TMPDIR=$(GOLANGCI_TMP) GOLANGCI_LINT_CACHE=$(GOLANGCI_CACHE) $(abspath $(GOLANGCI_BIN)) run --config $(CURDIR)/.golangci.yml ./...)
	(cd third_party/status-go && CGO_ENABLED=1 TMPDIR=$(GOLANGCI_TMP) GOLANGCI_LINT_CACHE=$(GOLANGCI_CACHE) $(abspath $(GOLANGCI_BIN)) run --config $(CURDIR)/.golangci.yml ./...)
	go fix -diff ./...
	go fix -tags integration -diff ./tests/integration/...
	(cd third_party/auth-go && go fix -diff ./...)
	(cd third_party/status-go && go fix -diff ./...)
	go tool revive -config revive.toml -set_exit_status ./...
	go tool revive -config revive.toml -set_exit_status ./third_party/auth-go/...
	go tool revive -config revive.toml -set_exit_status ./third_party/status-go/...

verify-lint-go: ensure-golangci-lint
	@mkdir -p $(GOLANGCI_TMP)
	CGO_ENABLED=1 TMPDIR=$(GOLANGCI_TMP) GOLANGCI_LINT_CACHE=$(GOLANGCI_CACHE) $(GOLANGCI_BIN) run ./...
	CGO_ENABLED=1 TMPDIR=$(GOLANGCI_TMP) GOLANGCI_LINT_CACHE=$(GOLANGCI_CACHE) $(GOLANGCI_BIN) run --build-tags integration ./tests/integration/...
	(cd third_party/auth-go && CGO_ENABLED=1 TMPDIR=$(GOLANGCI_TMP) GOLANGCI_LINT_CACHE=$(GOLANGCI_CACHE) $(abspath $(GOLANGCI_BIN)) run --config $(CURDIR)/.golangci.yml ./...)
	(cd third_party/status-go && CGO_ENABLED=1 TMPDIR=$(GOLANGCI_TMP) GOLANGCI_LINT_CACHE=$(GOLANGCI_CACHE) $(abspath $(GOLANGCI_BIN)) run --config $(CURDIR)/.golangci.yml ./...)
	go fix -diff ./...
	go fix -tags integration -diff ./tests/integration/...
	(cd third_party/auth-go && go fix -diff ./...)
	(cd third_party/status-go && go fix -diff ./...)
	go tool revive -config revive.toml -set_exit_status ./...
	go tool revive -config revive.toml -set_exit_status ./third_party/auth-go/...
	go tool revive -config revive.toml -set_exit_status ./third_party/status-go/...

verify-unit-pbt-cov: coverage-profile
	go run ./tools/check-coverage --profile=coverage.out --core-min=85 --pkg-min=80 --skip-empty

coverage-profile:
	@set -euo pipefail; \
	  tmp="$$(mktemp -d)"; trap 'rm -rf "$$tmp"' EXIT; \
	  mapfile -t scoped_pkgs < <(go list $(SCOPED_COVERAGE_TEST_PKGS)); \
	  mapfile -t local_pkgs < <(comm -23 <(go list ./... | sort) <(printf '%s\n' "$${scoped_pkgs[@]}" $(SCOPED_COVERAGE_EXTRA_COVER_PKGS) | xargs go list | sort)); \
	  CGO_ENABLED=$(COVERAGE_CGO_ENABLED) go test $(GO_RACE_FLAG) -p $(COVERAGE_JOBS) -count=1 -covermode=atomic -coverprofile="$$tmp/local.out" "$${local_pkgs[@]}"; \
	  CGO_ENABLED=$(COVERAGE_CGO_ENABLED) go test $(GO_RACE_FLAG) -p $(COVERAGE_JOBS) -count=1 -covermode=atomic -coverpkg="$(SCOPED_COVERAGE_COVERPKG)" -coverprofile="$$tmp/scoped.out" "$${scoped_pkgs[@]}"; \
	  (cd third_party/auth-go && CGO_ENABLED=$(COVERAGE_CGO_ENABLED) go test $(GO_RACE_FLAG) -p $(COVERAGE_JOBS) -count=1 -covermode=atomic -coverprofile="$$tmp/auth-go.out" ./...); \
	  (cd third_party/status-go && CGO_ENABLED=$(COVERAGE_CGO_ENABLED) go test $(GO_RACE_FLAG) -p $(COVERAGE_JOBS) -count=1 -covermode=atomic -coverprofile="$$tmp/status-go.out" ./...); \
	  go run ./tools/check-coverage --merge=coverage.out "$$tmp/local.out" "$$tmp/scoped.out" "$$tmp/auth-go.out" "$$tmp/status-go.out"

test-race:
	CGO_ENABLED=1 go test -race -count=1 ./...
	(cd third_party/auth-go && CGO_ENABLED=1 go test -race -count=1 ./...)
	(cd third_party/status-go && CGO_ENABLED=1 go test -race -count=1 ./...)

coverage-report:
	@test -f coverage.out || $(MAKE) coverage-profile
	@mkdir -p .bin
	@set -eu; \
	  tmp="$$(mktemp .bin/coverage.xml.XXXXXX)"; trap 'rm -f "$$tmp"' EXIT; \
	  go tool gocover-cobertura < coverage.out > "$$tmp"; \
	  mv "$$tmp" coverage.xml

verify-cluster:
	tools/verify-cluster-profile.sh "$(VERIFY_PROFILE)"

verify-security:
	go tool govulncheck ./...
	go tool govulncheck -C third_party/auth-go ./...
	go tool govulncheck -C third_party/status-go ./...

verify-deps:
	tools/check-unused-deps.sh

verify-hygiene:
	tools/check-agents-md.sh
	tools/check-large-files.sh
	go run ./tools/check-file-budgets
	go run ./tools/check-test-complexity
	go run ./tools/check-domain-exports
	go run ./tools/check-test-only-prod-funcs
	go run ./tools/check-runtime-flake-guards
	tools/check-todo-debt.sh
	tools/check-tooling-hygiene.sh
	tools/check-hygiene.sh

hooks-install:
	scripts/verify-gate.sh install-hooks

verify-gate:
	scripts/verify-gate.sh run

verify-manifest:
	scripts/verify-gate.sh check-manifest

verify-manifest-generate:
	scripts/verify-gate.sh write-manifest

review-receipt:
	scripts/verify-gate.sh write-review --reviewer "$(REVIEWER)" --summary "$(REVIEW_SUMMARY)"

test-perf:
	tools/test-perf-report.sh

autoresearch-ilb:
	go run ./tools/ilb-autoresearch $(AUTORESEARCH_ARGS)
