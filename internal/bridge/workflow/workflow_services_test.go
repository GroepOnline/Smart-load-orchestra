package workflow

import (
	"strings"
	"testing"
)

const (
	testPinnedPostgresRef = "ghcr.io/groeponline/postgres@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	testPinnedValkeyRef   = "ghcr.io/groeponline/valkey@sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
)

func TestPortableWorkflowBindingParsesValidServices(t *testing.T) {
	t.Parallel()
	yamlDoc := `name: CI
on: [push]
jobs:
  integration:
    runs-on: ubuntu-latest
    services:
      postgres:
        image: ` + testPinnedPostgresRef + `
        env:
          POSTGRES_DB: app_test
          POSTGRES_USER: ci
        ports:
          - 5432
          - "5433/tcp"
        readiness:
          tcp_port: 5432
          timeout_sec: 45
          interval_ms: 250
        resources:
          cpu_millis: 1000
          memory_bytes: 536870912
      valkey:
        image: ` + testPinnedValkeyRef + `
        ports:
          - 6379
    steps:
      - uses: actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683
        with:
          persist-credentials: false
      - run: go test ./...
`
	content := []byte(yamlDoc)
	blobSHA := gitBlobSHA1(content)
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, blobSHA, "integration", "go test ./...", nil, nil)
	if err != nil {
		t.Fatalf("derive binding with valid services: %v", err)
	}
	if len(binding.Services) != 2 {
		t.Fatalf("Services len = %d, want 2", len(binding.Services))
	}
	pg := binding.Services[0]
	if pg.Name != "postgres" || pg.Image != testPinnedPostgresRef || pg.Env["POSTGRES_DB"] != "app_test" {
		t.Fatalf("unexpected postgres service: %+v", pg)
	}
	if len(pg.Ports) != 2 || pg.Ports[0] != 5432 || pg.Ports[1] != 5433 {
		t.Fatalf("unexpected postgres ports: %+v", pg.Ports)
	}
	if pg.Readiness == nil || pg.Readiness.TCPPort != 5432 || pg.Readiness.TimeoutSec != 45 || pg.Readiness.IntervalMs != 250 {
		t.Fatalf("unexpected postgres readiness: %+v", pg.Readiness)
	}
	if pg.Resources == nil || pg.Resources.CPUMillis != 1000 || pg.Resources.MemoryBytes != 536870912 {
		t.Fatalf("unexpected postgres resources: %+v", pg.Resources)
	}
	if binding.Services[1].Name != "valkey" || binding.Services[1].Image != testPinnedValkeyRef {
		t.Fatalf("unexpected valkey service: %+v", binding.Services[1])
	}
}

func TestPortableWorkflowBindingRejectsUnsafeServices(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		services string
		wantSub  string
	}{
		{
			name: "unpinned tag image",
			services: `      postgres:
        image: postgres:18`,
			wantSub: "immutable @sha256",
		},
		{
			name: "dynamic expression in image",
			services: `      postgres:
        image: "ghcr.io/groeponline/postgres@${{ inputs.digest }}"`,
			wantSub: "literal digest-pinned string",
		},
		{
			name: "dynamic expression in env",
			services: `      postgres:
        image: ` + testPinnedPostgresRef + `
        env:
          POSTGRES_PASSWORD: "${{ secrets.PG_PASS }}"`,
			wantSub: "not an exact literal string",
		},
		{
			name: "forbidden env name",
			services: `      postgres:
        image: ` + testPinnedPostgresRef + `
        env:
          GITHUB_TOKEN: "nope"`,
			wantSub: "unsupported variable name",
		},
		{
			name: "unsupported service key",
			services: `      postgres:
        image: ` + testPinnedPostgresRef + `
        volumes:
          - /var/run/docker.sock:/var/run/docker.sock`,
			wantSub: `key "volumes" is unsupported`,
		},
		{
			name: "host port publishing rejected",
			services: `      postgres:
        image: ` + testPinnedPostgresRef + `
        ports:
          - "5432:5432"`,
			wantSub: "host port publishing",
		},
		{
			name: "invalid DNS alias",
			services: `      Bad_Name:
        image: ` + testPinnedPostgresRef,
			wantSub: "invalid DNS alias",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			yamlDoc := "name: CI\non: [push]\njobs:\n  integration:\n    runs-on: ubuntu-latest\n    services:\n" + tc.services + "\n    steps:\n      - uses: actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683\n      - run: go test ./...\n"
			content := []byte(yamlDoc)
			_, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, gitBlobSHA1(content), "integration", "go test ./...", nil, nil)
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("err=%v, want substring %q", err, tc.wantSub)
			}
		})
	}
}
