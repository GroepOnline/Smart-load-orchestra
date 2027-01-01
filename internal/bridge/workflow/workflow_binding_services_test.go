package workflow

import (
	"slices"
	"strings"
	"testing"
)

const (
	testServicePGDigest     = "ghcr.io/groeponline/postgres@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	testServiceValkeyDigest = "ghcr.io/groeponline/valkey@sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
)

func TestPortableWorkflowBindingParsesValidServices(t *testing.T) {
	t.Parallel()
	yamlDoc := []byte(`name: ci
on: [push]
jobs:
  integration:
    runs-on: ubuntu-latest
    services:
      valkey:
        image: ` + testServiceValkeyDigest + `
        ports:
          - 6379
      postgres:
        image: ` + testServicePGDigest + `
        env:
          POSTGRES_USER: ci
          POSTGRES_DB: app_test
        ports:
          - "5432/tcp"
    steps:
      - uses: actions/checkout@11bd71901bbe5b1630ceea73d27597364c9af683
        with:
          persist-credentials: false
      - run: go test ./...
`)
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(yamlDoc, gitBlobSHA1(yamlDoc), "integration", "go test ./...", nil, nil)
	if err != nil {
		t.Fatalf("derivePortableWorkflowExecutionBindingWithSecondaryResolver: %v", err)
	}
	if len(binding.Services) != 2 {
		t.Fatalf("len(Services) = %d, want 2", len(binding.Services))
	}
	if binding.Services[0].Name != "postgres" || binding.Services[1].Name != "valkey" {
		t.Fatalf("Services order = [%s, %s], want [postgres, valkey]", binding.Services[0].Name, binding.Services[1].Name)
	}
	if binding.Services[0].Image != testServicePGDigest || !slices.Equal(binding.Services[0].Ports, []int32{5432}) {
		t.Fatalf("postgres service = %+v", binding.Services[0])
	}
	if binding.Services[0].Env["POSTGRES_DB"] != "app_test" {
		t.Fatalf("postgres env = %+v", binding.Services[0].Env)
	}
	if binding.Services[1].Image != testServiceValkeyDigest || !slices.Equal(binding.Services[1].Ports, []int32{6379}) {
		t.Fatalf("valkey service = %+v", binding.Services[1])
	}
}

func TestPortableWorkflowBindingRejectsUnsafeServices(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		snippet string
		wantErr string
	}{
		{
			name: "unpinned image tag",
			snippet: `      postgres:
        image: postgres:16`,
			wantErr: "sha256",
		},
		{
			name: "expression in image",
			snippet: `      postgres:
        image: "${{ env.PG_IMAGE }}"`,
			wantErr: "dynamic expressions",
		},
		{
			name: "expression in env value",
			snippet: `      postgres:
        image: ` + testServicePGDigest + `
        env:
          POSTGRES_PASSWORD: "${{ secrets.PG_PW }}"`,
			wantErr: "literal string",
		},
		{
			name: "forbidden env name",
			snippet: `      postgres:
        image: ` + testServicePGDigest + `
        env:
          GITHUB_TOKEN: abc`,
			wantErr: "unsupported variable name",
		},
		{
			name: "unsupported service key volumes",
			snippet: `      postgres:
        image: ` + testServicePGDigest + `
        volumes:
          - /tmp:/data`,
			wantErr: "unsupported",
		},
		{
			name: "host port binding rejected",
			snippet: `      postgres:
        image: ` + testServicePGDigest + `
        ports:
          - "5432:5432"`,
			wantErr: "without host binding",
		},
		{
			name: "invalid DNS service alias",
			snippet: `      Bad_Name:
        image: ` + testServicePGDigest,
			wantErr: "invalid DNS service alias",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			yamlDoc := []byte("name: ci\non: [push]\njobs:\n  integration:\n    runs-on: ubuntu-latest\n    services:\n" + tc.snippet + "\n    steps:\n      - run: go test ./...\n")
			_, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(yamlDoc, gitBlobSHA1(yamlDoc), "integration", "go test ./...", nil, nil)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("%s: err = %v, want substring %q", tc.name, err, tc.wantErr)
			}
		})
	}
}
