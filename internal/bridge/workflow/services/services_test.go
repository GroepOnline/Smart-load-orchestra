package services

import (
	"errors"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func parseYAMLDoc(t *testing.T, raw string) *yaml.Node {
	t.Helper()
	var doc yaml.Node
	if err := yaml.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatalf("yaml.Unmarshal: %v", err)
	}
	if len(doc.Content) == 0 {
		t.Fatal("empty yaml document")
	}
	return doc.Content[0]
}

func stubEnvParser(node *yaml.Node, _ string) (map[string]string, error) {
	if node == nil {
		return nil, nil
	}
	if node.Kind != yaml.MappingNode {
		return nil, errors.New("env must be a mapping")
	}
	out := make(map[string]string, len(node.Content)/2)
	for i := 0; i+1 < len(node.Content); i += 2 {
		out[node.Content[i].Value] = node.Content[i+1].Value
	}
	return out, nil
}

func TestParseJobServicesValidAndOmitted(t *testing.T) {
	rootNoServices := parseYAMLDoc(t, "jobs:\n  test:\n    runs-on: ubuntu-latest\n")
	got, err := ParseInlineJobServices(rootNoServices, "test", stubEnvParser)
	if err != nil || got != nil {
		t.Fatalf("ParseInlineJobServices(omitted) = (%v, %v), want (nil, nil)", got, err)
	}

	root := parseYAMLDoc(t, `
jobs:
  test:
    services:
      db:
        image: ghcr.io/org/postgres@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
        env:
          POSTGRES_DB: app
        ports:
          - 5432
          - "5433/tcp"
        readiness:
          tcp_port: 5432
          timeout_sec: 15
          interval_ms: 250
        resources:
          cpu_millis: 500
          memory_bytes: 268435456
`)
	got, err = ParseInlineJobServices(root, "test", stubEnvParser)
	if err != nil {
		t.Fatalf("ParseInlineJobServices(valid): %v", err)
	}
	if len(got) != 1 || got[0].Name != "db" || len(got[0].Ports) != 2 || got[0].Env["POSTGRES_DB"] != "app" {
		t.Fatalf("unexpected parsed services: %+v", got)
	}
	if got[0].Readiness == nil || got[0].Readiness.TCPPort != 5432 || got[0].Readiness.TimeoutSec != 15 || got[0].Readiness.IntervalMs != 250 {
		t.Fatalf("unexpected readiness: %+v", got[0].Readiness)
	}
	if got[0].Resources == nil || got[0].Resources.CPUMillis != 500 || got[0].Resources.MemoryBytes != 268435456 {
		t.Fatalf("unexpected resources: %+v", got[0].Resources)
	}
}

func TestParseJobServicesRejections(t *testing.T) {
	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	cases := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{
			name:    "non-mapping services",
			yaml:    "jobs:\n  test:\n    services: [db]\n",
			wantErr: "mapping",
		},
		{
			name:    "non-mapping service entry",
			yaml:    "jobs:\n  test:\n    services:\n      db: postgres\n",
			wantErr: "mapping",
		},
		{
			name:    "unsupported service key volumes",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        image: ghcr.io/org/pg@" + digest + "\n        volumes: [\"/a:/b\"]\n",
			wantErr: "unsupported",
		},
		{
			name:    "unsupported service key options",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        image: ghcr.io/org/pg@" + digest + "\n        options: --privileged\n",
			wantErr: "unsupported",
		},
		{
			name:    "missing image",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        ports: [5432]\n",
			wantErr: "image",
		},
		{
			name:    "unpinned image tag",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        image: postgres:16\n",
			wantErr: "sha256",
		},
		{
			name:    "expression in image",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        image: \"${{ inputs.img }}\"\n",
			wantErr: "digest-pinned",
		},
		{
			name:    "host port publishing",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        image: ghcr.io/org/pg@" + digest + "\n        ports: [\"5432:5432\"]\n",
			wantErr: "host port",
		},
		{
			name:    "udp port rejected",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        image: ghcr.io/org/pg@" + digest + "\n        ports: [\"5432/udp\"]\n",
			wantErr: "tcp",
		},
		{
			name:    "out of range port",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        image: ghcr.io/org/pg@" + digest + "\n        ports: [70000]\n",
			wantErr: "port",
		},
		{
			name:    "non-sequence ports",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        image: ghcr.io/org/pg@" + digest + "\n        ports: 5432\n",
			wantErr: "sequence",
		},
		{
			name:    "non-scalar port item",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        image: ghcr.io/org/pg@" + digest + "\n        ports: [{a: 1}]\n",
			wantErr: "scalar",
		},
		{
			name:    "duplicate port",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        image: ghcr.io/org/pg@" + digest + "\n        ports: [5432, \"5432/tcp\"]\n",
			wantErr: "duplicate",
		},
		{
			name:    "invalid service alias name",
			yaml:    "jobs:\n  test:\n    services:\n      Bad_Name:\n        image: ghcr.io/org/pg@" + digest + "\n",
			wantErr: "invalid dns alias",
		},
		{
			name:    "invalid env mapping",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        image: ghcr.io/org/pg@" + digest + "\n        env: [A=1]\n",
			wantErr: "mapping",
		},
		{
			name:    "invalid readiness non-mapping",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        image: ghcr.io/org/pg@" + digest + "\n        readiness: 5432\n",
			wantErr: "mapping",
		},
		{
			name:    "invalid readiness tcp_port",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        image: ghcr.io/org/pg@" + digest + "\n        readiness:\n          tcp_port: 99999\n",
			wantErr: "tcp_port",
		},
		{
			name:    "invalid resources non-mapping",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        image: ghcr.io/org/pg@" + digest + "\n        resources: 500\n",
			wantErr: "mapping",
		},
		{
			name:    "invalid resources negative cpu_millis",
			yaml:    "jobs:\n  test:\n    services:\n      db:\n        image: ghcr.io/org/pg@" + digest + "\n        resources:\n          cpu_millis: -1\n",
			wantErr: "positive integer",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := parseYAMLDoc(t, tc.yaml)
			_, err := ParseInlineJobServices(root, "test", stubEnvParser)
			if err == nil || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.wantErr)) {
				t.Fatalf("ParseInlineJobServices(%s) err=%v, want substring %q", tc.name, err, tc.wantErr)
			}
		})
	}
}
