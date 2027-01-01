package cliapp

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const toolchainSystemFixture = `{
  "id": "sys_01KE5Q8600V6EZPEFVZ0YEB8F0",
  "schema_version": "1.0",
  "revision": 1,
  "created_at": "2026-01-05T00:00:00Z",
  "updated_at": "2026-01-05T00:00:00Z",
  "adapter_type_id": "adt_01KE5Q8600F2VGRDS19RWCC8Z5",
  "pool_id": "polp_01KE5Q86002G7PT7N53C4F5A0S",
  "tier": 1,
  "resources": {"cpu_millis": 2000, "memory_bytes": 4294967296, "disk_bytes": 8589934592},
  "supported_isolation": ["oci_arc_partial_pod"],
  "handoff_modes": ["jit_ephemeral"],
  "capabilities": [],
  "labels": ["example-oci-b"],
  "trust_policy": "UNTRUSTED_GENERIC",
  "max_concurrency": 1,
  "status": "pending"
}`

func writeProbeExecutable(t *testing.T, dir, name, output string) {
	t.Helper()
	content := "#!/bin/sh\nprintf '%s\\n' '" + strings.ReplaceAll(output, "'", "'\\''") + "'\n"
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}
}

func installToolchainProbes(t *testing.T, nodeOutput, pythonOutput string) {
	t.Helper()
	dir := t.TempDir()
	writeProbeExecutable(t, dir, "node", nodeOutput)
	writeProbeExecutable(t, dir, "python", pythonOutput)
	t.Setenv("PATH", dir)
}

func TestParseToolchainSelection(t *testing.T) {
	selection, err := parseToolchainSelection("node,python,uv")
	if err != nil {
		t.Fatal(err)
	}
	if len(selection) != 3 || selection[0] != domain.ToolchainNode || selection[1] != domain.ToolchainPython || selection[2] != domain.ToolchainUV {
		t.Fatalf("selection = %#v", selection)
	}
	for _, raw := range []string{"", "node,node", "ruby", "node, setup-python"} {
		if _, err := parseToolchainSelection(raw); err == nil {
			t.Errorf("parseToolchainSelection(%q) succeeded; want fail-closed error", raw)
		}
	}
}

func TestProbeToolchainCapabilitiesExact(t *testing.T) {
	installToolchainProbes(t, "v22.23.5", "Python 3.12.3")
	capabilities, err := probeToolchainCapabilities(context.Background(), []string{domain.ToolchainNode, domain.ToolchainPython}, 2*time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(capabilities) != 2 {
		t.Fatalf("capabilities = %#v", capabilities)
	}
	if capabilities[0].Version != "22.23.5" || capabilities[0].ProbeOutput != "v22.23.5" {
		t.Errorf("node capability = %#v", capabilities[0])
	}
	if capabilities[1].Version != "3.12.3" || capabilities[1].ProbeOutput != "Python 3.12.3" {
		t.Errorf("python capability = %#v", capabilities[1])
	}
	for _, capability := range capabilities {
		if capability.ProbedAt.IsZero() || capability.ProbedAt.Location() != time.UTC {
			t.Errorf("capability probe time is not UTC evidence: %#v", capability)
		}
	}
}

func TestProbeToolchainCapabilitiesFailClosed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		output string
	}{
		{"missing prefix", "22.23.5"},
		{"partial version", "v22.23"},
		{"suffix pollution", "v22.23.5 extra"},
		{"leading zero", "v022.23.5"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			installToolchainProbes(t, tc.output, "Python 3.12.3")
			if _, err := probeToolchainCapabilities(context.Background(), []string{domain.ToolchainNode}, 2*time.Second, nil); err == nil {
				t.Fatalf("probe output %q succeeded; want fail-closed error", tc.output)
			}
		})
	}
}

func TestParseRegisterToolchainsInvocationRustComponents(t *testing.T) {
	invocation, err := parseRegisterToolchainsInvocation([]string{"sys_01KE5Q8600V6EZPEFVZ0YEB8F0", "--toolchains", "rust", "--rust-components", "rustfmt,clippy", "--probe-timeout", "2s"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if len(invocation.rustComponents) != 2 || invocation.rustComponents[0] != domain.ToolchainComponentRustfmt || invocation.rustComponents[1] != domain.ToolchainComponentClippy {
		t.Fatalf("rust components=%#v", invocation.rustComponents)
	}
	_, err = parseRegisterToolchainsInvocation([]string{"sys_01KE5Q8600V6EZPEFVZ0YEB8F0", "--toolchains", "node", "--rust-components", "rustfmt", "--probe-timeout", "2s"}, io.Discard)
	if err == nil {
		t.Fatal("rust components without rust selection accepted")
	}
}

type registerToolchainsRequest struct {
	method  string
	path    string
	query   string
	ifMatch string
	body    string
}

func registerToolchainsServer(t *testing.T, status int, got *registerToolchainsRequest) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/systems/sys_01KE5Q8600V6EZPEFVZ0YEB8F0":
			w.Header().Set("ETag", `"rev-1"`)
			_, _ = io.WriteString(w, toolchainSystemFixture)
		case r.Method == http.MethodPut && r.URL.Path == "/v1/control/systems/sys_01KE5Q8600V6EZPEFVZ0YEB8F0":
			body, _ := io.ReadAll(r.Body)
			*got = registerToolchainsRequest{method: r.Method, path: r.URL.Path, query: r.URL.RawQuery, ifMatch: r.Header.Get("If-Match"), body: string(body)}
			w.Header().Set("ETag", `"rev-2"`)
			w.WriteHeader(status)
			_, _ = w.Write(body)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"title":"not found"}`)
		}
	}))
}

func TestRegisterToolchainsCommand(t *testing.T) {
	isolateEnv(t)
	installToolchainProbes(t, "v22.23.5", "Python 3.12.3")
	var got registerToolchainsRequest
	server := registerToolchainsServer(t, http.StatusOK, &got)
	defer server.Close()
	out, _, err := runCLI(t, []string{
		"register-toolchains", "sys_01KE5Q8600V6EZPEFVZ0YEB8F0",
		"--endpoint", server.URL,
		"--probe-timeout", "2s",
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if got.method != http.MethodPut || got.path != "/v1/control/systems/sys_01KE5Q8600V6EZPEFVZ0YEB8F0" {
		t.Fatalf("request = %s %s", got.method, got.path)
	}
	if got.ifMatch != `"rev-1"` {
		t.Errorf("If-Match = %q; want rev-1 readback", got.ifMatch)
	}
	if got.query != "" {
		t.Errorf("query = %q; want empty", got.query)
	}
	var updated map[string]any
	if err := json.Unmarshal([]byte(got.body), &updated); err != nil {
		t.Fatalf("PUT body invalid JSON: %v", err)
	}
	if updated["adapter_type_id"] != "adt_01KE5Q8600F2VGRDS19RWCC8Z5" || updated["trust_policy"] != "UNTRUSTED_GENERIC" {
		t.Errorf("PUT body did not preserve unrelated system fields: %#v", updated)
	}
	capabilities, ok := updated["toolchain_capabilities"].([]any)
	if !ok || len(capabilities) != 2 {
		t.Fatalf("toolchain_capabilities = %#v", updated["toolchain_capabilities"])
	}
	first, ok := capabilities[0].(map[string]any)
	if !ok || first["toolchain"] != "node" || first["version"] != "22.23.5" || first["probe_output"] != "v22.23.5" {
		t.Errorf("node capability = %#v", capabilities[0])
	}
	second, ok := capabilities[1].(map[string]any)
	if !ok || second["toolchain"] != "python" || second["version"] != "3.12.3" || second["probe_output"] != "Python 3.12.3" {
		t.Errorf("python capability = %#v", capabilities[1])
	}
	if !strings.Contains(out, `"toolchain_capabilities"`) {
		t.Errorf("output did not return updated system: %q", out)
	}
}

func TestRegisterToolchainsCommandPersistsRustComponentProbes(t *testing.T) {
	isolateEnv(t)
	dir := t.TempDir()
	writeProbeExecutable(t, dir, "rustc", "rustc 1.98.0 (012345678 2026-01-01)")
	writeProbeExecutable(t, dir, "rustfmt", "rustfmt 1.8.0-stable (0123456789 2026-01-01)")
	writeProbeExecutable(t, dir, "cargo", "clippy 0.1.98 (0123456789 2026-01-01)")
	t.Setenv("PATH", dir)
	var got registerToolchainsRequest
	server := registerToolchainsServer(t, http.StatusOK, &got)
	defer server.Close()
	_, _, err := runCLI(t, []string{
		"register-toolchains", "sys_01KE5Q8600V6EZPEFVZ0YEB8F0",
		"--endpoint", server.URL, "--toolchains", "rust", "--rust-components", "clippy,rustfmt", "--probe-timeout", "2s",
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	var updated struct {
		ToolchainCapabilities []domain.ToolchainCapability `json:"toolchain_capabilities"`
	}
	if err := json.Unmarshal([]byte(got.body), &updated); err != nil {
		t.Fatalf("PUT body invalid JSON: %v", err)
	}
	if len(updated.ToolchainCapabilities) != 1 {
		t.Fatalf("capabilities=%+v", updated.ToolchainCapabilities)
	}
	capability := updated.ToolchainCapabilities[0]
	if capability.Toolchain != domain.ToolchainRust || capability.Version != "1.98.0" || capability.ProbeOutput != "rustc 1.98.0 (012345678 2026-01-01)" {
		t.Fatalf("rust capability=%+v", capability)
	}
	if len(capability.ComponentProbes) != 2 || capability.ComponentProbes[0].Component != domain.ToolchainComponentClippy || capability.ComponentProbes[0].ProbeOutput != "clippy 0.1.98 (0123456789 2026-01-01)" || capability.ComponentProbes[1].Component != domain.ToolchainComponentRustfmt || capability.ComponentProbes[1].ProbeOutput != "rustfmt 1.8.0-stable (0123456789 2026-01-01)" {
		t.Fatalf("rust component probes=%+v", capability.ComponentProbes)
	}
}

func TestRegisterToolchainsDryRun(t *testing.T) {
	isolateEnv(t)
	installToolchainProbes(t, "v22.23.5", "Python 3.12.3")
	var got registerToolchainsRequest
	server := registerToolchainsServer(t, http.StatusOK, &got)
	defer server.Close()
	_, _, err := runCLI(t, []string{
		"register-toolchains", "sys_01KE5Q8600V6EZPEFVZ0YEB8F0",
		"--endpoint", server.URL, "--toolchains", "node", "--probe-timeout", "2s", "--dry-run",
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if got.query != "dry_run=true" {
		t.Errorf("query = %q; want dry_run=true", got.query)
	}
	if strings.Count(got.body, `"toolchain"`) != 1 {
		t.Errorf("dry-run body did not contain exactly one selected toolchain: %s", got.body)
	}
}

func TestRegisterToolchainsFailsBeforePUTOnBadProbe(t *testing.T) {
	isolateEnv(t)
	installToolchainProbes(t, "v22.23.5 extra", "Python 3.12.3")
	var got registerToolchainsRequest
	server := registerToolchainsServer(t, http.StatusOK, &got)
	defer server.Close()
	_, _, err := runCLI(t, []string{
		"register-toolchains", "sys_01KE5Q8600V6EZPEFVZ0YEB8F0",
		"--endpoint", server.URL, "--toolchains", "node", "--probe-timeout", "2s",
	}, "")
	if err == nil {
		t.Fatal("register-toolchains accepted malformed probe output")
	}
	if got.method != "" {
		t.Errorf("PUT was attempted despite malformed probe: %#v", got)
	}
}

func TestRegisterToolchainsRequiresValidGETETag(t *testing.T) {
	isolateEnv(t)
	installToolchainProbes(t, "v22.23.5", "Python 3.12.3")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			_, _ = io.WriteString(w, toolchainSystemFixture)
			return
		}
		t.Errorf("unexpected mutation request after missing ETag")
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	_, _, err := runCLI(t, []string{
		"register-toolchains", "sys_01KE5Q8600V6EZPEFVZ0YEB8F0",
		"--endpoint", server.URL, "--toolchains", "node", "--probe-timeout", "2s",
	}, "")
	if err == nil || !strings.Contains(err.Error(), "ETag") {
		t.Fatalf("err = %v; want missing/invalid ETag failure", err)
	}
}

func TestRegisterToolchainsRequiresExplicitProbeTimeout(t *testing.T) {
	isolateEnv(t)
	installToolchainProbes(t, "v22.23.5", "Python 3.12.3")
	_, _, err := runCLI(t, []string{
		"register-toolchains", "sys_01KE5Q8600V6EZPEFVZ0YEB8F0",
		"--endpoint", "http://127.0.0.1:1", "--toolchains", "node",
	}, "")
	if err == nil || !strings.Contains(err.Error(), "probe timeout") {
		t.Fatalf("err = %v; want explicit positive probe timeout failure", err)
	}
}

func TestRegisterToolchainsPUTConflict(t *testing.T) {
	isolateEnv(t)
	installToolchainProbes(t, "v22.23.5", "Python 3.12.3")
	var got registerToolchainsRequest
	server := registerToolchainsServer(t, http.StatusPreconditionFailed, &got)
	defer server.Close()
	_, _, err := runCLI(t, []string{
		"register-toolchains", "sys_01KE5Q8600V6EZPEFVZ0YEB8F0",
		"--endpoint", server.URL, "--toolchains", "node", "--probe-timeout", "2s",
	}, "")
	if err == nil || !strings.Contains(err.Error(), "412") {
		t.Fatalf("err = %v; want 412 diagnostic", err)
	}
}

func TestProbeGoToolchainExact(t *testing.T) {
	dir := t.TempDir()
	writeProbeExecutable(t, dir, "go", "go version go1.23.0 linux/amd64")
	t.Setenv("PATH", dir)
	capabilities, err := probeToolchainCapabilities(context.Background(), []string{domain.ToolchainGo}, 2*time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(capabilities) != 1 || capabilities[0].Version != "1.23.0" || capabilities[0].ProbeOutput != "go version go1.23.0 linux/amd64" {
		t.Fatalf("capabilities=%+v", capabilities)
	}
	for _, output := range []string{"go version go1.23 linux/amd64", "go version go1.23.0 linux/amd64 extra", "go version go1.23.0 linux", "go version go1.23.0 linux//amd64", "go1.23.0", "go version 1.23.0 linux/amd64"} {
		writeProbeExecutable(t, dir, "go", output)
		if _, err := probeToolchainCapabilities(context.Background(), []string{domain.ToolchainGo}, 2*time.Second, nil); err == nil {
			t.Fatalf("go probe output %q accepted", output)
		}
	}
}

func TestProbeUVToolchainExact(t *testing.T) {
	dir := t.TempDir()
	writeProbeExecutable(t, dir, "uv", "uv 0.13.15 (x86_64-unknown-linux-gnu)")
	t.Setenv("PATH", dir)
	capabilities, err := probeToolchainCapabilities(context.Background(), []string{domain.ToolchainUV}, 2*time.Second, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(capabilities) != 1 || capabilities[0].Version != "0.13.15" || capabilities[0].ProbeOutput != "uv 0.13.15 (x86_64-unknown-linux-gnu)" {
		t.Fatalf("capabilities=%+v", capabilities)
	}
	writeProbeExecutable(t, dir, "uv", "uv 0.13.15 (012345678 2026-12-12 x86_64-unknown-linux-gnu)")
	if _, err := probeToolchainCapabilities(context.Background(), []string{domain.ToolchainUV}, 2*time.Second, nil); err != nil {
		t.Fatalf("uv commit-metadata probe rejected: %v", err)
	}
	for _, output := range []string{"uv 0.13.15", "uv 0.13.15 x86_64-unknown-linux-gnu", "uv 0.13.15 (x86_64-unknown-linux-gnu) extra", "uv 0.13 (x86_64-unknown-linux-gnu)", "uv v0.13.15 (x86_64-unknown-linux-gnu)", "uv 0.13.15+1 (012345678 2026-12-12 x86_64-unknown-linux-gnu)", "uv 0.13.15 ()", "uv 0.13.15 (012345678 2026-12-12)"} {
		writeProbeExecutable(t, dir, "uv", output)
		if _, err := probeToolchainCapabilities(context.Background(), []string{domain.ToolchainUV}, 2*time.Second, nil); err == nil {
			t.Fatalf("uv probe output %q accepted", output)
		}
	}
}

func TestParseRustComponentSelection(t *testing.T) {
	components, err := parseRustComponentSelection("rustfmt, clippy")
	if err != nil {
		t.Fatal(err)
	}
	if len(components) != 2 || components[0] != domain.ToolchainComponentRustfmt || components[1] != domain.ToolchainComponentClippy {
		t.Fatalf("components=%#v", components)
	}
	for _, raw := range []string{" ", "miri", "rustfmt,rustfmt"} {
		if _, err := parseRustComponentSelection(raw); err == nil {
			t.Fatalf("parseRustComponentSelection(%q) succeeded; want fail-closed error", raw)
		}
	}
}

func TestProbeRustToolchainComponentsExact(t *testing.T) {
	dir := t.TempDir()
	writeProbeExecutable(t, dir, "rustc", "rustc 1.98.0 (012345678 2026-01-01)")
	writeProbeExecutable(t, dir, "rustfmt", "rustfmt 1.8.0-stable (0123456789 2026-01-01)")
	writeProbeExecutable(t, dir, "cargo", "clippy 0.1.98 (0123456789 2026-01-01)")
	t.Setenv("PATH", dir)
	capabilities, err := probeToolchainCapabilities(context.Background(), []string{domain.ToolchainRust}, 2*time.Second, []string{domain.ToolchainComponentClippy, domain.ToolchainComponentRustfmt})
	if err != nil {
		t.Fatal(err)
	}
	if len(capabilities) != 1 || capabilities[0].Version != "1.98.0" || len(capabilities[0].ComponentProbes) != 2 {
		t.Fatalf("capabilities=%+v", capabilities)
	}
}
