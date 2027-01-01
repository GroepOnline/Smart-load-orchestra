package cluster

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func isolateClusterEnv(t *testing.T) string {
	t.Helper()
	cfgPath := filepath.Join(t.TempDir(), "contexts.json")
	t.Setenv(EnvConfigFile, cfgPath)
	t.Setenv(EnvContext, "")
	t.Setenv("CHEF_CONTROL_ENDPOINT", "")
	t.Setenv("CHEF_TELEMETRY_ENDPOINT", "")
	t.Setenv(auth.EnvAuthIssuer, "")
	t.Setenv(pkgauth.EnvAuthClientID, "")
	t.Setenv(pkgauth.EnvAuthResource, "")
	restore := SetContextOverride("")
	t.Cleanup(restore)
	return cfgPath
}

func TestSaveAndLoadContextsAtomic0600(t *testing.T) {
	cfgPath := isolateClusterEnv(t)

	cfg := &ContextsFile{
		Version:        ContextsSchemaVersion,
		CurrentContext: "staging",
		Contexts: map[string]ContextProfile{
			"staging": {
				ControlEndpoint:   "https://orchestra.staging.internal",
				TelemetryEndpoint: "https://telemetry.staging.internal",
				Issuer:            "https://auth.staging.internal",
				Resource:          "https://orchestra.staging.internal",
				ClientID:          "chef-cli",
			},
		},
	}
	if err := SaveContextsTo(cfgPath, cfg); err != nil {
		t.Fatalf("SaveContextsTo failed: %v", err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(cfgPath)
		if err != nil {
			t.Fatalf("stat contexts.json: %v", err)
		}
		if perm := info.Mode().Perm(); perm != 0o600 {
			t.Fatalf("contexts.json mode = %#o; want 0600", perm)
		}
	}

	loaded, err := LoadContextsFrom(cfgPath)
	if err != nil {
		t.Fatalf("LoadContextsFrom failed: %v", err)
	}
	if loaded.CurrentContext != "staging" {
		t.Fatalf("CurrentContext = %q; want staging", loaded.CurrentContext)
	}
	if loaded.Contexts["staging"].TelemetryEndpoint != "https://telemetry.staging.internal" {
		t.Fatalf("unexpected profile: %+v", loaded.Contexts["staging"])
	}
}

func TestContextsRejectSymlinkAndMalformed(t *testing.T) {
	dir := t.TempDir()
	realFile := filepath.Join(dir, "real.json")
	if err := os.WriteFile(realFile, []byte(`{"version":1,"contexts":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	linkPath := filepath.Join(dir, "link.json")
	if err := os.Symlink(realFile, linkPath); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	if _, err := LoadContextsFrom(linkPath); err == nil || !strings.Contains(err.Error(), "non-symlink") {
		t.Fatalf("LoadContextsFrom(symlink) = %v; want non-symlink error", err)
	}
	if err := SaveContextsTo(linkPath, &ContextsFile{Version: 1, Contexts: map[string]ContextProfile{}}); err == nil || !strings.Contains(err.Error(), "non-symlink") {
		t.Fatalf("SaveContextsTo(symlink) = %v; want non-symlink error", err)
	}

	badPath := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(badPath, []byte("{not-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadContextsFrom(badPath); err == nil || !strings.Contains(err.Error(), "malformed") {
		t.Fatalf("LoadContextsFrom(malformed) = %v; want malformed error", err)
	}
}

func TestValidationURLsAndContextNames(t *testing.T) {
	for _, badURL := range []string{
		"",
		"ftp://example.com",
		"https://user:pass@example.com",
		"https://example.com\nX-Injected: 1",
		"not-a-url",
	} {
		if _, err := ValidateURL("control", badURL); err == nil {
			t.Errorf("ValidateURL(%q) succeeded; want error", badURL)
		}
	}
	got, err := ValidateURL("control", "https://orchestra.example.internal///")
	if err != nil || got != "https://orchestra.example.internal" {
		t.Fatalf("ValidateURL normalized = %q, %v", got, err)
	}

	for _, badName := range []string{"", "../escape", "bad space", "bad\nname", "-leading-dash"} {
		if _, err := ValidateContextName(badName); err == nil {
			t.Errorf("ValidateContextName(%q) succeeded; want error", badName)
		}
	}
	if derived := DeriveContextName("https://orchestra.example.internal:8443"); derived != "orchestra.example.internal-8443" {
		t.Fatalf("DeriveContextName = %q", derived)
	}
	if derived := DeriveContextName("not-a-url"); derived != "default" {
		t.Fatalf("DeriveContextName invalid = %q; want default", derived)
	}
}

func TestResolutionPrecedenceFlagEnvContextDefault(t *testing.T) {
	isolateClusterEnv(t)

	_, err := SaveLoginContext("staging", ContextProfile{
		ControlEndpoint:   "https://ctrl.staging.internal",
		TelemetryEndpoint: "https://tel.staging.internal",
		Issuer:            "https://auth.staging.internal",
		Resource:          "https://res.staging.internal",
		ClientID:          "staging-cli",
	})
	if err != nil {
		t.Fatalf("SaveLoginContext: %v", err)
	}

	// 1. Context wins when flag and env are empty.
	if ep, err := ResolveControlEndpoint("", "CHEF_CONTROL_ENDPOINT"); err != nil || ep != "https://ctrl.staging.internal" {
		t.Fatalf("ResolveControlEndpoint(context) = %q, %v", ep, err)
	}
	if tel, fb, err := ResolveTelemetryEndpoint("", "CHEF_TELEMETRY_ENDPOINT", "CHEF_CONTROL_ENDPOINT"); err != nil || tel != "https://tel.staging.internal" || fb {
		t.Fatalf("ResolveTelemetryEndpoint(context split-plane) = %q, fb=%v, %v", tel, fb, err)
	}
	if iss := ResolveAuthIssuer("", ""); iss != "https://auth.staging.internal" {
		t.Fatalf("ResolveAuthIssuer(context) = %q", iss)
	}
	if cid := ResolveAuthClientID("", ""); cid != "staging-cli" {
		t.Fatalf("ResolveAuthClientID(context) = %q", cid)
	}
	if res := ResolveAuthResource("", ""); res != "https://res.staging.internal" {
		t.Fatalf("ResolveAuthResource(context) = %q", res)
	}

	// 2. Env overrides context.
	t.Setenv("CHEF_CONTROL_ENDPOINT", "https://ctrl.env.internal")
	t.Setenv(auth.EnvAuthIssuer, "https://auth.env.internal")
	if ep, err := ResolveControlEndpoint("", "CHEF_CONTROL_ENDPOINT"); err != nil || ep != "https://ctrl.env.internal" {
		t.Fatalf("ResolveControlEndpoint(env) = %q, %v", ep, err)
	}
	if tel, fb, err := ResolveTelemetryEndpoint("", "CHEF_TELEMETRY_ENDPOINT", "CHEF_CONTROL_ENDPOINT"); err != nil || tel != "https://ctrl.env.internal" || !fb {
		t.Fatalf("ResolveTelemetryEndpoint(env control fallback) = %q, fb=%v, %v", tel, fb, err)
	}
	t.Setenv("CHEF_TELEMETRY_ENDPOINT", "https://tel.env.internal")
	if tel, fb, err := ResolveTelemetryEndpoint("", "CHEF_TELEMETRY_ENDPOINT", "CHEF_CONTROL_ENDPOINT"); err != nil || tel != "https://tel.env.internal" || fb {
		t.Fatalf("ResolveTelemetryEndpoint(env telemetry) = %q, fb=%v, %v", tel, fb, err)
	}
	if iss := ResolveAuthIssuer("", ""); iss != "https://auth.env.internal" {
		t.Fatalf("ResolveAuthIssuer(env) = %q", iss)
	}

	// 3. Explicit flag overrides env and context.
	if ep, err := ResolveControlEndpoint("https://ctrl.flag.internal", "CHEF_CONTROL_ENDPOINT"); err != nil || ep != "https://ctrl.flag.internal" {
		t.Fatalf("ResolveControlEndpoint(flag) = %q, %v", ep, err)
	}
	if tel, fb, err := ResolveTelemetryEndpoint("https://tel.flag.internal", "CHEF_TELEMETRY_ENDPOINT", "CHEF_CONTROL_ENDPOINT"); err != nil || tel != "https://tel.flag.internal" || fb {
		t.Fatalf("ResolveTelemetryEndpoint(flag) = %q, fb=%v, %v", tel, fb, err)
	}
	if iss := ResolveAuthIssuer("https://auth.flag.internal", ""); iss != "https://auth.flag.internal" {
		t.Fatalf("ResolveAuthIssuer(flag) = %q", iss)
	}
}

func TestContextFallbackTelemetryAndOverrides(t *testing.T) {
	isolateClusterEnv(t)

	if _, err := SaveLoginContext("single", ContextProfile{ControlEndpoint: "https://single.internal"}); err != nil {
		t.Fatal(err)
	}
	if _, err := SaveLoginContext("prod", ContextProfile{ControlEndpoint: "https://prod.internal", TelemetryEndpoint: "https://tel.prod.internal"}); err != nil {
		t.Fatal(err)
	}

	// Global --context flag extraction.
	name, rest, err := ExtractGlobalContextFlag([]string{"--context", "single", "whoami"})
	if err != nil || name != "single" || len(rest) != 1 || rest[0] != "whoami" {
		t.Fatalf("ExtractGlobalContextFlag = %q, %v, %v", name, rest, err)
	}
	name, rest, err = ExtractGlobalContextFlag([]string{"--context=single", "whoami"})
	if err != nil || name != "single" || len(rest) != 1 {
		t.Fatalf("ExtractGlobalContextFlag(=) = %q, %v, %v", name, rest, err)
	}
	if _, _, err := ExtractGlobalContextFlag([]string{"--context"}); err == nil {
		t.Fatal("expected error for dangling --context")
	}

	// Override via CHEF_CONTEXT uses "single" without mutating current_context ("prod").
	t.Setenv(EnvContext, "single")
	tel, fb, err := ResolveTelemetryEndpoint("", "CHEF_TELEMETRY_ENDPOINT", "CHEF_CONTROL_ENDPOINT")
	if err != nil || tel != "https://single.internal" || !fb {
		t.Fatalf("ResolveTelemetryEndpoint(single context fallback) = %q, fb=%v, %v", tel, fb, err)
	}
	cfg, err := LoadContexts()
	if err != nil || cfg.CurrentContext != "prod" {
		t.Fatalf("current_context mutated: %q, %v", cfg.CurrentContext, err)
	}

	// Missing override fails closed.
	t.Setenv(EnvContext, "nonexistent")
	if _, err := ResolveControlEndpoint("", "CHEF_CONTROL_ENDPOINT"); err == nil {
		t.Fatal("expected error for nonexistent CHEF_CONTEXT")
	}
}
