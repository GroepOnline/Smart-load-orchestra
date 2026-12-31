package deploy

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRenderBundleForStagingAndProduction(t *testing.T) {
	t.Parallel()
	root := repoRootForTest(t)
	m := sampleManifest()

	for _, tc := range []struct {
		env          string
		color        string
		dispatchMode string
		wantMode     string
		wantPort     string
	}{
		{env: EnvDev, color: ColorBlue, dispatchMode: "", wantMode: DispatchShadow, wantPort: "ORCHESTRA_SERVER_PORT=18790"},
		{env: EnvStaging, color: ColorGreen, dispatchMode: DispatchShadow, wantMode: DispatchShadow, wantPort: "ORCHESTRA_SERVER_PORT=18801"},
		{env: EnvProduction, color: ColorBlue, dispatchMode: DispatchActive, wantMode: DispatchActive, wantPort: "ORCHESTRA_SERVER_PORT=18810"},
	} {
		outDir := filepath.Join(t.TempDir(), tc.env)
		if _, err := RenderBundle(RenderBundleOptions{
			RepoRoot:     root,
			OutputDir:    outDir,
			Environment:  tc.env,
			Color:        tc.color,
			DispatchMode: tc.dispatchMode,
			Manifest:     m,
		}); err != nil {
			t.Fatalf("RenderBundle(%s): %v", tc.env, err)
		}

		envRaw, err := os.ReadFile(filepath.Join(outDir, ".env"))
		if err != nil {
			t.Fatalf("read .env: %v", err)
		}
		envStr := string(envRaw)
		for _, want := range []string{
			"ORCHESTRA_ENV=" + tc.env,
			"ORCHESTRA_COLOR=" + tc.color,
			"ORCHESTRA_DISPATCH_MODE=" + tc.wantMode,
			tc.wantPort,
			"CHEF_SERVER_IMAGE=" + m.Images[ServiceServer].PinnedRef(),
			"CHEF_RELAY_IMAGE=" + m.Images[ServiceRelay].PinnedRef(),
			"CHEF_RUNNER_IMAGE=" + m.Images[ServiceRunner].PinnedRef(),
			"CHEF_BRIDGE_IMAGE=" + m.Images[ServiceBridge].PinnedRef(),
		} {
			if !strings.Contains(envStr, want) {
				t.Errorf("%s .env missing %q", tc.env, want)
			}
		}

		// Verify control-plane.json and platform-policy.json dispatch mode.
		var cp map[string]any
		cpRaw, err := os.ReadFile(filepath.Join(outDir, "configs", "control-plane.json"))
		if err != nil {
			t.Fatalf("read control-plane.json: %v", err)
		}
		if err := json.Unmarshal(cpRaw, &cp); err != nil {
			t.Fatalf("decode control-plane.json: %v", err)
		}
		if cp["default_dispatch_mode"] != tc.wantMode {
			t.Errorf("%s control-plane.json default_dispatch_mode=%v, want %q", tc.env, cp["default_dispatch_mode"], tc.wantMode)
		}

		var policy map[string]any
		polRaw, err := os.ReadFile(filepath.Join(outDir, "configs", "bootstrap", "platform-policy.json"))
		if err != nil {
			t.Fatalf("read platform-policy.json: %v", err)
		}
		if err := json.Unmarshal(polRaw, &policy); err != nil {
			t.Fatalf("decode platform-policy.json: %v", err)
		}
		if policy["dispatch_mode"] != tc.wantMode {
			t.Errorf("%s platform-policy.json dispatch_mode=%v, want %q", tc.env, policy["dispatch_mode"], tc.wantMode)
		}

		// Verify users.acl includes acl_exec grants.
		aclRaw, err := os.ReadFile(filepath.Join(outDir, "users.acl"))
		if err != nil {
			t.Fatalf("read users.acl: %v", err)
		}
		if !strings.Contains(string(aclRaw), "{tenant:exl}:lease:worker:node:*") {
			t.Errorf("%s users.acl missing acl_exec node-plane lease selector", tc.env)
		}

		// Verify compose.yaml has no tarball binary bind-mount.
		composeRaw, err := os.ReadFile(filepath.Join(outDir, "compose.yaml"))
		if err != nil {
			t.Fatalf("read compose.yaml: %v", err)
		}
		if strings.Contains(string(composeRaw), "/opt/orchestra/bin") {
			t.Errorf("%s compose.yaml still contains legacy tarball binary bind-mount", tc.env)
		}
	}
}

func TestRenderProductionComposePreservesValkeyStateAcrossColors(t *testing.T) {
	t.Parallel()
	root := repoRootForTest(t)
	m := sampleManifest()

	for _, color := range []string{ColorBlue, ColorGreen} {
		outDir := filepath.Join(t.TempDir(), "prod-"+color)
		if _, err := RenderBundle(RenderBundleOptions{
			RepoRoot:     root,
			OutputDir:    outDir,
			Environment:  EnvProduction,
			Color:        color,
			DispatchMode: DispatchActive,
			Manifest:     m,
		}); err != nil {
			t.Fatalf("RenderBundle(production, %s): %v", color, err)
		}
		composeRaw, err := os.ReadFile(filepath.Join(outDir, "compose.yaml"))
		if err != nil {
			t.Fatalf("read compose.yaml: %v", err)
		}
		text := string(composeRaw)
		if strings.Contains(text, ":-valkey:6379") {
			t.Errorf("production (%s) compose.yaml must not fall back to per-color local valkey:6379", color)
		}
		if strings.Contains(text, "orchestra-production-${ORCHESTRA_COLOR:-blue}-valkey-data") {
			t.Errorf("production (%s) compose.yaml must not use a color-named Valkey volume", color)
		}
		for _, want := range []string{
			"profiles: [local-valkey]",
			"${ORCHESTRA_REDIS_ADDR:?",
			"name: orchestra-production-valkey-data",
		} {
			if !strings.Contains(text, want) {
				t.Errorf("production (%s) compose.yaml missing %q", color, want)
			}
		}
	}
}
