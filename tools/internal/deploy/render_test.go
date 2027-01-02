package deploy

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func sampleACLOptions() ValkeyACLOptions {
	return ValkeyACLOptions{
		ServerPasswordHash: strings.Repeat("a", 64),
		RelayPasswordHash:  strings.Repeat("b", 64),
		HealthPasswordHash: strings.Repeat("c", 64),
	}
}

func TestRenderBundleForStagingAndProduction(t *testing.T) {
	t.Parallel()
	root := repoRootForTest(t)
	m := sampleManifest()

	for _, tc := range []struct {
		env          string
		color        string
		dispatchMode string
		redisAddr    string
		wantMode     string
		wantPort     string
	}{
		{env: EnvDev, color: ColorBlue, dispatchMode: "", wantMode: DispatchShadow, wantPort: "ORCHESTRA_SERVER_PORT=18790"},
		{env: EnvStaging, color: ColorGreen, dispatchMode: DispatchShadow, redisAddr: "valkey.staging.internal:6379", wantMode: DispatchShadow, wantPort: "ORCHESTRA_SERVER_PORT=18801"},
		{env: EnvProduction, color: ColorBlue, dispatchMode: "", redisAddr: "valkey.prod.internal:6379", wantMode: DispatchLive, wantPort: "ORCHESTRA_SERVER_PORT=18810"},
		{env: EnvProduction, color: ColorGreen, dispatchMode: DispatchCanary, redisAddr: "valkey.prod.internal:6379", wantMode: DispatchCanary, wantPort: "ORCHESTRA_SERVER_PORT=18811"},
	} {
		outDir := filepath.Join(t.TempDir(), tc.env+"-"+tc.color)
		if _, err := RenderBundle(RenderBundleOptions{
			RepoRoot:     root,
			OutputDir:    outDir,
			Environment:  tc.env,
			Color:        tc.color,
			DispatchMode: tc.dispatchMode,
			RedisAddr:    tc.redisAddr,
			Manifest:     m,
			ACLOptions:   sampleACLOptions(),
		}); err != nil {
			t.Fatalf("RenderBundle(%s): %v", tc.env, err)
		}

		envRaw, err := os.ReadFile(filepath.Join(outDir, ".env"))
		if err != nil {
			t.Fatalf("read .env: %v", err)
		}
		envStr := string(envRaw)
		wantLines := []string{
			"ORCHESTRA_ENV=" + tc.env,
			"ORCHESTRA_COLOR=" + tc.color,
			"ORCHESTRA_DISPATCH_MODE=" + tc.wantMode,
			"ORCHESTRA_TARGET_SHA=" + m.TargetSHA,
			"ORCHESTRA_CANARY_POLICY=" + DefaultCanaryPolicy,
			tc.wantPort,
			"CHEF_SERVER_IMAGE=" + m.Images[ServiceServer].PinnedRef(),
			"CHEF_RELAY_IMAGE=" + m.Images[ServiceRelay].PinnedRef(),
			"CHEF_RUNNER_IMAGE=" + m.Images[ServiceRunner].PinnedRef(),
			"CHEF_BRIDGE_IMAGE=" + m.Images[ServiceBridge].PinnedRef(),
			"CHEF_OTLP_GATEWAY_IMAGE=" + m.Images[ServiceOTLPGateway].PinnedRef(),
		}
		if tc.redisAddr != "" {
			wantLines = append(wantLines, "ORCHESTRA_REDIS_ADDR="+tc.redisAddr)
		}
		for _, want := range wantLines {
			if !strings.Contains(envStr, want) {
				t.Errorf("%s .env missing %q", tc.env, want)
			}
		}
		if _, err := os.Stat(filepath.Join(outDir, "configs", "canary", DefaultCanaryPolicy)); err != nil {
			t.Errorf("%s bundle missing configs/canary/%s: %v", tc.env, DefaultCanaryPolicy, err)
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
			DispatchMode: DispatchLive,
			RedisAddr:    "valkey.prod.internal:6379",
			Manifest:     m,
			ACLOptions:   sampleACLOptions(),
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

func makeSyntheticRepoFixture(t *testing.T) string {
	t.Helper()
	repo := filepath.Join(t.TempDir(), "repo")
	files := map[string]string{
		"deploy/staging/compose.yaml":            "services:\n  chef-server:\n    image: example\n",
		"deploy/staging/valkey.conf":             "appendonly yes\n",
		"configs/control-plane.json":             `{"default_dispatch_mode":"shadow","auth":{"audience":"old"}}` + "\n",
		"configs/bootstrap/platform-policy.json": `{"id":"pol_00000000000000000000000000","schema_version":"1.0","revision":1,"created_at":"2026-11-24T00:00:00Z","updated_at":"2026-11-24T00:00:00Z","heartbeat_interval_ms":5000,"accept_ttl_ms":20000,"running_lease_ttl_ms":45000,"reaper_interval_ms":5000,"failover_budget_ms":15000,"self_fence_margin_ms":5000,"offline_log_buffer_bytes":1048576,"node_jwt_max_ttl_sec":600,"runner_image_max_age_days":63,"limits":[],"control_endpoints":["http://127.0.0.1:8080"],"dispatch_mode":"shadow","dedupe_policy":"none"}` + "\n",
		"configs/canary/chefgroep-status.json":   `{"schema_version":"1.1","dispatch_mode":"shadow","canary_percent":10,"selectors":[{"name":"s1","repos":["GroepOnline/chefgroep-status"],"labels":["ci"],"label_mode":"all"}]}` + "\n",
		"configs/valkey-acl.json": `{
  "schema_version": 2,
  "roles": [
    {"name": "acl_control", "key_patterns": "~*", "commands": "+get"},
    {"name": "acl_exec", "key_patterns": "~{tenant:exl}:lease:worker:node:*", "commands": "+get"},
    {"name": "acl_telemetry", "key_patterns": "~*", "commands": "+get"},
    {"name": "acl_relay", "key_patterns": "~*", "commands": "+get"}
  ]
}` + "\n",
		"schemas/example.json": `{"type":"object"}` + "\n",
	}
	for rel, content := range files {
		full := filepath.Join(repo, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o750); err != nil {
			t.Fatalf("mkdir %s: %v", rel, err)
		}
		if err := os.WriteFile(full, []byte(content), 0o640); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
		// Enforce 0640 explicitly so fixture modes do not depend on process umask
		// (e.g. hardened self-hosted runners with umask 0077).
		if err := os.Chmod(full, 0o640); err != nil {
			t.Fatalf("chmod %s: %v", rel, err)
		}
	}
	return repo
}

func TestRenderBundleConfinementRejectsSourceAndDestinationSymlinks(t *testing.T) {
	t.Parallel()
	m := sampleManifest()
	sentinelContent := "EXTERNAL_SENTINEL_UNTOUCHED\n"

	t.Run("normal synthetic repo preserves source and output modes", func(t *testing.T) {
		t.Parallel()
		repo := makeSyntheticRepoFixture(t)
		outDir := filepath.Join(t.TempDir(), "bundle")
		if _, err := RenderBundle(RenderBundleOptions{
			RepoRoot:     repo,
			OutputDir:    outDir,
			Environment:  EnvStaging,
			Color:        ColorBlue,
			DispatchMode: DispatchShadow,
			Manifest:     m,
			ACLOptions:   sampleACLOptions(),
		}); err != nil {
			t.Fatalf("RenderBundle normal fixture: %v", err)
		}
		srcInfo, err := os.Stat(filepath.Join(repo, "deploy", "staging", "compose.yaml"))
		if err != nil {
			t.Fatalf("stat source compose.yaml: %v", err)
		}
		if srcInfo.Mode().Perm() != 0o640 {
			t.Errorf("source compose.yaml mode=%o, want 0640", srcInfo.Mode().Perm())
		}
		for _, tc := range []struct {
			rel  string
			perm os.FileMode
		}{
			{"compose.yaml", 0o644},
			{"valkey.conf", 0o644},
			{"schemas/example.json", 0o644},
			{"users.acl", 0o600},
			{".env", 0o600},
			{"configs/control-plane.json", 0o644},
			{"configs/bootstrap/platform-policy.json", 0o644},
		} {
			info, err := os.Stat(filepath.Join(outDir, filepath.FromSlash(tc.rel)))
			if err != nil {
				t.Fatalf("stat output %s: %v", tc.rel, err)
			}
			if info.Mode().Perm() != tc.perm {
				t.Errorf("output %s mode=%o, want %o", tc.rel, info.Mode().Perm(), tc.perm)
			}
		}
	})

	for _, relTarget := range []string{
		"schemas/leak.json",
		"configs/bootstrap/leak.json",
		"deploy/staging/compose.yaml",
		"configs/control-plane.json",
		"configs/valkey-acl.json",
	} {
		t.Run("source file symlink rejected: "+relTarget, func(t *testing.T) {
			t.Parallel()
			repo := makeSyntheticRepoFixture(t)
			external := filepath.Join(t.TempDir(), "sentinel.txt")
			if err := os.WriteFile(external, []byte(sentinelContent), 0o600); err != nil {
				t.Fatalf("write external sentinel: %v", err)
			}
			linkPath := filepath.Join(repo, filepath.FromSlash(relTarget))
			_ = os.Remove(linkPath)
			if err := os.Symlink(external, linkPath); err != nil {
				t.Fatalf("symlink %s: %v", relTarget, err)
			}
			outDir := filepath.Join(t.TempDir(), "bundle")
			if _, err := RenderBundle(RenderBundleOptions{
				RepoRoot:     repo,
				OutputDir:    outDir,
				Environment:  EnvStaging,
				Color:        ColorBlue,
				DispatchMode: DispatchShadow,
				Manifest:     m,
				ACLOptions:   sampleACLOptions(),
			}); err == nil {
				t.Fatalf("expected RenderBundle to reject source symlink %s", relTarget)
			}
			gotSentinel, err := os.ReadFile(external)
			if err != nil || string(gotSentinel) != sentinelContent {
				t.Fatalf("external sentinel altered or unreadable: err=%v got=%q", err, string(gotSentinel))
			}
		})
	}

	t.Run("source directory symlink rejected", func(t *testing.T) {
		t.Parallel()
		repo := makeSyntheticRepoFixture(t)
		extDir := filepath.Join(t.TempDir(), "ext-schemas")
		if err := os.MkdirAll(extDir, 0o750); err != nil {
			t.Fatalf("mkdir extDir: %v", err)
		}
		if err := os.WriteFile(filepath.Join(extDir, "secret.json"), []byte(sentinelContent), 0o600); err != nil {
			t.Fatalf("write extDir file: %v", err)
		}
		if err := os.RemoveAll(filepath.Join(repo, "schemas")); err != nil {
			t.Fatalf("remove schemas: %v", err)
		}
		if err := os.Symlink(extDir, filepath.Join(repo, "schemas")); err != nil {
			t.Fatalf("symlink schemas dir: %v", err)
		}
		if _, err := RenderBundle(RenderBundleOptions{
			RepoRoot:     repo,
			OutputDir:    filepath.Join(t.TempDir(), "bundle"),
			Environment:  EnvStaging,
			Color:        ColorBlue,
			DispatchMode: DispatchShadow,
			Manifest:     m,
			ACLOptions:   sampleACLOptions(),
		}); err == nil {
			t.Fatal("expected RenderBundle to reject source directory symlink")
		}
	})

	for _, dstRel := range []string{
		"compose.yaml",
		"schemas/example.json",
		"configs/control-plane.json",
	} {
		t.Run("destination symlink rejected without touching sentinel: "+dstRel, func(t *testing.T) {
			t.Parallel()
			repo := makeSyntheticRepoFixture(t)
			external := filepath.Join(t.TempDir(), "sentinel.txt")
			if err := os.WriteFile(external, []byte(sentinelContent), 0o600); err != nil {
				t.Fatalf("write external sentinel: %v", err)
			}
			outDir := filepath.Join(t.TempDir(), "bundle")
			linkPath := filepath.Join(outDir, filepath.FromSlash(dstRel))
			if err := os.MkdirAll(filepath.Dir(linkPath), 0o750); err != nil {
				t.Fatalf("mkdir outDir parent: %v", err)
			}
			if err := os.Symlink(external, linkPath); err != nil {
				t.Fatalf("symlink destination %s: %v", dstRel, err)
			}
			if _, err := RenderBundle(RenderBundleOptions{
				RepoRoot:     repo,
				OutputDir:    outDir,
				Environment:  EnvStaging,
				Color:        ColorBlue,
				DispatchMode: DispatchShadow,
				Manifest:     m,
				ACLOptions:   sampleACLOptions(),
			}); err == nil {
				t.Fatalf("expected RenderBundle to reject destination symlink %s", dstRel)
			}
			gotSentinel, err := os.ReadFile(external)
			if err != nil || string(gotSentinel) != sentinelContent {
				t.Fatalf("external sentinel was modified: err=%v got=%q", err, string(gotSentinel))
			}
		})
	}
}

func TestRootCopyHelpersRejectEscapesAndNonRegularFiles(t *testing.T) {
	t.Parallel()
	srcDir := t.TempDir()
	dstDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(srcDir, "sub"), 0o750); err != nil {
		t.Fatalf("mkdir sub: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, "plain.txt"), []byte("ok"), 0o600); err != nil {
		t.Fatalf("write plain.txt: %v", err)
	}

	srcRoot, err := os.OpenRoot(srcDir)
	if err != nil {
		t.Fatalf("open srcRoot: %v", err)
	}
	defer func() { _ = srcRoot.Close() }()
	dstRoot, err := os.OpenRoot(dstDir)
	if err != nil {
		t.Fatalf("open dstRoot: %v", err)
	}
	defer func() { _ = dstRoot.Close() }()

	if _, err := readRegularFileFromRoot(srcRoot, "../escape"); err == nil {
		t.Error("readRegularFileFromRoot accepted parent traversal")
	}
	if _, err := readRegularFileFromRoot(srcRoot, "sub"); err == nil {
		t.Error("readRegularFileFromRoot accepted directory as regular file")
	}
	if err := writeFileToRoot(dstRoot, "../escape", []byte("x"), 0o600); err == nil {
		t.Error("writeFileToRoot accepted parent traversal")
	}
	if _, err := collectDirFromRoot(srcRoot, "../escape", "out"); err == nil {
		t.Error("collectDirFromRoot accepted source traversal")
	}
	if _, err := collectDirFromRoot(srcRoot, "sub", "../escape"); err == nil {
		t.Error("collectDirFromRoot accepted destination traversal")
	}
	if _, err := collectDirFromRoot(srcRoot, "plain.txt", "out"); err == nil {
		t.Error("collectDirFromRoot accepted regular file as source directory")
	}
}

func TestRenderBundlePreservesCompatibilityAudiences(t *testing.T) {
	t.Parallel()
	m := sampleManifest()

	t.Run("repo control-plane.json preserves compatibility_audiences", func(t *testing.T) {
		t.Parallel()
		root := repoRootForTest(t)
		outDir := filepath.Join(t.TempDir(), "bundle")
		if _, err := RenderBundle(RenderBundleOptions{
			RepoRoot:     root,
			OutputDir:    outDir,
			Environment:  EnvStaging,
			Color:        ColorBlue,
			DispatchMode: DispatchShadow,
			Audience:     "https://custom-staging.chefgroep.online",
			Manifest:     m,
			ACLOptions:   sampleACLOptions(),
		}); err != nil {
			t.Fatalf("RenderBundle: %v", err)
		}
		var cp struct {
			Auth struct {
				Audience               string   `json:"audience"`
				CompatibilityAudiences []string `json:"compatibility_audiences"`
			} `json:"auth"`
		}
		raw, err := os.ReadFile(filepath.Join(outDir, "configs", "control-plane.json"))
		if err != nil {
			t.Fatalf("read control-plane.json: %v", err)
		}
		if err := json.Unmarshal(raw, &cp); err != nil {
			t.Fatalf("decode control-plane.json: %v", err)
		}
		if cp.Auth.Audience != "https://custom-staging.chefgroep.online" {
			t.Errorf("auth.audience=%q, want override", cp.Auth.Audience)
		}
		if len(cp.Auth.CompatibilityAudiences) != 1 || cp.Auth.CompatibilityAudiences[0] != "chefgroep-orchestrator" {
			t.Errorf("auth.compatibility_audiences=%v, want [chefgroep-orchestrator]", cp.Auth.CompatibilityAudiences)
		}
	})

	t.Run("synthetic repo preserves multiple compatibility_audiences", func(t *testing.T) {
		t.Parallel()
		repo := makeSyntheticRepoFixture(t)
		cpPath := filepath.Join(repo, "configs", "control-plane.json")
		customCP := `{"default_dispatch_mode":"shadow","auth":{"audience":"old","compatibility_audiences":["legacy-a","legacy-b"]}}` + "\n"
		if err := os.WriteFile(cpPath, []byte(customCP), 0o640); err != nil {
			t.Fatalf("write control-plane.json: %v", err)
		}
		outDir := filepath.Join(t.TempDir(), "bundle")
		if _, err := RenderBundle(RenderBundleOptions{
			RepoRoot:     repo,
			OutputDir:    outDir,
			Environment:  EnvStaging,
			Color:        ColorBlue,
			DispatchMode: DispatchLive,
			Audience:     "https://new.example",
			Manifest:     m,
			ACLOptions:   sampleACLOptions(),
		}); err != nil {
			t.Fatalf("RenderBundle: %v", err)
		}
		var cp struct {
			Auth struct {
				Audience               string   `json:"audience"`
				CompatibilityAudiences []string `json:"compatibility_audiences"`
			} `json:"auth"`
		}
		raw, err := os.ReadFile(filepath.Join(outDir, "configs", "control-plane.json"))
		if err != nil {
			t.Fatalf("read control-plane.json: %v", err)
		}
		if err := json.Unmarshal(raw, &cp); err != nil {
			t.Fatalf("decode control-plane.json: %v", err)
		}
		if cp.Auth.Audience != "https://new.example" {
			t.Errorf("auth.audience=%q, want https://new.example", cp.Auth.Audience)
		}
		if len(cp.Auth.CompatibilityAudiences) != 2 || cp.Auth.CompatibilityAudiences[0] != "legacy-a" || cp.Auth.CompatibilityAudiences[1] != "legacy-b" {
			t.Errorf("auth.compatibility_audiences=%v, want [legacy-a legacy-b]", cp.Auth.CompatibilityAudiences)
		}
	})
}

func TestRenderBundleValkeyACLFailureLeavesExistingBundleUntouched(t *testing.T) {
	t.Parallel()
	m := sampleManifest()

	for _, tc := range []struct {
		name      string
		breakACL  func(t *testing.T, aclPath string)
		freshDest bool
	}{
		{
			name: "missing valkey-acl.json preserves prior bundle",
			breakACL: func(t *testing.T, aclPath string) {
				t.Helper()
				if err := os.Remove(aclPath); err != nil {
					t.Fatalf("remove valkey-acl.json: %v", err)
				}
			},
		},
		{
			name: "invalid valkey-acl.json preserves prior bundle",
			breakACL: func(t *testing.T, aclPath string) {
				t.Helper()
				if err := os.WriteFile(aclPath, []byte("{not-json"), 0o640); err != nil {
					t.Fatalf("corrupt valkey-acl.json: %v", err)
				}
			},
		},
		{
			name:      "missing valkey-acl.json does not create partial fresh bundle",
			freshDest: true,
			breakACL: func(t *testing.T, aclPath string) {
				t.Helper()
				if err := os.Remove(aclPath); err != nil {
					t.Fatalf("remove valkey-acl.json: %v", err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			repo := makeSyntheticRepoFixture(t)
			outDir := filepath.Join(t.TempDir(), "bundle")

			var snapshot map[string]string
			if !tc.freshDest {
				if _, err := RenderBundle(RenderBundleOptions{
					RepoRoot:     repo,
					OutputDir:    outDir,
					Environment:  EnvStaging,
					Color:        ColorBlue,
					DispatchMode: DispatchShadow,
					Manifest:     m,
					ACLOptions:   sampleACLOptions(),
				}); err != nil {
					t.Fatalf("initial RenderBundle: %v", err)
				}
				snapshot = make(map[string]string)
				for _, rel := range []string{
					"compose.yaml",
					"valkey.conf",
					"configs/control-plane.json",
					"configs/bootstrap/platform-policy.json",
					"users.acl",
					".env",
				} {
					raw, err := os.ReadFile(filepath.Join(outDir, filepath.FromSlash(rel)))
					if err != nil {
						t.Fatalf("snapshot %s: %v", rel, err)
					}
					snapshot[rel] = string(raw)
				}
				// Mutate source compose.yaml so any partial write would be detectable.
				if err := os.WriteFile(filepath.Join(repo, "deploy", "staging", "compose.yaml"), []byte("services:\n  chef-server:\n    image: updated-v2\n"), 0o640); err != nil {
					t.Fatalf("update source compose.yaml: %v", err)
				}
			}

			tc.breakACL(t, filepath.Join(repo, "configs", "valkey-acl.json"))

			if _, err := RenderBundle(RenderBundleOptions{
				RepoRoot:     repo,
				OutputDir:    outDir,
				Environment:  EnvStaging,
				Color:        ColorGreen,
				DispatchMode: DispatchLive,
				Manifest:     m,
				ACLOptions:   sampleACLOptions(),
			}); err == nil {
				t.Fatal("expected RenderBundle to fail when valkey-acl.json cannot be read/parsed")
			}

			if tc.freshDest {
				if _, err := os.Stat(outDir); !os.IsNotExist(err) {
					t.Fatalf("expected fresh OutputDir not to be created on failure, stat err=%v", err)
				}
				return
			}
			for rel, want := range snapshot {
				got, err := os.ReadFile(filepath.Join(outDir, filepath.FromSlash(rel)))
				if err != nil {
					t.Fatalf("re-read %s after failed render: %v", rel, err)
				}
				if string(got) != want {
					t.Errorf("%s was modified despite RenderBundle failure", rel)
				}
			}
		})
	}
}

func TestRenderBundlePatchedConfigModesAre0644(t *testing.T) {
	t.Parallel()
	root := repoRootForTest(t)
	outDir := filepath.Join(t.TempDir(), "bundle")
	if _, err := RenderBundle(RenderBundleOptions{
		RepoRoot:     root,
		OutputDir:    outDir,
		Environment:  EnvProduction,
		Color:        ColorBlue,
		DispatchMode: DispatchLive,
		RedisAddr:    "valkey.prod.internal:6379",
		Manifest:     sampleManifest(),
		ACLOptions:   sampleACLOptions(),
	}); err != nil {
		t.Fatalf("RenderBundle: %v", err)
	}
	for _, tc := range []struct {
		rel  string
		want os.FileMode
	}{
		{"configs/control-plane.json", 0o644},
		{"configs/bootstrap/platform-policy.json", 0o644},
		{"configs/canary/chefgroep-status.json", 0o644},
		{"compose.yaml", 0o644},
		{"valkey.conf", 0o644},
		{"users.acl", 0o600},
		{".env", 0o600},
	} {
		info, err := os.Stat(filepath.Join(outDir, filepath.FromSlash(tc.rel)))
		if err != nil {
			t.Fatalf("stat %s: %v", tc.rel, err)
		}
		if info.Mode().Perm() != tc.want {
			t.Errorf("%s mode=%04o, want %04o", tc.rel, info.Mode().Perm(), tc.want)
		}
	}
}

func TestRenderBundleValidatesCanaryPolicyAndProductionRedisAddr(t *testing.T) {
	t.Parallel()
	root := repoRootForTest(t)
	m := sampleManifest()

	t.Run("production rejects empty RedisAddr fail-closed", func(t *testing.T) {
		t.Parallel()
		outDir := filepath.Join(t.TempDir(), "prod-no-redis")
		_, err := RenderBundle(RenderBundleOptions{
			RepoRoot:     root,
			OutputDir:    outDir,
			Environment:  EnvProduction,
			Color:        ColorBlue,
			DispatchMode: DispatchLive,
			Manifest:     m,
		})
		if err == nil || !strings.Contains(err.Error(), "ORCHESTRA_REDIS_ADDR") {
			t.Fatalf("expected ORCHESTRA_REDIS_ADDR error for production, got %v", err)
		}
		if _, statErr := os.Stat(outDir); !os.IsNotExist(statErr) {
			t.Fatalf("expected bundle dir not to be created on fail-closed error, stat err=%v", statErr)
		}
	})

	t.Run("missing canary policy fails closed", func(t *testing.T) {
		t.Parallel()
		_, err := RenderBundle(RenderBundleOptions{
			RepoRoot:     root,
			OutputDir:    filepath.Join(t.TempDir(), "missing-policy"),
			Environment:  EnvStaging,
			CanaryPolicy: "nonexistent.json",
			Manifest:     m,
		})
		if err == nil || !strings.Contains(err.Error(), "configs/canary/nonexistent.json") {
			t.Fatalf("expected missing canary policy error, got %v", err)
		}
	})

	t.Run("invalid canary policy JSON fails LoadCanaryPolicy before writing bundle", func(t *testing.T) {
		t.Parallel()
		repo := makeSyntheticRepoFixture(t)
		badPolicy := filepath.Join(repo, "configs", "canary", "broken.json")
		if err := os.WriteFile(badPolicy, []byte(`{"dispatch_mode":"bogus"}`), 0o600); err != nil {
			t.Fatal(err)
		}
		outDir := filepath.Join(t.TempDir(), "bad-policy-out")
		_, err := RenderBundle(RenderBundleOptions{
			RepoRoot:     repo,
			OutputDir:    outDir,
			Environment:  EnvStaging,
			CanaryPolicy: "broken.json",
			Manifest:     m,
		})
		if err == nil || !strings.Contains(err.Error(), "validate canary policy") {
			t.Fatalf("expected LoadCanaryPolicy validation error, got %v", err)
		}
		if _, statErr := os.Stat(outDir); !os.IsNotExist(statErr) {
			t.Fatalf("expected bundle dir not to be created when policy validation fails, stat err=%v", statErr)
		}
	})

	t.Run("path traversal in CanaryPolicy is rejected", func(t *testing.T) {
		t.Parallel()
		_, err := RenderBundle(RenderBundleOptions{
			RepoRoot:     root,
			OutputDir:    filepath.Join(t.TempDir(), "traversal"),
			Environment:  EnvStaging,
			CanaryPolicy: "../control-plane.json",
			Manifest:     m,
		})
		if err == nil || !strings.Contains(err.Error(), "invalid canary policy filename") {
			t.Fatalf("expected invalid canary policy filename error, got %v", err)
		}
	})
}
