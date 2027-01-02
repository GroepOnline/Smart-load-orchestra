package deploy

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

func TestValidateDispatchModeUsesDomainEnum(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		input string
		want  string
	}{
		{input: "shadow", want: string(domain.DispatchShadow)},
		{input: "canary", want: string(domain.DispatchCanary)},
		{input: "live", want: string(domain.DispatchLive)},
		{input: "  CANARY ", want: string(domain.DispatchCanary)},
		{input: "LIVE", want: string(domain.DispatchLive)},
	} {
		got, err := ValidateDispatchMode(tc.input)
		if err != nil {
			t.Fatalf("ValidateDispatchMode(%q) unexpected error: %v", tc.input, err)
		}
		if got != tc.want {
			t.Errorf("ValidateDispatchMode(%q) = %q, want %q", tc.input, got, tc.want)
		}
	}

	for _, invalid := range []string{"", "active", "ACTIVE", "prod", "bogus"} {
		if _, err := ValidateDispatchMode(invalid); err == nil || !strings.Contains(err.Error(), "shadow, canary, or live") {
			t.Errorf("ValidateDispatchMode(%q) = %v, want error listing shadow, canary, or live", invalid, err)
		}
	}
}

func TestProfileForEnvironmentDefaultDispatchModes(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		env  string
		want string
	}{
		{env: EnvDev, want: DispatchShadow},
		{env: EnvStaging, want: DispatchShadow},
		{env: EnvProduction, want: DispatchLive},
	} {
		profile, err := ProfileForEnvironment(tc.env)
		if err != nil {
			t.Fatalf("ProfileForEnvironment(%q): %v", tc.env, err)
		}
		if profile.DefaultDispatch != tc.want {
			t.Errorf("ProfileForEnvironment(%q).DefaultDispatch = %q, want %q", tc.env, profile.DefaultDispatch, tc.want)
		}
	}
}

func TestRenderProductionBundlePassesRuntimeValidators(t *testing.T) {
	t.Parallel()
	root := repoRootForTest(t)
	m := sampleManifest()

	for _, tc := range []struct {
		name     string
		override string
		wantMode domain.DispatchMode
	}{
		{name: "default live", override: "", wantMode: domain.DispatchLive},
		{name: "explicit live", override: DispatchLive, wantMode: domain.DispatchLive},
		{name: "explicit canary", override: DispatchCanary, wantMode: domain.DispatchCanary},
		{name: "explicit shadow", override: DispatchShadow, wantMode: domain.DispatchShadow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			outDir := filepath.Join(t.TempDir(), "prod")
			if _, err := RenderBundle(RenderBundleOptions{
				RepoRoot:     root,
				OutputDir:    outDir,
				Environment:  EnvProduction,
				Color:        ColorBlue,
				DispatchMode: tc.override,
				RedisAddr:    "valkey.prod.internal:6379",
				Manifest:     m,
				ACLOptions:   sampleACLOptions(),
			}); err != nil {
				t.Fatalf("RenderBundle(%s): %v", tc.name, err)
			}

			polRaw, err := os.ReadFile(filepath.Join(outDir, "configs", "bootstrap", "platform-policy.json"))
			if err != nil {
				t.Fatalf("read platform-policy.json: %v", err)
			}
			var policy domain.PlatformPolicy
			if err := json.Unmarshal(polRaw, &policy); err != nil {
				t.Fatalf("unmarshal platform-policy.json: %v", err)
			}
			if policy.DispatchMode != tc.wantMode {
				t.Fatalf("platform-policy.json dispatch_mode=%q, want %q", policy.DispatchMode, tc.wantMode)
			}
			if err := policy.Validate(); err != nil {
				t.Fatalf("domain.PlatformPolicy.Validate failed: %v", err)
			}

			cpRaw, err := os.ReadFile(filepath.Join(outDir, "configs", "control-plane.json"))
			if err != nil {
				t.Fatalf("read control-plane.json: %v", err)
			}
			var cp struct {
				DefaultPageLimit    int    `json:"default_page_limit"`
				MaxPageLimit        int    `json:"max_page_limit"`
				EventShardCount     int    `json:"event_shard_count"`
				DefaultDispatchMode string `json:"default_dispatch_mode"`
				DefaultDedupePolicy string `json:"default_dedupe_policy"`
			}
			if err := json.Unmarshal(cpRaw, &cp); err != nil {
				t.Fatalf("unmarshal control-plane.json: %v", err)
			}
			if domain.DispatchMode(cp.DefaultDispatchMode) != tc.wantMode {
				t.Fatalf("control-plane.json default_dispatch_mode=%q, want %q", cp.DefaultDispatchMode, tc.wantMode)
			}

			cfg := baselineControlConfig(domain.DispatchMode(cp.DefaultDispatchMode), domain.DedupePolicy(cp.DefaultDedupePolicy))
			cfg.DefaultPageLimit = cp.DefaultPageLimit
			cfg.MaxPageLimit = cp.MaxPageLimit
			cfg.EventShardCount = cp.EventShardCount
			_, err = control.NewService(cfg, control.Dependencies{})
			if err == nil {
				t.Fatal("expected control.NewService with empty deps to fail in deps.validate after cfg.validate")
			}
			if strings.Contains(err.Error(), "DefaultDispatchMode") || strings.Contains(err.Error(), "DefaultDedupePolicy") {
				t.Fatalf("rendered control-plane.json failed control.Config.validate: %v", err)
			}
			invalidCfg := cfg
			invalidCfg.DefaultDispatchMode = domain.DispatchMode("active")
			if _, err := control.NewService(invalidCfg, control.Dependencies{}); err == nil || !strings.Contains(err.Error(), `invalid DefaultDispatchMode "active"`) {
				t.Fatalf("expected control.Config.validate to reject active, got %v", err)
			}
		})
	}
}

func TestRenderBundleRejectsInvalidDispatchModeAndInvalidPolicyBeforeWriting(t *testing.T) {
	t.Parallel()
	root := repoRootForTest(t)
	m := sampleManifest()

	t.Run("rejects legacy active dispatch mode fail-closed", func(t *testing.T) {
		t.Parallel()
		outDir := filepath.Join(t.TempDir(), "prod-active")
		_, err := RenderBundle(RenderBundleOptions{
			RepoRoot:     root,
			OutputDir:    outDir,
			Environment:  EnvProduction,
			Color:        ColorBlue,
			DispatchMode: "active",
			RedisAddr:    "valkey.prod.internal:6379",
			Manifest:     m,
			ACLOptions:   sampleACLOptions(),
		})
		if err == nil || !strings.Contains(err.Error(), "shadow, canary, or live") {
			t.Fatalf("expected invalid dispatch mode error, got %v", err)
		}
		if _, statErr := os.Stat(outDir); !os.IsNotExist(statErr) {
			t.Fatalf("expected bundle dir not to be created on invalid dispatch mode, stat err=%v", statErr)
		}
	})

	t.Run("rejects invalid platform-policy.json before writing bundle", func(t *testing.T) {
		t.Parallel()
		repo := makeSyntheticRepoFixture(t)
		badPolicy := filepath.Join(repo, "configs", "bootstrap", "platform-policy.json")
		if err := os.WriteFile(badPolicy, []byte(`{"dispatch_mode":"shadow"}`+"\n"), 0o640); err != nil {
			t.Fatalf("write invalid platform-policy.json: %v", err)
		}
		outDir := filepath.Join(t.TempDir(), "bad-policy-bundle")
		_, err := RenderBundle(RenderBundleOptions{
			RepoRoot:     repo,
			OutputDir:    outDir,
			Environment:  EnvStaging,
			Color:        ColorBlue,
			DispatchMode: DispatchShadow,
			Manifest:     m,
			ACLOptions:   sampleACLOptions(),
		})
		if err == nil || !strings.Contains(err.Error(), "validate rendered platform-policy.json") {
			t.Fatalf("expected render-time PlatformPolicy.Validate error, got %v", err)
		}
		if _, statErr := os.Stat(outDir); !os.IsNotExist(statErr) {
			t.Fatalf("expected bundle dir not to be created when platform-policy validation fails, stat err=%v", statErr)
		}
	})
}

func TestVerifyReportsValidateDispatchMode(t *testing.T) {
	t.Parallel()
	m := sampleManifest()
	tmp := t.TempDir()

	for _, mode := range []string{DispatchShadow, DispatchCanary, DispatchLive} {
		p := filepath.Join(tmp, "prod-"+mode+".json")
		if err := writeJSONFile(p, validProductionReportFixture(m, mode)); err != nil {
			t.Fatal(err)
		}
		if err := VerifyProductionReport(p, m); err != nil {
			t.Errorf("VerifyProductionReport rejected valid dispatch_mode=%q: %v", mode, err)
		}
	}

	for _, bad := range []string{"", "active", "LIVE", " live ", "unknown"} {
		p := filepath.Join(tmp, "prod-bad-"+strings.TrimSpace(bad)+".json")
		if err := writeJSONFile(p, validProductionReportFixture(m, bad)); err != nil {
			t.Fatal(err)
		}
		if err := VerifyProductionReport(p, m); err == nil || !strings.Contains(err.Error(), "invalid dispatch_mode") {
			t.Errorf("VerifyProductionReport(%q) = %v, want invalid dispatch_mode error", bad, err)
		}

		staging := validStagingReportFixture(m, ColorBlue, ColorGreen, "http://127.0.0.1:18799/readyz")
		staging.DispatchMode = bad
		sp := filepath.Join(tmp, "staging-bad-"+strings.TrimSpace(bad)+".json")
		if err := writeJSONFile(sp, staging); err != nil {
			t.Fatal(err)
		}
		if err := VerifyStagingReportForPromotion(sp, m); err == nil || !strings.Contains(err.Error(), "invalid dispatch_mode") {
			t.Errorf("VerifyStagingReportForPromotion(%q) = %v, want invalid dispatch_mode error", bad, err)
		}
	}
}

func baselineControlConfig(mode domain.DispatchMode, dedupe domain.DedupePolicy) control.Config {
	return control.Config{
		Planes:                     []string{domain.Control},
		SchemaCount:                22,
		IdemInflightTTL:            30 * time.Second,
		IdemDoneTTL:                24 * time.Hour,
		MutationJournalTTL:         48 * time.Hour,
		DefaultPageLimit:           20,
		MaxPageLimit:               100,
		EventShardCount:            16,
		DefaultDispatchMode:        mode,
		DefaultDedupePolicy:        dedupe,
		JobCancellationMaxAttempts: 3,
		ApprovalPolicy:             control.ApprovalPolicy{ReviewerScopes: []string{"control:approve"}},
		ILBPolicy: ilb.PolicyConfig{
			EWMADecay:         0.85,
			PeakDecay:         0.95,
			UCB1Mu:            0.5,
			DiscountGamma:     0.95,
			Weights:           ilb.Weights{Fit: 1, Load: 1, Pressure: 1, Latency: 1, Health: 1, Cost: 1},
			MaxErrorStreak:    3,
			FitSaturation:     2,
			MinEstimatedUnits: 1,
		},
	}
}
