package deploy

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"go.yaml.in/yaml/v3"
)

type inspectingCommandRunner struct {
	activeColor     string
	currentLink     string
	calls           []string
	capturedACL     string
	capturedDotEnv  string
	onProxyReload   func()
	proxyReloadRuns int
}

func (r *inspectingCommandRunner) Run(_ context.Context, name string, args ...string) (string, error) {
	line := name + " " + strings.Join(args, " ")
	r.calls = append(r.calls, line)
	if name == "scp" && len(args) >= 3 {
		localBundle := strings.TrimSuffix(args[len(args)-2], "/.")
		if raw, err := os.ReadFile(filepath.Join(localBundle, "users.acl")); err == nil {
			r.capturedACL = string(raw)
		}
		if raw, err := os.ReadFile(filepath.Join(localBundle, ".env")); err == nil {
			r.capturedDotEnv = string(raw)
		}
		return "ok", nil
	}
	if strings.Contains(line, activeColorStateFile) && strings.Contains(line, "cat ") {
		return r.activeColor, nil
	}
	if strings.Contains(line, "readlink ") {
		return r.currentLink, nil
	}
	if strings.Contains(line, "ps -q chef-runner") {
		return "healthy", nil
	}
	if strings.Contains(line, "reload") {
		r.proxyReloadRuns++
		if r.onProxyReload != nil {
			r.onProxyReload()
		}
	}
	return "ok", nil
}

type hostPortRoutingTransport struct {
	routes map[string]*url.URL
	base   http.RoundTripper
}

func (t *hostPortRoutingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	target, ok := t.routes[req.URL.Host]
	if !ok {
		return nil, fmt.Errorf("unexpected probe host %q", req.URL.Host)
	}
	cloned := req.Clone(req.Context())
	cloned.URL.Scheme = target.Scheme
	cloned.URL.Host = target.Host
	cloned.Host = target.Host
	return t.base.RoundTrip(cloned)
}

func newReadyzServer(t *testing.T, id observability.DeploymentIdentity) *httptest.Server {
	t.Helper()
	h, err := observability.NewHealth([]string{"control", "node", "telemetry"}, []observability.Check{
		{Name: "planes", Func: func(context.Context) error { return nil }},
	})
	if err != nil {
		t.Fatalf("NewHealth: %v", err)
	}
	h.WithDeploymentIdentity(id)
	mux := http.NewServeMux()
	mux.HandleFunc("/readyz", h.Ready)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("parse url %q: %v", raw, err)
	}
	return u
}

func TestBlueGreenRolloutEndToEndCutoverWithRealHTTPProberAndHealth(t *testing.T) {
	t.Parallel()
	m := sampleManifest()
	standbyServer := newReadyzServer(t, observability.DeploymentIdentity{
		Color:     ColorGreen,
		Version:   m.Version,
		TargetSHA: m.TargetSHA,
	})
	standbyRelay := newReadyzServer(t, observability.DeploymentIdentity{})
	standbyBridge := newReadyzServer(t, observability.DeploymentIdentity{})

	var liveSwitched atomic.Bool
	liveSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !liveSwitched.Load() {
			oldHealth, _ := observability.NewHealth([]string{"control"}, nil)
			oldHealth.WithDeploymentIdentity(observability.DeploymentIdentity{
				Color:     ColorBlue,
				Version:   "0.39.0",
				TargetSHA: strings.Repeat("1", 40),
			})
			oldHealth.Ready(w, r)
			return
		}
		newHealth, _ := observability.NewHealth([]string{"control"}, nil)
		newHealth.WithDeploymentIdentity(observability.DeploymentIdentity{
			Color:     ColorGreen,
			Version:   m.Version,
			TargetSHA: m.TargetSHA,
		})
		newHealth.Ready(w, r)
	}))
	t.Cleanup(liveSrv.Close)

	runner := &inspectingCommandRunner{
		activeColor:   ColorBlue,
		currentLink:   "/opt/chefgroep/orchestra-staging/releases/0.39.0-prev-blue",
		onProxyReload: func() { liveSwitched.Store(true) },
	}
	transport := &hostPortRoutingTransport{
		routes: map[string]*url.URL{
			"127.0.0.1:18801": mustParseURL(t, standbyServer.URL),
			"127.0.0.1:18901": mustParseURL(t, standbyRelay.URL),
			"127.0.0.1:19001": mustParseURL(t, standbyBridge.URL),
			"127.0.0.1:19101": mustParseURL(t, standbyBridge.URL),
			"127.0.0.1:18799": mustParseURL(t, liveSrv.URL),
		},
		base: http.DefaultTransport,
	}
	deployer := &BlueGreenDeployer{
		Runner:   runner,
		Prober:   DefaultHTTPProber{Client: &http.Client{Transport: transport, Timeout: 2 * time.Second}},
		Verifier: okAttestationVerifier,
		Sleep:    func(time.Duration) {},
		Stderr:   &bytes.Buffer{},
	}

	reportPath := filepath.Join(t.TempDir(), "staging-e2e.json")
	report, err := deployer.Rollout(context.Background(), RolloutConfig{
		RepoRoot:           repoRootForTest(t),
		Environment:        EnvStaging,
		DispatchMode:       DispatchShadow,
		SSHTarget:          "ubuntu@staging-host",
		ProbeHost:          "http://127.0.0.1",
		LiveProbeURL:       "http://127.0.0.1:18799/readyz",
		ProxyReloadCommand: "sudo systemctl reload caddy",
		Manifest:           m,
		ACLOptions:         sampleACLOptions(),
		OutputReportPath:   reportPath,
		ProbeAttempts:      2,
		ProbeInterval:      time.Millisecond,
	})
	if err != nil {
		t.Fatalf("end-to-end rollout failed: %v", err)
	}
	if err := ValidateRenderedValkeyACL(runner.capturedACL); err != nil {
		t.Fatalf("synced users.acl failed strict validation: %v", err)
	}
	if !strings.Contains(runner.capturedDotEnv, "ORCHESTRA_TARGET_SHA="+m.TargetSHA) {
		t.Errorf("synced .env missing ORCHESTRA_TARGET_SHA:\n%s", runner.capturedDotEnv)
	}
	if runner.proxyReloadRuns != 1 {
		t.Errorf("proxy reload runs=%d, want 1", runner.proxyReloadRuns)
	}
	if len(report.PostCutoverProbes) != 1 || report.PostCutoverProbes[0].VerifiedColor != ColorGreen || report.PostCutoverProbes[0].VerifiedTargetSHA != m.TargetSHA {
		t.Fatalf("unexpected post-cutover verified identity: %+v", report.PostCutoverProbes)
	}
	if err := VerifyStagingReportForPromotion(reportPath, m); err != nil {
		t.Fatalf("VerifyStagingReportForPromotion failed on end-to-end report: %v", err)
	}
}

func TestBlueGreenRolloutEndToEndRejectsACLPlaceholdersAndBlankReload(t *testing.T) {
	t.Parallel()
	m := sampleManifest()

	t.Run("missing ACL hashes fails closed before SSH", func(t *testing.T) {
		t.Parallel()
		runner := &inspectingCommandRunner{activeColor: ColorBlue}
		d := &BlueGreenDeployer{Runner: runner, Verifier: okAttestationVerifier, Sleep: func(time.Duration) {}}
		_, err := d.Rollout(context.Background(), RolloutConfig{
			RepoRoot:           repoRootForTest(t),
			Environment:        EnvStaging,
			SSHTarget:          "ubuntu@staging-host",
			ProxyReloadCommand: "sudo systemctl reload caddy",
			Manifest:           m,
		})
		if err == nil || !strings.Contains(err.Error(), "password hash is required") {
			t.Fatalf("expected missing ACL hash error, got %v", err)
		}
		if len(runner.calls) != 0 {
			t.Errorf("must not run SSH when ACL hashes are missing: %v", runner.calls)
		}
	})

	t.Run("AllowPlaceholders rejected for live rollout", func(t *testing.T) {
		t.Parallel()
		runner := &inspectingCommandRunner{activeColor: ColorBlue}
		d := &BlueGreenDeployer{Runner: runner, Verifier: okAttestationVerifier, Sleep: func(time.Duration) {}}
		_, err := d.Rollout(context.Background(), RolloutConfig{
			RepoRoot:           repoRootForTest(t),
			Environment:        EnvStaging,
			SSHTarget:          "ubuntu@staging-host",
			ProxyReloadCommand: "sudo systemctl reload caddy",
			Manifest:           m,
			ACLOptions:         ValkeyACLOptions{AllowPlaceholders: true},
		})
		if err == nil || !strings.Contains(err.Error(), "placeholders are not permitted") {
			t.Fatalf("expected placeholder rejection error, got %v", err)
		}
		if len(runner.calls) != 0 {
			t.Errorf("must not run SSH when AllowPlaceholders is set: %v", runner.calls)
		}
	})

	t.Run("blank ProxyReloadCommand rejected before SSH and inside runProxyReload", func(t *testing.T) {
		t.Parallel()
		runner := &inspectingCommandRunner{activeColor: ColorBlue}
		d := &BlueGreenDeployer{Runner: runner, Verifier: okAttestationVerifier, Sleep: func(time.Duration) {}}
		_, err := d.Rollout(context.Background(), RolloutConfig{
			RepoRoot:    repoRootForTest(t),
			Environment: EnvStaging,
			SSHTarget:   "ubuntu@staging-host",
			Manifest:    m,
			ACLOptions:  sampleACLOptions(),
		})
		if err == nil || !strings.Contains(err.Error(), "proxy reload command") {
			t.Fatalf("expected blank ProxyReloadCommand error, got %v", err)
		}
		if len(runner.calls) != 0 {
			t.Errorf("must not run SSH when ProxyReloadCommand is blank: %v", runner.calls)
		}
		if err := d.runProxyReload(context.Background(), "ubuntu@staging-host", "   ", time.Second); err == nil {
			t.Fatal("runProxyReload must return error when reloadCmd is blank")
		}
	})
}

func TestBlueGreenRolloutEndToEndStaleIdentityRollsBackAndKeepsActiveRunning(t *testing.T) {
	t.Parallel()
	m := sampleManifest()
	cases := []struct {
		name     string
		liveID   observability.DeploymentIdentity
		wantHint string
	}{
		{
			name: "HTTP 200 with stale active color",
			liveID: observability.DeploymentIdentity{
				Color:     ColorBlue,
				Version:   m.Version,
				TargetSHA: m.TargetSHA,
			},
			wantHint: "automatically rolled back upstream to blue",
		},
		{
			name: "HTTP 200 with stale target SHA",
			liveID: observability.DeploymentIdentity{
				Color:     ColorGreen,
				Version:   m.Version,
				TargetSHA: strings.Repeat("0", 40),
			},
			wantHint: "automatically rolled back upstream to blue",
		},
		{
			name: "HTTP 200 with mismatched version",
			liveID: observability.DeploymentIdentity{
				Color:     ColorGreen,
				Version:   "0.39.0-stale",
				TargetSHA: m.TargetSHA,
			},
			wantHint: "automatically rolled back upstream to blue",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			standbyServer := newReadyzServer(t, observability.DeploymentIdentity{
				Color:     ColorGreen,
				Version:   m.Version,
				TargetSHA: m.TargetSHA,
			})
			standbyRelay := newReadyzServer(t, observability.DeploymentIdentity{})
			standbyBridge := newReadyzServer(t, observability.DeploymentIdentity{})
			staleLive := newReadyzServer(t, tc.liveID)

			runner := &inspectingCommandRunner{
				activeColor: ColorBlue,
				currentLink: "/opt/chefgroep/orchestra-staging/releases/0.39.0-prev-blue",
			}
			transport := &hostPortRoutingTransport{
				routes: map[string]*url.URL{
					"127.0.0.1:18801": mustParseURL(t, standbyServer.URL),
					"127.0.0.1:18901": mustParseURL(t, standbyRelay.URL),
					"127.0.0.1:19001": mustParseURL(t, standbyBridge.URL),
					"127.0.0.1:19101": mustParseURL(t, standbyBridge.URL),
					"127.0.0.1:18799": mustParseURL(t, staleLive.URL),
				},
				base: http.DefaultTransport,
			}
			d := &BlueGreenDeployer{
				Runner:   runner,
				Prober:   DefaultHTTPProber{Client: &http.Client{Transport: transport, Timeout: 2 * time.Second}},
				Verifier: okAttestationVerifier,
				Sleep:    func(time.Duration) {},
				Stderr:   &bytes.Buffer{},
			}
			report, err := d.Rollout(context.Background(), RolloutConfig{
				RepoRoot:           repoRootForTest(t),
				Environment:        EnvStaging,
				SSHTarget:          "ubuntu@staging-host",
				LiveProbeURL:       "http://127.0.0.1:18799/readyz",
				ProxyReloadCommand: "sudo systemctl reload caddy",
				Manifest:           m,
				ACLOptions:         sampleACLOptions(),
				ProbeAttempts:      1,
				ProbeInterval:      time.Millisecond,
			})
			if err == nil || !strings.Contains(err.Error(), tc.wantHint) {
				t.Fatalf("Rollout err=%v, want containing %q", err, tc.wantHint)
			}
			if !report.RolledBack || report.ActiveColor != ColorBlue || report.ZeroDowntimeCutover {
				t.Errorf("unexpected rollback report: %+v", report)
			}
			if runner.proxyReloadRuns != 2 {
				t.Errorf("expected 2 proxy reloads (cutover + rollback), got %d", runner.proxyReloadRuns)
			}
			for _, call := range runner.calls {
				if strings.Contains(call, "orchestra-staging-blue down") {
					t.Errorf("active blue stack must never be stopped after stale-identity rollback: %v", runner.calls)
				}
			}
		})
	}
}

func TestComposeManifestHardeningAndAuthInvariants(t *testing.T) {
	t.Parallel()
	root := repoRootForTest(t)
	envs := []struct {
		rel       string
		secretDir string
	}{
		{"deploy/production/compose.yaml", "/opt/chefgroep/orchestra-production/secrets"},
		{"deploy/staging/compose.yaml", "/opt/chefgroep/orchestra-staging/secrets"},
		{"deploy/orchestra-dev/compose.yaml", "/opt/chefgroep/orchestra-dev/secrets"},
	}

	for _, env := range envs {
		t.Run(env.rel, func(t *testing.T) {
			t.Parallel()
			raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(env.rel)))
			if err != nil {
				t.Fatalf("read %s: %v", env.rel, err)
			}
			var doc map[string]any
			if err := yaml.Unmarshal(raw, &doc); err != nil {
				t.Fatalf("unmarshal %s: %v", env.rel, err)
			}
			services, _ := doc["services"].(map[string]any)

			server, _ := services["chef-server"].(map[string]any)
			serverEnv, _ := server["environment"].(map[string]any)
			for _, key := range []string{"ORCHESTRA_COLOR", "ORCHESTRA_VERSION", "ORCHESTRA_TARGET_SHA"} {
				if _, ok := serverEnv[key]; !ok {
					t.Errorf("%s chef-server missing environment %s", env.rel, key)
				}
			}

			runner, _ := services["chef-runner"].(map[string]any)
			runnerEnv, _ := runner["environment"].(map[string]any)
			if runnerEnv["CHEF_RUNNER_WORKSPACE_ROOT"] != "/var/lib/chef-runner/workspaces" {
				t.Errorf("%s chef-runner CHEF_RUNNER_WORKSPACE_ROOT=%v", env.rel, runnerEnv["CHEF_RUNNER_WORKSPACE_ROOT"])
			}
			if !yamlListContains(runner["tmpfs"], "/tmp") {
				t.Errorf("%s chef-runner missing /tmp tmpfs mount: %v", env.rel, runner["tmpfs"])
			}
			if !yamlListContains(runner["volumes"], "runner-workspaces:/var/lib/chef-runner/workspaces") {
				t.Errorf("%s chef-runner missing writable workspace volume mount: %v", env.rel, runner["volumes"])
			}
			hc, _ := runner["healthcheck"].(map[string]any)
			hcText := fmt.Sprint(hc["test"])
			if strings.Contains(hcText, "chef-server") {
				t.Errorf("%s chef-runner healthcheck must probe itself, not chef-server: %s", env.rel, hcText)
			}
			if !strings.Contains(hcText, "chef-runner") {
				t.Errorf("%s chef-runner healthcheck missing self-check command: %s", env.rel, hcText)
			}

			bridge, _ := services["chef-bridge"].(map[string]any)
			if !yamlListContains(bridge["env_file"], env.secretDir+"/bridge.env") {
				t.Errorf("%s chef-bridge missing env_file %s/bridge.env: %v", env.rel, env.secretDir, bridge["env_file"])
			}

			otlpGw, _ := services["chef-otlp-gateway"].(map[string]any)
			if !yamlListContains(otlpGw["env_file"], env.secretDir+"/otlp-gateway.env") {
				t.Errorf("%s chef-otlp-gateway missing env_file %s/otlp-gateway.env: %v", env.rel, env.secretDir, otlpGw["env_file"])
			}
			if !yamlListContains(otlpGw["volumes"], "otlp-gateway-spillover:/var/lib/chef-otlp-gateway/spillover") {
				t.Errorf("%s chef-otlp-gateway missing spillover volume mount: %v", env.rel, otlpGw["volumes"])
			}

			text := string(raw)
			for _, hardening := range []string{"read_only: true", "cap_drop: [ALL]", "no-new-privileges:true"} {
				if !strings.Contains(text, hardening) {
					t.Errorf("%s missing hardening directive %q", env.rel, hardening)
				}
			}
		})
	}
}

func yamlListContains(raw any, substr string) bool {
	list, ok := raw.([]any)
	if !ok {
		return false
	}
	for _, item := range list {
		if strings.Contains(fmt.Sprint(item), substr) {
			return true
		}
	}
	return false
}
