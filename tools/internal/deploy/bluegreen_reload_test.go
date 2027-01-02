package deploy

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBlueGreenReloadHooksSymlinkRollbackDrainAndFourServiceProbes(t *testing.T) {
	t.Parallel()
	const prevRelease = "/opt/chefgroep/orchestra-staging/releases/0.39.0-prev-blue"
	const reloadCmd = "sudo systemctl reload caddy"

	t.Run("cutover invokes reload hook and drains before stopping old stack", func(t *testing.T) {
		t.Parallel()
		runner := &fakeCommandRunner{activeColor: ColorBlue, currentLink: prevRelease}
		prober := &fakeHTTPProber{}
		var events []string
		d := &BlueGreenDeployer{
			Runner:   runner,
			Prober:   prober,
			Verifier: okAttestationVerifier,
			Sleep: func(dur time.Duration) {
				events = append(events, "drain:"+dur.String())
				if len(runner.calls) > 0 && strings.Contains(runner.calls[len(runner.calls)-1], "down") {
					t.Errorf("stopColorStack ran before drain sleep")
				}
			},
		}
		report, err := d.Rollout(context.Background(), RolloutConfig{
			RepoRoot:           repoRootForTest(t),
			Environment:        EnvStaging,
			SSHTarget:          "ubuntu@staging-host",
			LiveProbeURL:       "https://orchestra-staging.chefgroep.online/readyz",
			ProxyReloadCommand: reloadCmd,
			ProxyReloadTimeout: 3 * time.Second,
			DrainDelay:         7 * time.Second,
			Manifest:           sampleManifest(),
			ACLOptions:         sampleACLOptions(),
			ProbeAttempts:      1,
			ProbeInterval:      time.Millisecond,
		})
		if err != nil {
			t.Fatalf("Rollout failed: %v", err)
		}
		if len(report.StandbyProbes) != 5 {
			t.Fatalf("expected 5 standby probes, got %+v", report.StandbyProbes)
		}
		reloadIdx, downIdx := -1, -1
		for i, c := range runner.calls {
			if strings.Contains(c, reloadCmd) {
				reloadIdx = i
			}
			if strings.Contains(c, "orchestra-staging-blue down") {
				downIdx = i
			}
		}
		if reloadIdx < 0 || downIdx < 0 || reloadIdx >= downIdx {
			t.Fatalf("expected reload (%d) before blue down (%d); calls=%v", reloadIdx, downIdx, runner.calls)
		}
		if len(events) != 1 || events[0] != "drain:7s" {
			t.Errorf("expected single 7s drain sleep, got %v", events)
		}
	})

	t.Run("rollback restores current symlink and runs reload hook", func(t *testing.T) {
		t.Parallel()
		runner := &fakeCommandRunner{activeColor: ColorBlue, currentLink: prevRelease}
		prober := &fakeHTTPProber{
			errURLs: map[string]error{"https://orchestra-staging.chefgroep.online/readyz": errors.New("502")},
		}
		d := &BlueGreenDeployer{Runner: runner, Prober: prober, Verifier: okAttestationVerifier, Sleep: func(time.Duration) {}}
		report, err := d.Rollout(context.Background(), RolloutConfig{
			RepoRoot:           repoRootForTest(t),
			Environment:        EnvStaging,
			SSHTarget:          "ubuntu@staging-host",
			LiveProbeURL:       "https://orchestra-staging.chefgroep.online/readyz",
			ProxyReloadCommand: reloadCmd,
			Manifest:           sampleManifest(),
			ACLOptions:         sampleACLOptions(),
			ProbeAttempts:      1,
			ProbeInterval:      time.Millisecond,
		})
		if err == nil || !report.RolledBack {
			t.Fatalf("expected rollback, err=%v report=%+v", err, report)
		}
		var reloadCount int
		var restoredSymlink bool
		for _, c := range runner.calls {
			if strings.Contains(c, reloadCmd) {
				reloadCount++
			}
			if strings.Contains(c, "ln -sfn "+prevRelease+" /opt/chefgroep/orchestra-staging/current") {
				restoredSymlink = true
			}
		}
		if reloadCount != 2 || !restoredSymlink {
			t.Errorf("expected 2 reloads (cutover+rollback, got %d) and restored symlink (%t); calls=%v", reloadCount, restoredSymlink, runner.calls)
		}
	})

	t.Run("reload failure aborts cutover and leaves active stack running", func(t *testing.T) {
		t.Parallel()
		runner := &fakeCommandRunner{activeColor: ColorBlue, currentLink: prevRelease, failOnSubstring: reloadCmd, failErr: errors.New("reload failed")}
		d := &BlueGreenDeployer{Runner: runner, Prober: &fakeHTTPProber{}, Verifier: okAttestationVerifier, Sleep: func(time.Duration) {}}
		_, err := d.Rollout(context.Background(), RolloutConfig{
			RepoRoot:           repoRootForTest(t),
			Environment:        EnvStaging,
			SSHTarget:          "ubuntu@staging-host",
			LiveProbeURL:       "https://orchestra-staging.chefgroep.online/readyz",
			ProxyReloadCommand: reloadCmd,
			Manifest:           sampleManifest(),
			ACLOptions:         sampleACLOptions(),
			ProbeAttempts:      1,
			ProbeInterval:      time.Millisecond,
		})
		if err == nil || !strings.Contains(err.Error(), "reload ingress proxy") {
			t.Fatalf("expected reload error, got %v", err)
		}
		for _, c := range runner.calls {
			if strings.Contains(c, "orchestra-staging-blue down") {
				t.Errorf("must not stop active blue stack when reload fails: %v", runner.calls)
			}
		}
	})
}

func TestBlueGreenFourServiceProbesAndProductionLiveURL(t *testing.T) {
	t.Parallel()
	runnerUnhealthy := &fakeCommandRunner{activeColor: ColorBlue, runnerHealth: "unhealthy"}
	dRunner := &BlueGreenDeployer{Runner: runnerUnhealthy, Prober: &fakeHTTPProber{}, Verifier: okAttestationVerifier, Sleep: func(time.Duration) {}}
	if _, err := dRunner.Rollout(context.Background(), RolloutConfig{
		RepoRoot: repoRootForTest(t), Environment: EnvStaging, SSHTarget: "ubuntu@staging-host",
		ProxyReloadCommand: testProxyReloadCmd, Manifest: sampleManifest(), ACLOptions: sampleACLOptions(), ProbeAttempts: 1, ProbeInterval: time.Millisecond,
	}); err == nil || !strings.Contains(err.Error(), "standby green readiness probe failed") {
		t.Fatalf("expected runner unhealthy probe failure, got %v", err)
	}

	proberBridgeFail := &fakeHTTPProber{responses: map[string]int{"http://127.0.0.1:19001/readyz": http.StatusServiceUnavailable}}
	dBridge := &BlueGreenDeployer{Runner: &fakeCommandRunner{activeColor: ColorBlue}, Prober: proberBridgeFail, Verifier: okAttestationVerifier, Sleep: func(time.Duration) {}}
	if _, err := dBridge.Rollout(context.Background(), RolloutConfig{
		RepoRoot: repoRootForTest(t), Environment: EnvStaging, SSHTarget: "ubuntu@staging-host",
		ProxyReloadCommand: testProxyReloadCmd, Manifest: sampleManifest(), ACLOptions: sampleACLOptions(), ProbeAttempts: 1, ProbeInterval: time.Millisecond,
	}); err == nil || !strings.Contains(err.Error(), "standby green readiness probe failed") {
		t.Fatalf("expected bridge 503 probe failure, got %v", err)
	}

	tmp := t.TempDir()
	stagingPath := filepath.Join(tmp, "staging.json")
	m := sampleManifest()
	if _, err := (&BlueGreenDeployer{Runner: &fakeCommandRunner{activeColor: ColorBlue}, Prober: &fakeHTTPProber{}, Verifier: okAttestationVerifier, Sleep: func(time.Duration) {}}).Rollout(context.Background(), RolloutConfig{
		RepoRoot: repoRootForTest(t), Environment: EnvStaging, SSHTarget: "ubuntu@staging-host",
		ProxyReloadCommand: testProxyReloadCmd, Manifest: m, ACLOptions: sampleACLOptions(), OutputReportPath: stagingPath, ProbeAttempts: 1, ProbeInterval: time.Millisecond,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := (&BlueGreenDeployer{Verifier: okAttestationVerifier}).Rollout(context.Background(), RolloutConfig{
		RepoRoot: repoRootForTest(t), Environment: EnvProduction, DispatchMode: DispatchActive,
		RedisAddr: "valkey.prod.internal:6379", SSHTarget: "ubuntu@prod-host", ProxyReloadCommand: testProxyReloadCmd,
		Manifest: m, ACLOptions: sampleACLOptions(), StagingReportPath: stagingPath,
	}); err == nil || !strings.Contains(err.Error(), "live probe URL is required") {
		t.Fatalf("expected production LiveProbeURL requirement error, got %v", err)
	}
}
