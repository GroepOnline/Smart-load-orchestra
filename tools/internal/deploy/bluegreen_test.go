package deploy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/release"
)

type fakeCommandRunner struct {
	activeColor     string
	currentLink     string
	runnerHealth    string
	calls           []string
	failOnSubstring string
	failErr         error
}

func (f *fakeCommandRunner) Run(_ context.Context, name string, args ...string) (string, error) {
	line := name + " " + strings.Join(args, " ")
	f.calls = append(f.calls, line)
	if f.failOnSubstring != "" && strings.Contains(line, f.failOnSubstring) {
		return "ssh failed", f.failErr
	}
	if strings.Contains(line, activeColorStateFile) && strings.Contains(line, "cat ") {
		return f.activeColor, nil
	}
	if strings.Contains(line, "readlink ") {
		return f.currentLink, nil
	}
	if strings.Contains(line, "ps -q chef-runner") {
		if f.runnerHealth != "" {
			return f.runnerHealth, nil
		}
		return "healthy", nil
	}
	return "ok", nil
}

const testProxyReloadCmd = "sudo systemctl reload caddy"

type fakeHTTPProber struct {
	responses   map[string]int
	bodies      map[string][]byte
	defaultBody []byte
	errURLs     map[string]error
	called      []string
}

func readyzBodyFor(color string, m ImageManifest) []byte {
	return []byte(`{"status":"ok","color":"` + color + `","version":"` + m.Version + `","target_sha":"` + m.TargetSHA + `"}`)
}

func (p *fakeHTTPProber) Get(_ context.Context, targetURL string) (int, error) {
	p.called = append(p.called, targetURL)
	if err, ok := p.errURLs[targetURL]; ok {
		return 0, err
	}
	if code, ok := p.responses[targetURL]; ok {
		return code, nil
	}
	return http.StatusOK, nil
}

func (p *fakeHTTPProber) GetBody(ctx context.Context, targetURL string) (int, []byte, error) {
	code, err := p.Get(ctx, targetURL)
	if err != nil {
		return code, nil, err
	}
	if body, ok := p.bodies[targetURL]; ok {
		return code, body, nil
	}
	if len(p.defaultBody) > 0 {
		return code, p.defaultBody, nil
	}
	return code, readyzBodyFor(ColorGreen, sampleManifest()), nil
}

func okAttestationVerifier(_ context.Context, _ release.AttestationConfig, _ io.Writer) int {
	return 0
}

func TestBlueGreenRolloutZeroDowntimeCutover(t *testing.T) {
	t.Parallel()
	runner := &fakeCommandRunner{activeColor: ColorBlue}
	prober := &fakeHTTPProber{responses: map[string]int{}}
	deployer := &BlueGreenDeployer{
		Runner:   runner,
		Prober:   prober,
		Verifier: okAttestationVerifier,
		Sleep:    func(time.Duration) {},
		Stderr:   &bytes.Buffer{},
	}

	reportPath := filepath.Join(t.TempDir(), "staging-verification.json")
	summaryPath := filepath.Join(t.TempDir(), "summary.md")
	report, err := deployer.Rollout(context.Background(), RolloutConfig{
		RepoRoot:           repoRootForTest(t),
		Environment:        EnvStaging,
		DispatchMode:       DispatchShadow,
		SSHTarget:          "ubuntu@staging-host",
		ProbeHost:          "http://127.0.0.1",
		LiveProbeURL:       "http://127.0.0.1:18799/readyz",
		ProxyReloadCommand: testProxyReloadCmd,
		Manifest:           sampleManifest(),
		ACLOptions:         sampleACLOptions(),
		OutputReportPath:   reportPath,
		SummaryPath:        summaryPath,
		ProbeAttempts:      2,
		ProbeInterval:      time.Millisecond,
	})
	if err != nil {
		t.Fatalf("Rollout failed: %v", err)
	}
	if report.PreviousColor != ColorBlue || report.ActiveColor != ColorGreen {
		t.Errorf("colors: prev=%s active=%s, want blue->green", report.PreviousColor, report.ActiveColor)
	}
	if !report.ZeroDowntimeCutover || report.RolledBack || !report.AttestationsChecked {
		t.Errorf("unexpected report flags: %+v", report)
	}
	if len(prober.called) != 4 {
		t.Errorf("expected 4 HTTP probes (server, relay, bridge standby + live cutover), got %v", prober.called)
	}
	if len(report.StandbyProbes) != 4 {
		t.Errorf("expected 4 standby probes (server, relay, bridge, runner), got %+v", report.StandbyProbes)
	}
	summaryRaw, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatalf("read summary: %v", err)
	}
	if !strings.Contains(string(summaryRaw), "ghcr.io/groeponline/chef-bridge@") {
		t.Errorf("summary missing pinned chef-bridge digest:\n%s", string(summaryRaw))
	}
}

func TestBlueGreenRolloutStandbyProbeFailureLeavesActiveUntouched(t *testing.T) {
	t.Parallel()
	runner := &fakeCommandRunner{activeColor: ColorBlue}
	prober := &fakeHTTPProber{
		responses: map[string]int{
			"http://127.0.0.1:18801/readyz": http.StatusServiceUnavailable,
		},
	}
	deployer := &BlueGreenDeployer{
		Runner:   runner,
		Prober:   prober,
		Verifier: okAttestationVerifier,
		Sleep:    func(time.Duration) {},
		Stderr:   &bytes.Buffer{},
	}

	report, err := deployer.Rollout(context.Background(), RolloutConfig{
		RepoRoot:           repoRootForTest(t),
		Environment:        EnvStaging,
		SSHTarget:          "ubuntu@staging-host",
		ProxyReloadCommand: testProxyReloadCmd,
		Manifest:           sampleManifest(),
		ACLOptions:         sampleACLOptions(),
		ProbeAttempts:      2,
		ProbeInterval:      time.Millisecond,
	})
	if err == nil || !strings.Contains(err.Error(), "standby green readiness probe failed") {
		t.Fatalf("expected standby readiness error, got %v", err)
	}
	if report.ActiveColor != ColorBlue || report.ZeroDowntimeCutover {
		t.Errorf("active color should remain blue with zero-downtime=false, got %+v", report)
	}
	for _, c := range runner.calls {
		if strings.Contains(c, upstreamTargetFile) {
			t.Errorf("upstream traffic must not be switched when standby probe fails; saw %q", c)
		}
	}
}

func TestBlueGreenRolloutPostCutoverFailureTriggersAutomaticRollback(t *testing.T) {
	t.Parallel()
	runner := &fakeCommandRunner{activeColor: ColorBlue}
	prober := &fakeHTTPProber{
		responses: map[string]int{
			"http://127.0.0.1:18801/readyz": http.StatusOK,
			"http://127.0.0.1:18901/readyz": http.StatusOK,
		},
		errURLs: map[string]error{
			"http://127.0.0.1:18799/readyz": errors.New("connection refused"),
		},
	}
	deployer := &BlueGreenDeployer{
		Runner:   runner,
		Prober:   prober,
		Verifier: okAttestationVerifier,
		Sleep:    func(time.Duration) {},
		Stderr:   &bytes.Buffer{},
	}

	report, err := deployer.Rollout(context.Background(), RolloutConfig{
		RepoRoot:           repoRootForTest(t),
		Environment:        EnvStaging,
		SSHTarget:          "ubuntu@staging-host",
		LiveProbeURL:       "http://127.0.0.1:18799/readyz",
		ProxyReloadCommand: testProxyReloadCmd,
		Manifest:           sampleManifest(),
		ACLOptions:         sampleACLOptions(),
		ProbeAttempts:      2,
		ProbeInterval:      time.Millisecond,
	})
	if err == nil || !strings.Contains(err.Error(), "automatically rolled back upstream to blue") {
		t.Fatalf("expected automatic rollback error, got %v", err)
	}
	if !report.RolledBack || report.ActiveColor != ColorBlue {
		t.Errorf("expected RolledBack=true and ActiveColor=blue, got %+v", report)
	}
	var sawRollback, sawStandbyDown bool
	for _, c := range runner.calls {
		if strings.Contains(c, "ACTIVE_COLOR=blue") {
			sawRollback = true
		}
		if strings.Contains(c, "orchestra-staging-green down") {
			sawStandbyDown = true
		}
	}
	if !sawRollback || !sawStandbyDown {
		t.Errorf("expected rollback to blue (%t) and standby teardown (%t); calls=%v", sawRollback, sawStandbyDown, runner.calls)
	}
}

func TestBlueGreenRolloutFailedRollbackPreservesServingStack(t *testing.T) {
	t.Parallel()
	runner := &fakeCommandRunner{
		activeColor:     ColorBlue,
		failOnSubstring: "ACTIVE_COLOR=blue",
		failErr:         errors.New("ssh connection lost"),
	}
	prober := &fakeHTTPProber{
		responses: map[string]int{
			"http://127.0.0.1:18801/readyz": http.StatusOK,
			"http://127.0.0.1:18901/readyz": http.StatusOK,
		},
		errURLs: map[string]error{
			"http://127.0.0.1:18799/readyz": errors.New("connection refused"),
		},
	}
	deployer := &BlueGreenDeployer{
		Runner:   runner,
		Prober:   prober,
		Verifier: okAttestationVerifier,
		Sleep:    func(time.Duration) {},
		Stderr:   &bytes.Buffer{},
	}

	report, err := deployer.Rollout(context.Background(), RolloutConfig{
		RepoRoot:           repoRootForTest(t),
		Environment:        EnvStaging,
		SSHTarget:          "ubuntu@staging-host",
		LiveProbeURL:       "http://127.0.0.1:18799/readyz",
		ProxyReloadCommand: testProxyReloadCmd,
		Manifest:           sampleManifest(),
		ACLOptions:         sampleACLOptions(),
		ProbeAttempts:      1,
		ProbeInterval:      time.Millisecond,
	})
	if err == nil || !strings.Contains(err.Error(), "rollback to blue failed") {
		t.Fatalf("expected rollback failure error, got %v", err)
	}
	if report.RolledBack || report.ActiveColor != ColorGreen {
		t.Errorf("expected RolledBack=false and ActiveColor=green when rollback fails, got %+v", report)
	}
	for _, c := range runner.calls {
		if strings.Contains(c, "orchestra-staging-green down") {
			t.Errorf("must not stop green stack when SSH rollback fails; calls=%v", runner.calls)
		}
	}
}

func TestBlueGreenRolloutFailsClosedOnAttestationFailure(t *testing.T) {
	t.Parallel()
	runner := &fakeCommandRunner{activeColor: ColorBlue}
	deployer := &BlueGreenDeployer{
		Runner: runner,
		Verifier: func(_ context.Context, _ release.AttestationConfig, _ io.Writer) int {
			return 1
		},
		Stderr: &bytes.Buffer{},
	}
	if _, err := deployer.Rollout(context.Background(), RolloutConfig{
		RepoRoot:    repoRootForTest(t),
		Environment: EnvStaging,
		SSHTarget:   "ubuntu@staging-host",
		Manifest:    sampleManifest(),
	}); err == nil {
		t.Fatal("expected attestation verification error")
	}
	if len(runner.calls) != 0 {
		t.Errorf("must not run any remote commands when attestation verification fails; calls=%v", runner.calls)
	}
}

func TestProductionPromotionVerifiesStagingEvidenceAndSetsAdmissionTrue(t *testing.T) {
	t.Parallel()
	m := sampleManifest()
	tmp := t.TempDir()
	stagingReportPath := filepath.Join(tmp, "staging.json")

	stagingDeployer := &BlueGreenDeployer{
		Runner:   &fakeCommandRunner{activeColor: ColorBlue},
		Prober:   &fakeHTTPProber{},
		Verifier: okAttestationVerifier,
		Sleep:    func(time.Duration) {},
		Stderr:   &bytes.Buffer{},
	}
	if _, err := stagingDeployer.Rollout(context.Background(), RolloutConfig{
		RepoRoot:           repoRootForTest(t),
		Environment:        EnvStaging,
		DispatchMode:       DispatchShadow,
		SSHTarget:          "ubuntu@staging-host",
		ProxyReloadCommand: testProxyReloadCmd,
		Manifest:           m,
		ACLOptions:         sampleACLOptions(),
		OutputReportPath:   stagingReportPath,
		ProbeAttempts:      1,
		ProbeInterval:      time.Millisecond,
	}); err != nil {
		t.Fatalf("live staging rollout failed: %v", err)
	}
	if err := VerifyStagingReportForPromotion(stagingReportPath, m); err != nil {
		t.Fatalf("VerifyStagingReportForPromotion failed on live staging report: %v", err)
	}

	runner := &fakeCommandRunner{activeColor: ColorGreen}
	prober := &fakeHTTPProber{defaultBody: readyzBodyFor(ColorBlue, m)}
	deployer := &BlueGreenDeployer{
		Runner:   runner,
		Prober:   prober,
		Verifier: okAttestationVerifier,
		Sleep:    func(time.Duration) {},
		Stderr:   &bytes.Buffer{},
	}
	prodReportPath := filepath.Join(tmp, "prod.json")
	report, err := deployer.Rollout(context.Background(), RolloutConfig{
		RepoRoot:            repoRootForTest(t),
		Environment:         EnvProduction,
		DispatchMode:        DispatchActive,
		RedisAddr:           "valkey.prod.internal:6379",
		SSHTarget:           "ubuntu@prod-host",
		LiveProbeURL:        "https://orchestra.chefgroep.online/readyz",
		ProxyReloadCommand:  testProxyReloadCmd,
		Manifest:            m,
		ACLOptions:          sampleACLOptions(),
		StagingReportPath:   stagingReportPath,
		OutputReportPath:    prodReportPath,
		ProductionAdmission: true,
		ProbeAttempts:       1,
		ProbeInterval:       time.Millisecond,
	})
	if err != nil {
		t.Fatalf("production promotion failed: %v", err)
	}
	if report.DryRun || !report.ZeroDowntimeCutover || !report.ProductionAdmission || report.DispatchMode != DispatchActive || report.ActiveColor != ColorBlue {
		t.Errorf("unexpected production report: %+v", report)
	}
	if len(prober.called) != 4 {
		t.Errorf("expected 4 live production HTTP probes (server, relay, bridge + live), got %v", prober.called)
	}
	if err := VerifyProductionReport(prodReportPath, m); err != nil {
		t.Fatalf("VerifyProductionReport failed on live production report: %v", err)
	}
}

func TestBlueGreenDryRunProberAndValidationEdgeCases(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("User-Agent"), "chefgroep-exec-slo-tool/") {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	code, err := (DefaultHTTPProber{}).Get(context.Background(), srv.URL)
	if err != nil || code != http.StatusOK {
		t.Fatalf("DefaultHTTPProber.Get=%d err=%v, want 200 nil", code, err)
	}

	deployer := &BlueGreenDeployer{Verifier: okAttestationVerifier}
	outPath := filepath.Join(t.TempDir(), "dry-run.json")
	report, err := deployer.Rollout(context.Background(), RolloutConfig{
		RepoRoot:            repoRootForTest(t),
		Environment:         EnvStaging,
		Manifest:            sampleManifest(),
		OutputReportPath:    outPath,
		DryRun:              true,
		ProductionAdmission: true,
	})
	if err != nil {
		t.Fatalf("dry-run rollout failed: %v", err)
	}
	if !report.DryRun || report.ZeroDowntimeCutover || report.ProductionAdmission || report.ActiveColor != "" || report.PreviousColor != "" {
		t.Fatalf("dry-run must emit plan-only false flags and empty colors, got %+v", report)
	}
	if err := VerifyStagingReportForPromotion(outPath, sampleManifest()); err == nil || !strings.Contains(err.Error(), "dry-run") {
		t.Errorf("expected dry-run staging report rejection, got %v", err)
	}

	if _, err := deployer.Rollout(context.Background(), RolloutConfig{
		Environment: "invalid-env",
		Manifest:    sampleManifest(),
	}); err == nil {
		t.Error("expected error for unsupported environment")
	}
	if _, err := deployer.Rollout(context.Background(), RolloutConfig{
		Environment:  EnvStaging,
		DispatchMode: "bogus",
		Manifest:     sampleManifest(),
	}); err == nil {
		t.Error("expected error for invalid dispatch mode")
	}
	if _, err := deployer.Rollout(context.Background(), RolloutConfig{
		Environment: EnvStaging,
		Manifest:    sampleManifest(),
		DryRun:      false,
	}); err == nil {
		t.Error("expected error when ssh target missing in non-dry-run mode")
	}
	if _, err := deployer.Rollout(context.Background(), RolloutConfig{
		Environment: EnvProduction,
		Manifest:    sampleManifest(),
		SSHTarget:   "ubuntu@prod-host",
	}); err == nil || !strings.Contains(err.Error(), "staging verification report is required") {
		t.Errorf("expected error when staging report missing for production, got %v", err)
	}
}

func TestPromotionFourCaseDryLiveMatrix(t *testing.T) {
	t.Parallel()
	m := sampleManifest()
	tmp := t.TempDir()
	dryStagingPath := filepath.Join(tmp, "staging-dry.json")
	liveStagingPath := filepath.Join(tmp, "staging-live.json")

	dryStagingDeployer := &BlueGreenDeployer{Verifier: okAttestationVerifier}
	dryStagingReport, err := dryStagingDeployer.Rollout(context.Background(), RolloutConfig{
		RepoRoot:         repoRootForTest(t),
		Environment:      EnvStaging,
		Manifest:         m,
		OutputReportPath: dryStagingPath,
		DryRun:           true,
	})
	if err != nil || !dryStagingReport.DryRun || dryStagingReport.ZeroDowntimeCutover || dryStagingReport.ProductionAdmission {
		t.Fatalf("dry staging rollout unexpected: report=%+v err=%v", dryStagingReport, err)
	}

	liveStagingDeployer := &BlueGreenDeployer{
		Runner:   &fakeCommandRunner{activeColor: ColorBlue},
		Prober:   &fakeHTTPProber{},
		Verifier: okAttestationVerifier,
		Sleep:    func(time.Duration) {},
	}
	if _, err := liveStagingDeployer.Rollout(context.Background(), RolloutConfig{
		RepoRoot:           repoRootForTest(t),
		Environment:        EnvStaging,
		SSHTarget:          "ubuntu@staging-host",
		ProxyReloadCommand: testProxyReloadCmd,
		Manifest:           m,
		ACLOptions:         sampleACLOptions(),
		OutputReportPath:   liveStagingPath,
		ProbeAttempts:      1,
		ProbeInterval:      time.Millisecond,
	}); err != nil {
		t.Fatalf("live staging rollout failed: %v", err)
	}

	// Case 1 & 2: dry staging rejects both dry and live production with zero SSH/probe calls.
	for _, prodDry := range []bool{true, false} {
		runner := &fakeCommandRunner{activeColor: ColorBlue}
		prober := &fakeHTTPProber{}
		d := &BlueGreenDeployer{Runner: runner, Prober: prober, Verifier: okAttestationVerifier, Sleep: func(time.Duration) {}}
		_, err := d.Rollout(context.Background(), RolloutConfig{
			RepoRoot:            repoRootForTest(t),
			Environment:         EnvProduction,
			DispatchMode:        DispatchActive,
			SSHTarget:           "ubuntu@prod-host",
			Manifest:            m,
			StagingReportPath:   dryStagingPath,
			DryRun:              prodDry,
			ProductionAdmission: true,
		})
		if err == nil || !strings.Contains(err.Error(), "dry-run") {
			t.Errorf("dry staging x prodDry=%t: want dry-run rejection, got %v", prodDry, err)
		}
		if len(runner.calls) != 0 || len(prober.called) != 0 {
			t.Errorf("dry staging x prodDry=%t: must invoke no SSH/probes, got calls=%v probes=%v", prodDry, runner.calls, prober.called)
		}
	}

	// Case 3: live staging + dry production emits plan-only false.
	dryProdPath := filepath.Join(tmp, "prod-dry.json")
	dryProdRunner := &fakeCommandRunner{activeColor: ColorBlue}
	dryProdProber := &fakeHTTPProber{}
	dryProdDeployer := &BlueGreenDeployer{Runner: dryProdRunner, Prober: dryProdProber, Verifier: okAttestationVerifier}
	dryProdReport, err := dryProdDeployer.Rollout(context.Background(), RolloutConfig{
		RepoRoot:            repoRootForTest(t),
		Environment:         EnvProduction,
		DispatchMode:        DispatchActive,
		Manifest:            m,
		StagingReportPath:   liveStagingPath,
		OutputReportPath:    dryProdPath,
		DryRun:              true,
		ProductionAdmission: true,
	})
	if err != nil {
		t.Fatalf("live staging x dry production failed: %v", err)
	}
	if !dryProdReport.DryRun || dryProdReport.ZeroDowntimeCutover || dryProdReport.ProductionAdmission {
		t.Errorf("live staging x dry production must emit false admission/cutover, got %+v", dryProdReport)
	}
	if len(dryProdRunner.calls) != 0 || len(dryProdProber.called) != 0 {
		t.Errorf("dry production must invoke no SSH/probes")
	}
	if err := VerifyProductionReport(dryProdPath, m); err == nil {
		t.Error("VerifyProductionReport must reject dry-run production report")
	}

	// Case 4: live staging + missing production SSH target fails closed.
	liveNoTargetDeployer := &BlueGreenDeployer{Verifier: okAttestationVerifier}
	if _, err := liveNoTargetDeployer.Rollout(context.Background(), RolloutConfig{
		RepoRoot:            repoRootForTest(t),
		Environment:         EnvProduction,
		DispatchMode:        DispatchActive,
		Manifest:            m,
		StagingReportPath:   liveStagingPath,
		DryRun:              false,
		ProductionAdmission: true,
	}); err == nil || !strings.Contains(err.Error(), "ssh target is required") {
		t.Errorf("live staging x missing prod target: want ssh target error, got %v", err)
	}
}

func TestBlueGreenRolloutNormalizesProductionEnvironmentForStagingCheck(t *testing.T) {
	t.Parallel()
	m := sampleManifest()
	tmp := t.TempDir()
	dryStagingPath := filepath.Join(tmp, "staging-dry.json")
	liveStagingPath := filepath.Join(tmp, "staging-live.json")

	if _, err := (&BlueGreenDeployer{Verifier: okAttestationVerifier}).Rollout(context.Background(), RolloutConfig{
		RepoRoot:         repoRootForTest(t),
		Environment:      EnvStaging,
		Manifest:         m,
		OutputReportPath: dryStagingPath,
		DryRun:           true,
	}); err != nil {
		t.Fatalf("dry staging rollout failed: %v", err)
	}
	if _, err := (&BlueGreenDeployer{
		Runner:   &fakeCommandRunner{activeColor: ColorBlue},
		Prober:   &fakeHTTPProber{},
		Verifier: okAttestationVerifier,
		Sleep:    func(time.Duration) {},
	}).Rollout(context.Background(), RolloutConfig{
		RepoRoot:           repoRootForTest(t),
		Environment:        EnvStaging,
		SSHTarget:          "ubuntu@staging-host",
		ProxyReloadCommand: testProxyReloadCmd,
		Manifest:           m,
		ACLOptions:         sampleACLOptions(),
		OutputReportPath:   liveStagingPath,
		ProbeAttempts:      1,
		ProbeInterval:      time.Millisecond,
	}); err != nil {
		t.Fatalf("live staging rollout failed: %v", err)
	}

	for _, envInput := range []string{"PRODUCTION", " Production "} {
		runner := &fakeCommandRunner{activeColor: ColorBlue}
		prober := &fakeHTTPProber{}
		d := &BlueGreenDeployer{Runner: runner, Prober: prober, Verifier: okAttestationVerifier, Sleep: func(time.Duration) {}}

		if _, err := d.Rollout(context.Background(), RolloutConfig{
			RepoRoot:            repoRootForTest(t),
			Environment:         envInput,
			DispatchMode:        DispatchActive,
			SSHTarget:           "ubuntu@prod-host",
			Manifest:            m,
			ProductionAdmission: true,
		}); err == nil || !strings.Contains(err.Error(), "staging verification report is required") {
			t.Errorf("env=%q missing staging report: got %v, want staging report required error", envInput, err)
		}

		if _, err := d.Rollout(context.Background(), RolloutConfig{
			RepoRoot:            repoRootForTest(t),
			Environment:         envInput,
			DispatchMode:        DispatchActive,
			SSHTarget:           "ubuntu@prod-host",
			Manifest:            m,
			StagingReportPath:   dryStagingPath,
			ProductionAdmission: true,
		}); err == nil || !strings.Contains(err.Error(), "dry-run") {
			t.Errorf("env=%q dry staging report: got %v, want dry-run rejection", envInput, err)
		}
		if len(runner.calls) != 0 || len(prober.called) != 0 {
			t.Errorf("env=%q rejected promotion must not run SSH/probes: calls=%v probes=%v", envInput, runner.calls, prober.called)
		}

		report, err := d.Rollout(context.Background(), RolloutConfig{
			RepoRoot:            repoRootForTest(t),
			Environment:         envInput,
			DispatchMode:        DispatchActive,
			RedisAddr:           "valkey.prod.internal:6379",
			SSHTarget:           "ubuntu@prod-host",
			LiveProbeURL:        "https://orchestra.chefgroep.online/readyz",
			ProxyReloadCommand:  testProxyReloadCmd,
			Manifest:            m,
			ACLOptions:          sampleACLOptions(),
			StagingReportPath:   liveStagingPath,
			ProductionAdmission: true,
			ProbeAttempts:       1,
			ProbeInterval:       time.Millisecond,
		})
		if err != nil {
			t.Fatalf("env=%q with valid live staging report failed: %v", envInput, err)
		}
		if report.Environment != EnvProduction || !report.ProductionAdmission {
			t.Errorf("env=%q unexpected report: %+v", envInput, report)
		}
	}
}

func TestExecRunnerAndSSHFailurePaths(t *testing.T) {
	t.Parallel()
	out, err := (ExecRunner{}).Run(context.Background(), "sh", "-c", "printf hello")
	if err != nil || out != "hello" {
		t.Fatalf("ExecRunner.Run=%q err=%v, want hello nil", out, err)
	}
	if got := shortSHA("abc123"); got != "abc123" {
		t.Errorf("shortSHA(short)=%q, want abc123", got)
	}

	profile, err := ProfileForEnvironment(EnvStaging)
	if err != nil {
		t.Fatal(err)
	}
	dUnknown := &BlueGreenDeployer{Runner: &fakeCommandRunner{activeColor: "unexpected"}}
	if color, err := dUnknown.detectActiveColor(context.Background(), "ubuntu@host", profile); err != nil || color != ColorBlue {
		t.Errorf("detectActiveColor(unknown)=%q err=%v, want blue nil", color, err)
	}

	for _, failSub := range []string{"cat ", "mkdir -p", "scp ", "docker compose -p", "upstream.env.new"} {
		d := &BlueGreenDeployer{
			Runner:   &fakeCommandRunner{activeColor: ColorBlue, failOnSubstring: failSub, failErr: errors.New("boom")},
			Prober:   &fakeHTTPProber{},
			Verifier: okAttestationVerifier,
			Sleep:    func(time.Duration) {},
		}
		if _, err := d.Rollout(context.Background(), RolloutConfig{
			RepoRoot:           repoRootForTest(t),
			Environment:        EnvStaging,
			SSHTarget:          "ubuntu@staging-host",
			ProxyReloadCommand: testProxyReloadCmd,
			Manifest:           sampleManifest(),
			ACLOptions:         sampleACLOptions(),
			ProbeAttempts:      1,
			ProbeInterval:      time.Millisecond,
		}); err == nil {
			t.Errorf("failOnSubstring=%q: expected rollout error", failSub)
		}
	}
}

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
		if len(report.StandbyProbes) != 4 {
			t.Fatalf("expected 4 standby probes, got %+v", report.StandbyProbes)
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
