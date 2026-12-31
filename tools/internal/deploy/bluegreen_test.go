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
	activeColor string
	calls       []string
}

func (f *fakeCommandRunner) Run(_ context.Context, name string, args ...string) (string, error) {
	line := name + " " + strings.Join(args, " ")
	f.calls = append(f.calls, line)
	if strings.Contains(line, activeColorStateFile) && strings.Contains(line, "cat ") {
		return f.activeColor, nil
	}
	return "ok", nil
}

type fakeHTTPProber struct {
	responses map[string]int
	errURLs   map[string]error
	called    []string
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
		RepoRoot:         repoRootForTest(t),
		Environment:      EnvStaging,
		DispatchMode:     DispatchShadow,
		SSHTarget:        "ubuntu@staging-host",
		ProbeHost:        "http://127.0.0.1",
		LiveProbeURL:     "http://127.0.0.1:18799/readyz",
		Manifest:         sampleManifest(),
		OutputReportPath: reportPath,
		SummaryPath:      summaryPath,
		ProbeAttempts:    2,
		ProbeInterval:    time.Millisecond,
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
	if len(prober.called) != 3 {
		t.Errorf("expected 3 probes (server standby, relay standby, live cutover), got %v", prober.called)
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
		RepoRoot:      repoRootForTest(t),
		Environment:   EnvStaging,
		SSHTarget:     "ubuntu@staging-host",
		Manifest:      sampleManifest(),
		ProbeAttempts: 2,
		ProbeInterval: time.Millisecond,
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
		RepoRoot:      repoRootForTest(t),
		Environment:   EnvStaging,
		SSHTarget:     "ubuntu@staging-host",
		LiveProbeURL:  "http://127.0.0.1:18799/readyz",
		Manifest:      sampleManifest(),
		ProbeAttempts: 2,
		ProbeInterval: time.Millisecond,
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
	stagingReport := RolloutReport{
		SchemaVersion:       RolloutReportSchemaVersion,
		Kind:                RolloutReportKind,
		Environment:         EnvStaging,
		DispatchMode:        DispatchShadow,
		Repository:          m.Repository,
		Tag:                 m.Tag,
		Version:             m.Version,
		TargetSHA:           m.TargetSHA,
		PreviousColor:       ColorBlue,
		ActiveColor:         ColorGreen,
		Images:              m.Images,
		AttestationsChecked: true,
		ZeroDowntimeCutover: true,
	}
	if err := writeJSONFile(stagingReportPath, stagingReport); err != nil {
		t.Fatalf("write staging report: %v", err)
	}

	runner := &fakeCommandRunner{activeColor: ColorGreen}
	deployer := &BlueGreenDeployer{
		Runner:   runner,
		Prober:   &fakeHTTPProber{},
		Verifier: okAttestationVerifier,
		Sleep:    func(time.Duration) {},
		Stderr:   &bytes.Buffer{},
	}
	prodReportPath := filepath.Join(tmp, "prod.json")
	report, err := deployer.Rollout(context.Background(), RolloutConfig{
		RepoRoot:            repoRootForTest(t),
		Environment:         EnvProduction,
		DispatchMode:        DispatchActive,
		SSHTarget:           "ubuntu@prod-host",
		Manifest:            m,
		StagingReportPath:   stagingReportPath,
		OutputReportPath:    prodReportPath,
		ProductionAdmission: true,
		ProbeAttempts:       1,
		ProbeInterval:       time.Millisecond,
	})
	if err != nil {
		t.Fatalf("production promotion failed: %v", err)
	}
	if !report.ProductionAdmission || report.DispatchMode != DispatchActive || report.ActiveColor != ColorBlue {
		t.Errorf("unexpected production report: %+v", report)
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
		RepoRoot:         repoRootForTest(t),
		Environment:      EnvStaging,
		Manifest:         sampleManifest(),
		OutputReportPath: outPath,
		DryRun:           true,
	})
	if err != nil || !report.DryRun || !report.ZeroDowntimeCutover {
		t.Fatalf("dry-run rollout failed: report=%+v err=%v", report, err)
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
	if err := verifyStagingReportForPromotion(outPath, ImageManifest{Tag: "v9.9.9"}); err == nil {
		t.Error("expected error when staging report tag does not match manifest")
	}
}
