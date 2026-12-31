package deploy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/release"
)

const (
	defaultProbeTimeout  = 5 * time.Second
	defaultProbeAttempts = 6
	defaultProbeInterval = 2 * time.Second
	sloDeployUserAgent   = "chefgroep-exec-slo-tool/0.1.0"
	activeColorStateFile = "active-color"
	upstreamTargetFile   = "upstream.env"
)

// CommandRunner executes local or remote (SSH) deployment commands.
type CommandRunner interface {
	Run(ctx context.Context, name string, args ...string) (string, error)
}

// HTTPProber performs HTTP GET readiness and smoke probes.
type HTTPProber interface {
	Get(ctx context.Context, url string) (int, error)
}

// ExecRunner runs real OS commands via os/exec.
type ExecRunner struct{}

// Run executes the named binary with arguments and returns combined stdout/stderr.
func (ExecRunner) Run(ctx context.Context, name string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, name, args...) //nolint:gosec // operator-configured deploy runner
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	return strings.TrimSpace(buf.String()), err
}

// DefaultHTTPProber performs HTTP GET requests with explicit timeout and User-Agent.
type DefaultHTTPProber struct {
	Client *http.Client
}

// Get sends a GET request and returns the HTTP status code.
func (p DefaultHTTPProber) Get(ctx context.Context, targetURL string) (int, error) {
	client := p.Client
	if client == nil {
		client = &http.Client{Timeout: defaultProbeTimeout}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("User-Agent", sloDeployUserAgent)
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	return resp.StatusCode, nil
}

// RolloutConfig configures a blue-green rollout via BlueGreenDeployer.
type RolloutConfig struct {
	RepoRoot             string
	Environment          string
	DispatchMode         string
	SSHTarget            string
	ProbeHost            string
	LiveProbeURL         string
	Manifest             ImageManifest
	Attestation          release.AttestationConfig
	StagingReportPath    string
	OutputReportPath     string
	SummaryPath          string
	DryRun               bool
	ProductionAdmission  bool
	ProbeAttempts        int
	ProbeInterval        time.Duration
	SkipAttestationCheck bool
}

// BlueGreenDeployer coordinates attested blue-green Compose cutovers with automatic rollback.
type BlueGreenDeployer struct {
	Runner   CommandRunner
	Prober   HTTPProber
	Verifier AttestationVerifier
	Sleep    func(time.Duration)
	Stderr   io.Writer
}

// Rollout executes the full blue-green rollout lifecycle:
// 1. Fail-closed SLSA provenance verification for all four OCI images.
// 2. Detect active color and prepare standby color bundle.
// 3. Pull pinned images and start standby Compose stack.
// 4. Verify standby /readyz probes; abort and clean up standby on failure.
// 5. Switch upstream traffic to standby color.
// 6. Verify post-cutover /readyz probes; automatically roll back on failure.
// 7. Stop previous color stack and emit verified RolloutReport.
func (d *BlueGreenDeployer) Rollout(ctx context.Context, cfg RolloutConfig) (RolloutReport, error) {
	profile, dispatchMode, err := validateRolloutInputs(cfg)
	if err != nil {
		return RolloutReport{}, err
	}
	stderr := d.stderr()

	if !cfg.SkipAttestationCheck {
		if err := VerifyManifestAttestations(ctx, cfg.Manifest, cfg.Attestation, d.Verifier, stderr); err != nil {
			return RolloutReport{}, err
		}
	}

	if cfg.Environment == EnvProduction && cfg.StagingReportPath != "" {
		if err := verifyStagingReportForPromotion(cfg.StagingReportPath, cfg.Manifest); err != nil {
			return RolloutReport{}, err
		}
	}

	report := RolloutReport{
		SchemaVersion:       RolloutReportSchemaVersion,
		Kind:                RolloutReportKind,
		Environment:         profile.Name,
		DispatchMode:        dispatchMode,
		Repository:          cfg.Manifest.Repository,
		Tag:                 cfg.Manifest.Tag,
		Version:             cfg.Manifest.Version,
		TargetSHA:           cfg.Manifest.TargetSHA,
		Images:              cfg.Manifest.Images,
		AttestationsChecked: !cfg.SkipAttestationCheck,
		DryRun:              cfg.DryRun,
	}

	if cfg.DryRun {
		report.PreviousColor = ColorBlue
		report.ActiveColor = ColorGreen
		report.ZeroDowntimeCutover = true
		report.ProductionAdmission = cfg.ProductionAdmission
		if err := finalizeReport(cfg, report); err != nil {
			return report, err
		}
		return report, nil
	}

	if strings.TrimSpace(cfg.SSHTarget) == "" {
		return report, errors.New("ssh target is required when not running in --dry-run mode")
	}
	return d.executeLiveCutover(ctx, cfg, profile, dispatchMode, report)
}

func (d *BlueGreenDeployer) executeLiveCutover(
	ctx context.Context,
	cfg RolloutConfig,
	profile EnvironmentProfile,
	dispatchMode string,
	report RolloutReport,
) (RolloutReport, error) {
	activeColor, err := d.detectActiveColor(ctx, cfg.SSHTarget, profile)
	if err != nil {
		return report, err
	}
	standbyColor := OppositeColor(activeColor)
	report.PreviousColor = activeColor
	report.ActiveColor = standbyColor

	tmpDir, err := os.MkdirTemp("", "slo-deploy-bundle-*")
	if err != nil {
		return report, fmt.Errorf("create temp bundle dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	if _, err := RenderBundle(RenderBundleOptions{
		RepoRoot:     cfg.RepoRoot,
		OutputDir:    tmpDir,
		Environment:  profile.Name,
		Color:        standbyColor,
		DispatchMode: dispatchMode,
		Manifest:     cfg.Manifest,
	}); err != nil {
		return report, err
	}

	releaseDir := fmt.Sprintf("%s/releases/%s-%s-%s", profile.BaseDir, cfg.Manifest.Version, shortSHA(cfg.Manifest.TargetSHA), standbyColor)
	if err := d.syncAndStartStandby(ctx, cfg.SSHTarget, profile, standbyColor, tmpDir, releaseDir); err != nil {
		return report, err
	}

	standbyProbes, standbyOK := d.probeStandby(ctx, cfg, profile, standbyColor)
	report.StandbyProbes = standbyProbes
	if !standbyOK {
		_ = d.stopColorStack(ctx, cfg.SSHTarget, profile, standbyColor)
		report.ActiveColor = activeColor
		return report, fmt.Errorf("standby %s readiness probe failed; active %s stack left untouched", standbyColor, activeColor)
	}

	if err := d.switchUpstream(ctx, cfg.SSHTarget, profile, standbyColor, releaseDir); err != nil {
		_ = d.stopColorStack(ctx, cfg.SSHTarget, profile, standbyColor)
		report.ActiveColor = activeColor
		return report, fmt.Errorf("switch upstream to %s: %w", standbyColor, err)
	}

	postProbes, postOK := d.probePostCutover(ctx, cfg, profile, standbyColor)
	report.PostCutoverProbes = postProbes
	if !postOK {
		rollbackErr := d.rollbackToPrevious(ctx, cfg.SSHTarget, profile, activeColor, standbyColor)
		report.RolledBack = true
		report.ActiveColor = activeColor
		if rollbackErr != nil {
			return report, fmt.Errorf("post-cutover probe failed and rollback to %s failed: %w", activeColor, rollbackErr)
		}
		return report, fmt.Errorf("post-cutover probe failed; automatically rolled back upstream to %s", activeColor)
	}

	_ = d.stopColorStack(ctx, cfg.SSHTarget, profile, activeColor)
	report.ZeroDowntimeCutover = true
	report.ProductionAdmission = cfg.ProductionAdmission
	if err := finalizeReport(cfg, report); err != nil {
		return report, err
	}
	return report, nil
}

func validateRolloutInputs(cfg RolloutConfig) (EnvironmentProfile, string, error) {
	if err := ValidateManifest(cfg.Manifest); err != nil {
		return EnvironmentProfile{}, "", err
	}
	profile, err := ProfileForEnvironment(cfg.Environment)
	if err != nil {
		return EnvironmentProfile{}, "", err
	}
	mode := cfg.DispatchMode
	if strings.TrimSpace(mode) == "" {
		mode = profile.DefaultDispatch
	}
	mode, err = ValidateDispatchMode(mode)
	if err != nil {
		return EnvironmentProfile{}, "", err
	}
	return profile, mode, nil
}

func verifyStagingReportForPromotion(path string, manifest ImageManifest) error {
	raw, err := os.ReadFile(path) //nolint:gosec // operator-provided staging verification report
	if err != nil {
		return fmt.Errorf("read staging verification report %q: %w", path, err)
	}
	var staging RolloutReport
	if err := json.Unmarshal(raw, &staging); err != nil {
		return fmt.Errorf("decode staging verification report %q: %w", path, err)
	}
	if staging.Environment != EnvStaging || !staging.AttestationsChecked || !staging.ZeroDowntimeCutover || staging.RolledBack {
		return errors.New("staging verification report did not pass zero-downtime attested rollout")
	}
	if staging.Tag != manifest.Tag || !strings.EqualFold(staging.TargetSHA, manifest.TargetSHA) {
		return fmt.Errorf("staging verification report (%s @ %s) does not match manifest (%s @ %s)", staging.Tag, staging.TargetSHA, manifest.Tag, manifest.TargetSHA)
	}
	for _, svc := range AllServices {
		if staging.Images[svc].Digest != manifest.Images[svc].Digest {
			return fmt.Errorf("staging digest mismatch for %s: %s != %s", svc, staging.Images[svc].Digest, manifest.Images[svc].Digest)
		}
	}
	return nil
}

func (d *BlueGreenDeployer) detectActiveColor(ctx context.Context, target string, profile EnvironmentProfile) (string, error) {
	cmd := fmt.Sprintf("cat %s/%s 2>/dev/null || echo %s", profile.BaseDir, activeColorStateFile, ColorBlue)
	out, err := d.runner().Run(ctx, "ssh", "-o", "BatchMode=yes", target, cmd)
	if err != nil {
		return "", fmt.Errorf("detect active color on %s: %w (%s)", target, err, out)
	}
	color := strings.ToLower(strings.TrimSpace(out))
	if color != ColorBlue && color != ColorGreen {
		return ColorBlue, nil
	}
	return color, nil
}

func (d *BlueGreenDeployer) syncAndStartStandby(ctx context.Context, target string, profile EnvironmentProfile, standbyColor, localDir, releaseDir string) error {
	project := fmt.Sprintf("orchestra-%s-%s", profile.Name, standbyColor)
	if out, err := d.runner().Run(ctx, "ssh", "-o", "BatchMode=yes", target, fmt.Sprintf("mkdir -p %s %s/secrets", releaseDir, profile.BaseDir)); err != nil {
		return fmt.Errorf("prepare remote release dir: %w (%s)", err, out)
	}
	if out, err := d.runner().Run(ctx, "scp", "-q", "-r", localDir+"/.", target+":"+releaseDir+"/"); err != nil {
		return fmt.Errorf("copy deployment bundle to %s: %w (%s)", target, err, out)
	}
	remoteScript := strings.Join([]string{
		"set -euo pipefail",
		fmt.Sprintf("cd %s", releaseDir),
		"docker compose config --quiet",
		"docker compose pull --quiet",
		fmt.Sprintf("docker compose -p %s up -d --remove-orphans --wait --wait-timeout 120", project),
	}, " && ")
	if out, err := d.runner().Run(ctx, "ssh", "-o", "BatchMode=yes", target, remoteScript); err != nil {
		return fmt.Errorf("start standby %s stack: %w (%s)", standbyColor, err, out)
	}
	return nil
}

func (d *BlueGreenDeployer) switchUpstream(ctx context.Context, target string, profile EnvironmentProfile, standbyColor, releaseDir string) error {
	serverPort, relayPort, bridgePort := profile.PortsForColor(standbyColor)
	remoteCmd := fmt.Sprintf(
		"set -euo pipefail && printf 'ACTIVE_COLOR=%s\\nACTIVE_SERVER_PORT=%d\\nACTIVE_RELAY_PORT=%d\\nACTIVE_BRIDGE_PORT=%d\\n' > %s/%s.new && mv %s/%s.new %s/%s && printf '%s\\n' > %s/%s && ln -sfn %s %s/current",
		standbyColor, serverPort, relayPort, bridgePort,
		profile.BaseDir, upstreamTargetFile,
		profile.BaseDir, upstreamTargetFile,
		profile.BaseDir, upstreamTargetFile,
		standbyColor, profile.BaseDir, activeColorStateFile,
		releaseDir, profile.BaseDir,
	)
	if out, err := d.runner().Run(ctx, "ssh", "-o", "BatchMode=yes", target, remoteCmd); err != nil {
		return fmt.Errorf("update remote upstream pointer: %w (%s)", err, out)
	}
	return nil
}

func (d *BlueGreenDeployer) rollbackToPrevious(ctx context.Context, target string, profile EnvironmentProfile, previousColor, failedColor string) error {
	serverPort, relayPort, bridgePort := profile.PortsForColor(previousColor)
	remoteCmd := fmt.Sprintf(
		"set -euo pipefail && printf 'ACTIVE_COLOR=%s\\nACTIVE_SERVER_PORT=%d\\nACTIVE_RELAY_PORT=%d\\nACTIVE_BRIDGE_PORT=%d\\n' > %s/%s.new && mv %s/%s.new %s/%s && printf '%s\\n' > %s/%s",
		previousColor, serverPort, relayPort, bridgePort,
		profile.BaseDir, upstreamTargetFile,
		profile.BaseDir, upstreamTargetFile,
		profile.BaseDir, upstreamTargetFile,
		previousColor, profile.BaseDir, activeColorStateFile,
	)
	_, err := d.runner().Run(ctx, "ssh", "-o", "BatchMode=yes", target, remoteCmd)
	_ = d.stopColorStack(ctx, target, profile, failedColor)
	return err
}

func (d *BlueGreenDeployer) stopColorStack(ctx context.Context, target string, profile EnvironmentProfile, color string) error {
	project := fmt.Sprintf("orchestra-%s-%s", profile.Name, color)
	_, err := d.runner().Run(ctx, "ssh", "-o", "BatchMode=yes", target, fmt.Sprintf("docker compose -p %s down --remove-orphans || true", project))
	return err
}

func (d *BlueGreenDeployer) probeStandby(ctx context.Context, cfg RolloutConfig, profile EnvironmentProfile, color string) ([]ProbeResult, bool) {
	host := defaultIfEmpty(cfg.ProbeHost, "http://127.0.0.1")
	host = strings.TrimRight(host, "/")
	serverPort, relayPort, _ := profile.PortsForColor(color)
	targets := []struct {
		name string
		url  string
	}{
		{name: "chef-server-readyz", url: fmt.Sprintf("%s:%d/readyz", host, serverPort)},
		{name: "chef-relay-readyz", url: fmt.Sprintf("%s:%d/readyz", host, relayPort)},
	}
	return d.runProbes(ctx, cfg, targets)
}

func (d *BlueGreenDeployer) probePostCutover(ctx context.Context, cfg RolloutConfig, profile EnvironmentProfile, color string) ([]ProbeResult, bool) {
	liveURL := strings.TrimSpace(cfg.LiveProbeURL)
	if liveURL == "" {
		host := strings.TrimRight(defaultIfEmpty(cfg.ProbeHost, "http://127.0.0.1"), "/")
		serverPort, _, _ := profile.PortsForColor(color)
		liveURL = fmt.Sprintf("%s:%d/readyz", host, serverPort)
	}
	targets := []struct {
		name string
		url  string
	}{
		{name: "live-cutover-readyz", url: liveURL},
	}
	return d.runProbes(ctx, cfg, targets)
}

func (d *BlueGreenDeployer) runProbes(ctx context.Context, cfg RolloutConfig, targets []struct{ name, url string }) ([]ProbeResult, bool) {
	attempts := cfg.ProbeAttempts
	if attempts <= 0 {
		attempts = defaultProbeAttempts
	}
	interval := cfg.ProbeInterval
	if interval <= 0 {
		interval = defaultProbeInterval
	}
	results := make([]ProbeResult, 0, len(targets))
	allPassed := true
	for _, target := range targets {
		res := d.probeWithRetry(ctx, target.name, target.url, attempts, interval)
		results = append(results, res)
		if !res.Passed {
			allPassed = false
		}
	}
	return results, allPassed
}

func (d *BlueGreenDeployer) probeWithRetry(ctx context.Context, name, targetURL string, attempts int, interval time.Duration) ProbeResult {
	var last ProbeResult
	for i := range attempts {
		status, err := d.prober().Get(ctx, targetURL)
		last = ProbeResult{Name: name, URL: targetURL, StatusCode: status, Passed: err == nil && status == http.StatusOK}
		if err != nil {
			last.Error = err.Error()
		}
		if last.Passed {
			return last
		}
		if i+1 < attempts {
			d.sleep(interval)
		}
	}
	return last
}

func finalizeReport(cfg RolloutConfig, report RolloutReport) error {
	if cfg.OutputReportPath != "" {
		if err := writeJSONFile(cfg.OutputReportPath, report); err != nil {
			return err
		}
	}
	if cfg.SummaryPath != "" {
		if err := appendMarkdownSummary(cfg.SummaryPath, report); err != nil {
			return err
		}
	}
	return nil
}

func appendMarkdownSummary(path string, r RolloutReport) error {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return err
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "### Smart Load Orchestra Deployment Verification (`%s`)\n\n", r.Environment)
	fmt.Fprintf(&b, "- **Tag / SHA:** `%s` (`%s`)\n", r.Tag, r.TargetSHA)
	fmt.Fprintf(&b, "- **Dispatch mode:** `%s`\n", r.DispatchMode)
	fmt.Fprintf(&b, "- **Blue-green cutover:** `%s` -> `%s` (zero-downtime: `%t`, rolled back: `%t`)\n", r.PreviousColor, r.ActiveColor, r.ZeroDowntimeCutover, r.RolledBack)
	fmt.Fprintf(&b, "- **Production admission:** `%t`\n", r.ProductionAdmission)
	fmt.Fprintf(&b, "- **Attested OCI images:**\n")
	for _, svc := range AllServices {
		ref := r.Images[svc]
		fmt.Fprintf(&b, "  - `%s`: `%s`\n", svc, ref.PinnedRef())
	}
	b.WriteByte('\n')
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600) //nolint:gosec // GITHUB_STEP_SUMMARY path
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	_, err = f.WriteString(b.String())
	return err
}

func (d *BlueGreenDeployer) runner() CommandRunner {
	if d.Runner != nil {
		return d.Runner
	}
	return ExecRunner{}
}

func (d *BlueGreenDeployer) prober() HTTPProber {
	if d.Prober != nil {
		return d.Prober
	}
	return DefaultHTTPProber{}
}

func (d *BlueGreenDeployer) sleep(dur time.Duration) {
	if d.Sleep != nil {
		d.Sleep(dur)
		return
	}
	time.Sleep(dur)
}

func (d *BlueGreenDeployer) stderr() io.Writer {
	if d.Stderr != nil {
		return d.Stderr
	}
	return io.Discard
}

func shortSHA(sha string) string {
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}
