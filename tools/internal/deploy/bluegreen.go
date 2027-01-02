package deploy

import (
	"bytes"
	"context"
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
	defaultProbeTimeout       = 5 * time.Second
	defaultProbeAttempts      = 6
	defaultProbeInterval      = 2 * time.Second
	defaultProxyReloadTimeout = 15 * time.Second
	defaultDrainDelay         = 5 * time.Second
	sloDeployUserAgent        = "chefgroep-exec-slo-tool/0.1.0"
	activeColorStateFile      = "active-color"
	upstreamTargetFile        = "upstream.env"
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

// DefaultHTTPProber performs HTTP GET requests with explicit timeout, no redirects, and User-Agent.
type DefaultHTTPProber struct {
	Client *http.Client
}

func noRedirect(_ *http.Request, _ []*http.Request) error {
	return http.ErrUseLastResponse
}

// Get sends a GET request without following redirects and returns the HTTP status code.
func (p DefaultHTTPProber) Get(ctx context.Context, targetURL string) (int, error) {
	var client http.Client
	if p.Client != nil {
		client = *p.Client
	} else {
		client.Timeout = defaultProbeTimeout
	}
	client.CheckRedirect = noRedirect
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
	RedisAddr            string
	CanaryPolicy         string
	SSHTarget            string
	ProbeHost            string
	LiveProbeURL         string
	ProxyReloadCommand   string
	ProxyReloadTimeout   time.Duration
	DrainDelay           time.Duration
	Manifest             ImageManifest
	ACLOptions           ValkeyACLOptions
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
// 4. Verify standby probes for all four services; abort and clean up standby on failure.
// 5. Switch upstream traffic to standby color and reload ingress proxy.
// 6. Verify post-cutover /readyz probes; automatically roll back and reload proxy on failure.
// 7. Wait for drain delay, stop previous color stack, and emit verified RolloutReport.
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

	if profile.Name == EnvProduction {
		if strings.TrimSpace(cfg.StagingReportPath) == "" {
			return RolloutReport{}, errors.New("staging verification report is required for production promotion")
		}
		if err := VerifyStagingReportForPromotion(cfg.StagingReportPath, cfg.Manifest); err != nil {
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
		report.ZeroDowntimeCutover = false
		report.ProductionAdmission = false
		if err := finalizeReport(cfg, report); err != nil {
			return report, err
		}
		return report, nil
	}

	if err := validateLiveCutoverInputs(cfg, profile); err != nil {
		return report, err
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
	previousReleaseDir, err := d.detectCurrentReleaseDir(ctx, cfg.SSHTarget, profile)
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

	aclOpts := cfg.ACLOptions
	aclOpts.AllowPlaceholders = false
	if _, err := RenderBundle(RenderBundleOptions{
		RepoRoot:     cfg.RepoRoot,
		OutputDir:    tmpDir,
		Environment:  profile.Name,
		Color:        standbyColor,
		DispatchMode: dispatchMode,
		RedisAddr:    cfg.RedisAddr,
		CanaryPolicy: cfg.CanaryPolicy,
		Manifest:     cfg.Manifest,
		ACLOptions:   aclOpts,
	}); err != nil {
		return report, err
	}
	aclBytes, err := os.ReadFile(filepath.Join(tmpDir, "users.acl")) //nolint:gosec // reads freshly rendered temp bundle
	if err != nil {
		return report, fmt.Errorf("read rendered users.acl before sync: %w", err)
	}
	if err := ValidateRenderedValkeyACL(string(aclBytes)); err != nil {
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

	if err := d.switchUpstream(ctx, cfg, profile, activeColor, previousReleaseDir, standbyColor, releaseDir); err != nil {
		_ = d.stopColorStack(ctx, cfg.SSHTarget, profile, standbyColor)
		report.ActiveColor = activeColor
		return report, fmt.Errorf("switch upstream to %s: %w", standbyColor, err)
	}

	postProbes, postOK := d.probePostCutover(ctx, cfg, profile, standbyColor)
	report.PostCutoverProbes = postProbes
	if !postOK {
		rollbackErr := d.rollbackToPrevious(ctx, cfg, profile, activeColor, previousReleaseDir, standbyColor)
		if rollbackErr != nil {
			report.RolledBack = false
			return report, fmt.Errorf("post-cutover probe failed and rollback to %s failed: %w", activeColor, rollbackErr)
		}
		report.RolledBack = true
		report.ActiveColor = activeColor
		return report, fmt.Errorf("post-cutover probe failed; automatically rolled back upstream to %s", activeColor)
	}

	drainDelay := cfg.DrainDelay
	if drainDelay == 0 {
		drainDelay = defaultDrainDelay
	}
	d.sleep(drainDelay)

	_ = d.stopColorStack(ctx, cfg.SSHTarget, profile, activeColor)
	report.ZeroDowntimeCutover = true
	report.ProductionAdmission = cfg.ProductionAdmission && profile.Name == EnvProduction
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
	if cfg.ProxyReloadTimeout < 0 {
		return EnvironmentProfile{}, "", errors.New("proxy reload timeout must not be negative")
	}
	if cfg.DrainDelay < 0 {
		return EnvironmentProfile{}, "", errors.New("drain delay must not be negative")
	}
	return profile, mode, nil
}

func validateLiveCutoverInputs(cfg RolloutConfig, profile EnvironmentProfile) error {
	if strings.TrimSpace(cfg.SSHTarget) == "" {
		return errors.New("ssh target is required when not running in --dry-run mode")
	}
	if strings.TrimSpace(cfg.ProxyReloadCommand) == "" {
		return errors.New("proxy reload command (--proxy-reload-cmd) is required for non-dry-run cutovers")
	}
	if cfg.ACLOptions.AllowPlaceholders {
		return errors.New("valkey acl placeholders are not permitted for non-dry-run cutovers")
	}
	if err := ValidateValkeyACLOptions(cfg.ACLOptions); err != nil {
		return err
	}
	if _, err := resolveLiveProbeURL(cfg, profile); err != nil {
		return err
	}
	if profile.Name == EnvProduction && strings.TrimSpace(cfg.RedisAddr) == "" {
		return errors.New("redis address (ORCHESTRA_REDIS_ADDR) is required for non-dry-run production cutovers")
	}
	return nil
}

func (d *BlueGreenDeployer) probeStandby(ctx context.Context, cfg RolloutConfig, profile EnvironmentProfile, color string) ([]ProbeResult, bool) {
	host, err := parseProbeHost(cfg.ProbeHost)
	if err != nil {
		return []ProbeResult{{
			Name:       probeNameServerReadyz,
			URL:        strings.TrimSpace(cfg.ProbeHost),
			StatusCode: 0,
			Passed:     false,
			Error:      err.Error(),
		}}, false
	}
	serverPort, relayPort, bridgePort := profile.PortsForColor(color)
	otlpGatewayPort := profile.OTLPGatewayPortForColor(color)
	targets := []struct {
		name string
		url  string
	}{
		{name: probeNameServerReadyz, url: buildHostPortURL(host, serverPort, probePathReadyz)},
		{name: probeNameRelayReadyz, url: buildHostPortURL(host, relayPort, probePathReadyz)},
		{name: probeNameBridgeReadyz, url: buildHostPortURL(host, bridgePort, probePathReadyz)},
		{name: probeNameOTLPGatewayReadyz, url: buildHostPortURL(host, otlpGatewayPort, probePathReadyz)},
	}
	results, httpOK := d.runProbes(ctx, cfg, targets)
	runnerRes := d.probeRunnerHealth(ctx, cfg, profile, color)
	results = append(results, runnerRes)
	return results, httpOK && runnerRes.Passed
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
