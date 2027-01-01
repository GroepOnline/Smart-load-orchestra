package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/deploy"
	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/release"
)

func runDeploy(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printDeployUsage(stderr)
		return 2
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "-h", "--help", "help":
		printDeployUsage(stdout)
		return 0
	case "assemble-manifest":
		return runDeployAssembleManifest(rest, stdout, stderr)
	case "verify-images":
		return runDeployVerifyImages(rest, stdout, stderr)
	case "render-acl":
		return runDeployRenderACL(rest, stdout, stderr)
	case "render-env":
		return runDeployRenderEnv(rest, stdout, stderr)
	case "rollout":
		return runDeployRollout(rest, false, stdout, stderr)
	case "promote":
		return runDeployRollout(rest, true, stdout, stderr)
	case "verify-staging":
		return runDeployVerifyReport(rest, deploy.EnvStaging, stdout, stderr)
	case "verify-production":
		return runDeployVerifyReport(rest, deploy.EnvProduction, stdout, stderr)
	default:
		_, _ = fmt.Fprintf(stderr, "deploy: unknown action %q\n", sub)
		printDeployUsage(stderr)
		return 2
	}
}

func printDeployUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "Usage: slo-tool deploy <action> [flags]")
	_, _ = fmt.Fprintln(w, "Actions:")
	_, _ = fmt.Fprintln(w, "  assemble-manifest  Combine per-service OCI digest JSON files into a 4-image manifest")
	_, _ = fmt.Fprintln(w, "  verify-images      Verify SLSA provenance and sha256 digests for all four OCI images")
	_, _ = fmt.Fprintln(w, "  render-acl         Render Valkey users.acl from configs/valkey-acl.json including acl_exec")
	_, _ = fmt.Fprintln(w, "  render-env         Render an environment Compose bundle (.env, users.acl, configs)")
	_, _ = fmt.Fprintln(w, "  rollout            Execute a blue-green Compose rollout with readiness probes and rollback")
	_, _ = fmt.Fprintln(w, "  promote            Promote verified staging digests to production with production_admission=true")
	_, _ = fmt.Fprintln(w, "  verify-staging     Independently verify a live non-dry-run staging rollout report")
	_, _ = fmt.Fprintln(w, "  verify-production  Independently verify a live non-dry-run production admission report")
}

func runDeployAssembleManifest(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("deploy assemble-manifest", stderr)
	inputDir := fs.String("input-dir", "", "Directory containing per-service digest JSON files")
	output := fs.String("output", "", "Destination path for canonical oci-images-manifest.json")
	repo := fs.String("repo", "", "GitHub repository in owner/repo format")
	tag := fs.String("tag", "", "Immutable release tag")
	version := fs.String("version", "", "Release SemVer without leading v")
	targetSHA := fs.String("target-sha", "", "Peeled 40-hex commit SHA")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if anyEmpty(*inputDir, *output, *repo, *tag, *version, *targetSHA) {
		_, _ = fmt.Fprintln(stderr, "deploy assemble-manifest: --input-dir, --output, --repo, --tag, --version, and --target-sha are required")
		return 2
	}
	manifest, err := deploy.AssembleManifestFromDir(*inputDir, *repo, *tag, *version, *targetSHA)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "deploy assemble-manifest: %v\n", err)
		return 1
	}
	if err := deploy.WriteManifest(*output, manifest); err != nil {
		_, _ = fmt.Fprintf(stderr, "deploy assemble-manifest: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "wrote 4-service OCI manifest %s for %s (%s)\n", *output, manifest.Tag, manifest.TargetSHA)
	return 0
}

func runDeployVerifyImages(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("deploy verify-images", stderr)
	manifestPath := fs.String("manifest", "", "Path to canonical oci-images-manifest.json")
	signerWorkflow := fs.String("signer-workflow", "", "Expected signer workflow in owner/repo/.github/workflows/<file> format")
	allowLegacy := fs.Bool("allow-legacy-receipt", false, "Allow signed default-branch legacy target-source receipts")
	trustedRoot := fs.String("trusted-root", "", "Optional Sigstore trusted_root.json path")
	apiURL := fs.String("api-url", "", "Optional GitHub API base URL override")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if strings.TrimSpace(*manifestPath) == "" {
		_, _ = fmt.Fprintln(stderr, "deploy verify-images: --manifest is required")
		return 2
	}
	manifest, err := deploy.LoadManifest(*manifestPath)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "deploy verify-images: %v\n", err)
		return 1
	}
	attCfg := buildDeployAttestationConfig(manifest, *signerWorkflow, *allowLegacy, *trustedRoot, *apiURL)
	if err := deploy.VerifyManifestAttestations(context.Background(), manifest, attCfg, nil, stderr); err != nil {
		_, _ = fmt.Fprintf(stderr, "deploy verify-images: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "verified SLSA provenance for all 4 OCI images in %s\n", manifest.Tag)
	return 0
}

func runDeployRenderACL(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("deploy render-acl", stderr)
	aclConfig := fs.String("acl-config", "configs/valkey-acl.json", "Path to configs/valkey-acl.json")
	output := fs.String("output", "", "Optional output path for users.acl (prints to stdout if empty)")
	serverHash := fs.String("server-hash", "", "SHA-256 hex password hash for orchestra_server (required unless --allow-placeholders)")
	relayHash := fs.String("relay-hash", "", "SHA-256 hex password hash for orchestra_relay (required unless --allow-placeholders)")
	healthHash := fs.String("health-hash", "", "SHA-256 hex password hash for health check user (required unless --allow-placeholders)")
	controlHash := fs.String("control-hash", "", "SHA-256 hex password hash for orchestra_control (when --per-plane-users)")
	nodeHash := fs.String("node-hash", "", "SHA-256 hex password hash for orchestra_node (when --per-plane-users)")
	telemetryHash := fs.String("telemetry-hash", "", "SHA-256 hex password hash for orchestra_telemetry (when --per-plane-users)")
	perPlane := fs.Bool("per-plane-users", false, "Also emit dedicated orchestra_control, orchestra_node, and orchestra_telemetry users")
	allowPlaceholders := fs.Bool("allow-placeholders", false, "Allow template-only @*_HASH@ placeholders when password hashes are empty")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	rendered, err := deploy.RenderValkeyACLFromFile(*aclConfig, deploy.ValkeyACLOptions{
		ServerPasswordHash:    *serverHash,
		RelayPasswordHash:     *relayHash,
		HealthPasswordHash:    *healthHash,
		PerPlaneUsers:         *perPlane,
		ControlPasswordHash:   *controlHash,
		NodePasswordHash:      *nodeHash,
		TelemetryPasswordHash: *telemetryHash,
		AllowPlaceholders:     *allowPlaceholders,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "deploy render-acl: %v\n", err)
		return 1
	}
	if strings.TrimSpace(*output) == "" {
		_, _ = io.WriteString(stdout, rendered)
		return 0
	}
	if dir := filepath.Dir(*output); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			_, _ = fmt.Fprintf(stderr, "deploy render-acl: create dir: %v\n", err)
			return 1
		}
	}
	if err := os.WriteFile(*output, []byte(rendered), 0o600); err != nil {
		_, _ = fmt.Fprintf(stderr, "deploy render-acl: write %s: %v\n", *output, err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "rendered %s\n", *output)
	return 0
}

func runDeployRenderEnv(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("deploy render-env", stderr)
	repoRoot := fs.String("repo-root", ".", "Repository root directory")
	manifestPath := fs.String("manifest", "", "Path to canonical oci-images-manifest.json")
	outputDir := fs.String("output-dir", "", "Destination bundle directory")
	envName := fs.String("env", deploy.EnvStaging, "Target environment (dev, staging, production)")
	color := fs.String("color", deploy.ColorBlue, "Target blue-green color (blue or green)")
	dispatchMode := fs.String("dispatch-mode", "", "Dispatch mode override (shadow or active)")
	audience := fs.String("audience", "", "Optional auth audience override")
	oidcIssuer := fs.String("oidc-issuer", "", "Optional OIDC issuer override")
	redisAddr := fs.String("redis-addr", "", "External Valkey/Redis address emitted as ORCHESTRA_REDIS_ADDR (required for production)")
	canaryPolicy := fs.String("canary-policy", deploy.DefaultCanaryPolicy, "Canary policy filename under configs/canary/")
	serverHash := fs.String("server-hash", "", "SHA-256 hex password hash for orchestra_server (or ORCHESTRA_VALKEY_SERVER_HASH)")
	relayHash := fs.String("relay-hash", "", "SHA-256 hex password hash for orchestra_relay (or ORCHESTRA_VALKEY_RELAY_HASH)")
	healthHash := fs.String("health-hash", "", "SHA-256 hex password hash for health check user (or ORCHESTRA_VALKEY_HEALTH_HASH)")
	allowPlaceholders := fs.Bool("allow-placeholders", false, "Allow template-only @*_HASH@ placeholders when password hashes are empty")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if anyEmpty(*manifestPath, *outputDir) {
		_, _ = fmt.Fprintln(stderr, "deploy render-env: --manifest and --output-dir are required")
		return 2
	}
	manifest, err := deploy.LoadManifest(*manifestPath)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "deploy render-env: %v\n", err)
		return 1
	}
	profile, err := deploy.RenderBundle(deploy.RenderBundleOptions{
		RepoRoot:     *repoRoot,
		OutputDir:    *outputDir,
		Environment:  *envName,
		Color:        *color,
		DispatchMode: *dispatchMode,
		Audience:     *audience,
		OIDCIssuer:   *oidcIssuer,
		RedisAddr:    *redisAddr,
		CanaryPolicy: *canaryPolicy,
		Manifest:     manifest,
		ACLOptions: deploy.ValkeyACLOptions{
			ServerPasswordHash: stringOrEnv(*serverHash, "ORCHESTRA_VALKEY_SERVER_HASH"),
			RelayPasswordHash:  stringOrEnv(*relayHash, "ORCHESTRA_VALKEY_RELAY_HASH"),
			HealthPasswordHash: stringOrEnv(*healthHash, "ORCHESTRA_VALKEY_HEALTH_HASH"),
			AllowPlaceholders:  *allowPlaceholders,
		},
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "deploy render-env: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "rendered %s (%s) bundle into %s\n", profile.Name, *color, *outputDir)
	return 0
}

func runDeployRollout(args []string, promote bool, stdout, stderr io.Writer) int {
	cmdName := "deploy rollout"
	defaultEnv := deploy.EnvStaging
	defaultDispatch := ""
	if promote {
		cmdName = "deploy promote"
		defaultEnv = deploy.EnvProduction
		defaultDispatch = deploy.DispatchActive
	}
	fs := newFlagSet(cmdName, stderr)
	repoRoot := fs.String("repo-root", ".", "Repository root directory")
	manifestPath := fs.String("manifest", "", "Path to canonical oci-images-manifest.json")
	envName := fs.String("env", defaultEnv, "Target environment (dev, staging, production)")
	dispatchMode := fs.String("dispatch-mode", defaultDispatch, "Dispatch mode (shadow or active)")
	redisAddr := fs.String("redis-addr", "", "External Valkey/Redis address emitted as ORCHESTRA_REDIS_ADDR (required for production)")
	canaryPolicy := fs.String("canary-policy", deploy.DefaultCanaryPolicy, "Canary policy filename under configs/canary/")
	sshTarget := fs.String("ssh-target", "", "Remote SSH target (e.g. ubuntu@host)")
	probeHost := fs.String("probe-host", "http://127.0.0.1", "Base URL host for standby readiness probes")
	liveProbeURL := fs.String("live-probe-url", "", "Explicit URL for post-cutover live readiness probe (required for production)")
	proxyReloadCmd := fs.String("proxy-reload-cmd", "", "Remote SSH command executed to reload the ingress proxy on cutover and rollback (required for live cutovers)")
	proxyReloadTimeout := fs.Duration("proxy-reload-timeout", 15*time.Second, "Timeout for the ingress proxy reload command")
	drainDelay := fs.Duration("drain-delay", 5*time.Second, "Graceful drain delay after post-cutover verification before stopping the previous stack")
	valkeyServerHash := fs.String("valkey-server-hash", "", "SHA-256 hex password hash for orchestra_server (required for live cutovers; or ORCHESTRA_VALKEY_SERVER_HASH)")
	valkeyRelayHash := fs.String("valkey-relay-hash", "", "SHA-256 hex password hash for orchestra_relay (required for live cutovers; or ORCHESTRA_VALKEY_RELAY_HASH)")
	valkeyHealthHash := fs.String("valkey-health-hash", "", "SHA-256 hex password hash for health check user (required for live cutovers; or ORCHESTRA_VALKEY_HEALTH_HASH)")
	stagingReport := fs.String("staging-report", "", "Path to verified staging rollout report (required for production promotion)")
	outputReport := fs.String("output", "", "Optional output JSON path for rollout verification report")
	summaryPath := fs.String("summary-file", os.Getenv("GITHUB_STEP_SUMMARY"), "Optional Markdown workflow summary file")
	signerWorkflow := fs.String("signer-workflow", "", "Expected signer workflow in owner/repo/.github/workflows/<file> format")
	allowLegacy := fs.Bool("allow-legacy-receipt", false, "Allow signed default-branch legacy target-source receipts")
	trustedRoot := fs.String("trusted-root", "", "Optional Sigstore trusted_root.json path")
	apiURL := fs.String("api-url", "", "Optional GitHub API base URL override")
	dryRun := fs.Bool("dry-run", false, "Verify attestations and emit report without SSH cutover")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if strings.TrimSpace(*manifestPath) == "" {
		_, _ = fmt.Fprintf(stderr, "%s: --manifest is required\n", cmdName)
		return 2
	}
	if promote && strings.TrimSpace(*stagingReport) == "" {
		_, _ = fmt.Fprintf(stderr, "%s: --staging-report is required for production promotion\n", cmdName)
		return 2
	}
	manifest, err := deploy.LoadManifest(*manifestPath)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "%s: %v\n", cmdName, err)
		return 1
	}
	deployer := &deploy.BlueGreenDeployer{Stderr: stderr}
	report, err := deployer.Rollout(context.Background(), deploy.RolloutConfig{
		RepoRoot:           *repoRoot,
		Environment:        *envName,
		DispatchMode:       *dispatchMode,
		RedisAddr:          *redisAddr,
		CanaryPolicy:       *canaryPolicy,
		SSHTarget:          *sshTarget,
		ProbeHost:          *probeHost,
		LiveProbeURL:       *liveProbeURL,
		ProxyReloadCommand: *proxyReloadCmd,
		ProxyReloadTimeout: *proxyReloadTimeout,
		DrainDelay:         *drainDelay,
		Manifest:           manifest,
		ACLOptions: deploy.ValkeyACLOptions{
			ServerPasswordHash: stringOrEnv(*valkeyServerHash, "ORCHESTRA_VALKEY_SERVER_HASH"),
			RelayPasswordHash:  stringOrEnv(*valkeyRelayHash, "ORCHESTRA_VALKEY_RELAY_HASH"),
			HealthPasswordHash: stringOrEnv(*valkeyHealthHash, "ORCHESTRA_VALKEY_HEALTH_HASH"),
		},
		Attestation:         buildDeployAttestationConfig(manifest, *signerWorkflow, *allowLegacy, *trustedRoot, *apiURL),
		StagingReportPath:   *stagingReport,
		OutputReportPath:    *outputReport,
		SummaryPath:         *summaryPath,
		DryRun:              *dryRun,
		ProductionAdmission: promote && !*dryRun,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "%s: %v\n", cmdName, err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "%s complete: env=%s color=%s dispatch=%s dry_run=%t production_admission=%t\n",
		cmdName, report.Environment, report.ActiveColor, report.DispatchMode, report.DryRun, report.ProductionAdmission)
	return 0
}

func runDeployVerifyReport(args []string, env string, stdout, stderr io.Writer) int {
	cmdName := "deploy verify-" + env
	fs := newFlagSet(cmdName, stderr)
	manifestPath := fs.String("manifest", "", "Path to canonical oci-images-manifest.json")
	reportPath := fs.String("report", "", "Path to rollout verification report JSON")
	stagingReportPath := fs.String("staging-report", "", "Alias for --report when verifying staging reports")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	resolvedReport := strings.TrimSpace(*reportPath)
	if resolvedReport == "" {
		resolvedReport = strings.TrimSpace(*stagingReportPath)
	}
	if strings.TrimSpace(*manifestPath) == "" || resolvedReport == "" {
		_, _ = fmt.Fprintf(stderr, "%s: --manifest and --report are required\n", cmdName)
		return 2
	}
	manifest, err := deploy.LoadManifest(*manifestPath)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "%s: %v\n", cmdName, err)
		return 1
	}
	if env == deploy.EnvProduction {
		err = deploy.VerifyProductionReport(resolvedReport, manifest)
	} else {
		err = deploy.VerifyStagingReportForPromotion(resolvedReport, manifest)
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "%s: %v\n", cmdName, err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "%s verified: env=%s tag=%s sha=%s\n", cmdName, env, manifest.Tag, manifest.TargetSHA)
	return 0
}

func buildDeployAttestationConfig(m deploy.ImageManifest, signerWorkflow string, allowLegacy bool, trustedRoot, apiURL string) release.AttestationConfig {
	token := os.Getenv("GH_TOKEN")
	if token == "" {
		token = os.Getenv("GITHUB_TOKEN")
	}
	return release.AttestationConfig{
		Repo:               m.Repository,
		Tag:                m.Tag,
		SourceSHA:          m.TargetSHA,
		AllowLegacyReceipt: allowLegacy,
		SignerWorkflow:     signerWorkflow,
		TrustedRootFile:    trustedRoot,
		Actor:              os.Getenv("GITHUB_ACTOR"),
		Token:              token,
		APIBaseURL:         apiURL,
	}
}

func stringOrEnv(flagVal, envKey string) string {
	if strings.TrimSpace(flagVal) != "" {
		return flagVal
	}
	return os.Getenv(envKey)
}
