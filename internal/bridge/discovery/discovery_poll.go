package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"

	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

const (
	discoveryPollResultCompleted      = "completed"
	discoveryPollResultAdmissionError = "admission_error"
	discoveryPollResultDiscoveryError = "discovery_error"
)

type discoveryPollCycleReport struct {
	Kind                string                   `json:"kind"`
	SchemaVersion       string                   `json:"schema_version"`
	Cycle               int                      `json:"cycle"`
	StartedAt           string                   `json:"started_at"`
	CompletedAt         string                   `json:"completed_at"`
	DurationMS          int64                    `json:"duration_ms"`
	Result              string                   `json:"result"`
	ConsecutiveFailures int                      `json:"consecutive_failures"`
	Error               string                   `json:"error,omitempty"`
	Admission           *dispatchDiscoveryReport `json:"admission,omitempty"`
}

type discoveryPollCycleRunner func(context.Context) (dispatchDiscoveryReport, int, error)

type discoveryPollConfig struct {
	interval               time.Duration
	maxCycles              int
	maxConsecutiveFailures int
	now                    func() time.Time
	wait                   func(context.Context, time.Duration) error
}

func waitDiscoveryPollInterval(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type discoveryPollState struct {
	consecutiveFailures int
	hadFailure          bool
}

func validDiscoveryPollConfig(cfg discoveryPollConfig, runner discoveryPollCycleRunner) bool {
	return cfg.interval > 0 && cfg.maxCycles >= 0 && cfg.maxConsecutiveFailures >= 1 && cfg.now != nil && cfg.wait != nil && runner != nil
}

func discoveryPollExitCode(state discoveryPollState, finiteRun bool) int {
	if finiteRun && state.hadFailure {
		return 1
	}
	return 0
}

func (state *discoveryPollState) observe(failed bool) {
	if failed {
		state.consecutiveFailures++
		state.hadFailure = true
		return
	}
	state.consecutiveFailures = 0
}

func discoveryPollResult(runErr error, admissionCode int) (string, string) {
	if runErr != nil {
		return discoveryPollResultDiscoveryError, runErr.Error()
	}
	if admissionCode != 0 {
		return discoveryPollResultAdmissionError, ""
	}
	return discoveryPollResultCompleted, ""
}

func writeDiscoveryPollCycle(stdout io.Writer, report discoveryPollCycleReport) bool {
	data, err := json.Marshal(report)
	if err != nil {
		return false
	}
	_, err = stdout.Write(append(data, '\n'))
	return err == nil
}

func waitForNextDiscoveryPollCycle(ctx context.Context, cfg discoveryPollConfig, started, completed time.Time) error {
	delay := cfg.interval - completed.Sub(started)
	if delay <= 0 {
		return nil
	}
	return cfg.wait(ctx, delay)
}

func runDiscoveryPollLoop(ctx context.Context, cfg discoveryPollConfig, runner discoveryPollCycleRunner, stdout io.Writer) int {
	if !validDiscoveryPollConfig(cfg, runner) {
		return 1
	}
	state := discoveryPollState{}
	for cycle := 1; ; cycle++ {
		if ctx.Err() != nil {
			return discoveryPollExitCode(state, cfg.maxCycles != 0)
		}
		started := cfg.now()
		admission, admissionCode, runErr := runner(ctx)
		completed := cfg.now()
		result, errorText := discoveryPollResult(runErr, admissionCode)
		failed := runErr != nil || admissionCode != 0
		state.observe(failed)
		report := discoveryPollCycleReport{
			Kind:                "chef.bridge.discovery_poll_cycle",
			SchemaVersion:       "1.0",
			Cycle:               cycle,
			StartedAt:           started.UTC().Format(time.RFC3339Nano),
			CompletedAt:         completed.UTC().Format(time.RFC3339Nano),
			DurationMS:          max(completed.Sub(started).Milliseconds(), 0),
			Result:              result,
			ConsecutiveFailures: state.consecutiveFailures,
			Error:               errorText,
		}
		if runErr == nil {
			report.Admission = &admission
		}
		if !writeDiscoveryPollCycle(stdout, report) {
			return 1
		}
		if state.consecutiveFailures >= cfg.maxConsecutiveFailures {
			return 1
		}
		if cfg.maxCycles != 0 && cycle >= cfg.maxCycles {
			return discoveryPollExitCode(state, cfg.maxCycles != 0)
		}
		if err := waitForNextDiscoveryPollCycle(ctx, cfg, started, completed); err != nil {
			if ctx.Err() != nil {
				return discoveryPollExitCode(state, cfg.maxCycles != 0)
			}
			return 1
		}
	}
}

func validateDiscoveryCommandPath(path string) error {
	return bridgecontrol.ValidateExactExecutableCommandPath("discovery command", path)
}

func executeDiscoveryCommand(ctx context.Context, commandPath string) (*sourceDiscoveryReport, error) {
	cmd := exec.CommandContext(ctx, commandPath)
	configureDiscoveryProcessGroup(cmd)
	cmd.Cancel = func() error { return killDiscoveryProcessGroup(cmd) }
	cmd.WaitDelay = time.Second
	cmd.Env = bridgecontrol.CredentialScrubbedEnv(os.Environ())
	stdout := &bridgecontrol.BoundedWriter{Limit: bridgepolicy.MaxDiscoveryReportBytes}
	cmd.Stdout = stdout
	cmd.Stderr = io.Discard
	runErr := cmd.Run()
	if stdout.Overflow {
		return nil, errors.New("discovery command stdout exceeded the bounded report size")
	}
	if runErr != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, fmt.Errorf("discovery command exceeded its bounded timeout: %w", ctx.Err())
		}
		return nil, fmt.Errorf("discovery command failed: %w", runErr)
	}
	report, err := parseSourceDiscoveryReport(stdout.Buf.Bytes())
	if err != nil {
		return nil, fmt.Errorf("parse discovery command output: %w", err)
	}
	return report, nil
}

type pollDiscoveryOptions struct {
	policyPath             string
	discoveryCommand       string
	target                 string
	githubAPIURL           string
	githubTokenFile        string
	routeInventory         string
	classifierCommand      string
	interval               time.Duration
	discoveryTimeout       time.Duration
	controlTimeout         time.Duration
	maxCycles              int
	maxConsecutiveFailures int
}

func parsePollDiscoveryOptions(args []string, stderr io.Writer) (pollDiscoveryOptions, int) {
	opts := pollDiscoveryOptions{}
	fs := bridgecontrol.NewFlagSet("poll-discovery", stderr)
	policyPath := fs.String("policy", "", "path to the Class-C canary selector policy JSON (required)")
	discoveryCommand := fs.String("discovery-command", "", "absolute path to the ci-runners read-only discovery command wrapper emitting report JSON on stdout (required)")
	endpointFlag := fs.String("endpoint", "", "control-plane jobs endpoint or base URL (overrides "+bridgecontrol.EnvControlEndpoint+")")
	githubAPIURL := fs.String("github-api-url", "", "GitHub REST API base URL used to re-resolve exact commit trees (required)")
	githubTokenFile := fs.String("github-token-file", "", "file containing the GitHub API token used for exact tree readback (required)")
	routeInventory := fs.String("route-inventory", "", "path to the ci-runners inventory/workflow-routing.json contract mirror (required)")
	classifierCommand := fs.String("classifier-command", "", "absolute path to the ci-runners exact workflow classification command wrapper (required)")
	interval := fs.Duration("interval", 0, "delay between discovery cycle start times (required)")
	discoveryTimeout := fs.Duration("discovery-timeout", 0, "bounded discovery command budget per cycle (required)")
	controlTimeout := fs.Duration("control-timeout", 30*time.Second, "overall admission control and GitHub readback budget per cycle")
	maxCycles := fs.Int("max-cycles", 0, "stop after this many cycles; zero means run until interrupted")
	maxConsecutiveFailures := fs.Int("max-consecutive-failures", 0, "fail the loop after this many consecutive failed cycles (required)")
	if code := bridgecontrol.ParseFlags(fs, args); code >= 0 {
		return opts, code
	}
	if fs.NArg() != 0 {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: unexpected arguments: %v\n", fs.Args())
		return opts, 1
	}
	missing := []string{}
	for name, value := range map[string]string{
		"--policy":             *policyPath,
		"--discovery-command":  strings.TrimSpace(*discoveryCommand),
		"--github-api-url":     strings.TrimSpace(*githubAPIURL),
		"--github-token-file":  strings.TrimSpace(*githubTokenFile),
		"--route-inventory":    strings.TrimSpace(*routeInventory),
		"--classifier-command": strings.TrimSpace(*classifierCommand),
	} {
		if value == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) != 0 {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: missing required flags: %s\n", strings.Join(missing, ", "))
		return opts, 1
	}
	if !bridgecontrol.SecureGitHubAPIURL(strings.TrimSpace(*githubAPIURL)) {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: --github-api-url must use https, or http only on loopback for tests\n")
		return opts, 1
	}
	endpoint := strings.TrimSpace(*endpointFlag)
	if endpoint == "" {
		endpoint = os.Getenv(bridgecontrol.EnvControlEndpoint)
	}
	if endpoint == "" {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: endpoint is required (set --endpoint or %s)\n", bridgecontrol.EnvControlEndpoint)
		return opts, 1
	}
	target, err := bridgecontrol.CanonicalJobsEndpoint(endpoint)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: %v\n", err)
		return opts, 1
	}
	if *interval <= 0 {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: --interval must be positive\n")
		return opts, 1
	}
	if *discoveryTimeout <= 0 {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: --discovery-timeout must be positive\n")
		return opts, 1
	}
	if *controlTimeout <= 0 {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: --control-timeout must be positive\n")
		return opts, 1
	}
	if *maxCycles < 0 {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: --max-cycles must not be negative\n")
		return opts, 1
	}
	if *maxConsecutiveFailures < 1 {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: --max-consecutive-failures must be positive\n")
		return opts, 1
	}
	opts.policyPath = *policyPath
	opts.discoveryCommand = strings.TrimSpace(*discoveryCommand)
	opts.target = target
	opts.githubAPIURL = strings.TrimSpace(*githubAPIURL)
	opts.githubTokenFile = strings.TrimSpace(*githubTokenFile)
	opts.routeInventory = strings.TrimSpace(*routeInventory)
	opts.classifierCommand = strings.TrimSpace(*classifierCommand)
	opts.interval = *interval
	opts.discoveryTimeout = *discoveryTimeout
	opts.controlTimeout = *controlTimeout
	opts.maxCycles = *maxCycles
	opts.maxConsecutiveFailures = *maxConsecutiveFailures
	return opts, -1
}

func CmdPollDiscovery(args []string, stdout, stderr io.Writer) int {
	opts, code := parsePollDiscoveryOptions(args, stderr)
	if code >= 0 {
		return code
	}
	if err := validateDiscoveryCommandPath(opts.discoveryCommand); err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: %v\n", err)
		return 1
	}
	policy, err := bridgepolicy.LoadCanaryPolicy(opts.policyPath)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: %v\n", err)
		return 1
	}
	inventory, err := bridgepolicy.LoadDirectRouteInventory(opts.routeInventory)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: %v\n", err)
		return 1
	}
	token, err := bridgecontrol.ReadSecretFile(opts.githubTokenFile)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: read github token file: %v\n", err)
		return 1
	}
	resolver, err := githubbridge.NewChecksClient(opts.githubAPIURL, string(token), bridgecontrol.Version(), opts.controlTimeout)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: configure github commit tree resolver: %v\n", err)
		return 1
	}
	classifier, err := bridgeworkflow.NewCommandWorkflowClassifier(opts.classifierCommand, string(token))
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: configure workflow classifier: %v\n", err)
		return 1
	}
	client, err := bridgecontrol.NewControlClient(opts.controlTimeout)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: configure control client: %v\n", err)
		return 1
	}
	obsRuntime, err := observability.NewRuntimeFromEnv("bridge", bridgecontrol.Version(), "", stderr)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge poll-discovery: observability: %v\n", err)
		return 1
	}
	defer func() {
		drainCtx, drainCancel := context.WithTimeout(context.Background(), opts.controlTimeout)
		_ = obsRuntime.Shutdown(drainCtx)
		drainCancel()
	}()
	runner := newPollDiscoveryRunner(opts, policy, resolver, classifier, inventory, client, token, obsRuntime, stderr)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runDiscoveryPollLoop(ctx, discoveryPollConfig{
		interval:               opts.interval,
		maxCycles:              opts.maxCycles,
		maxConsecutiveFailures: opts.maxConsecutiveFailures,
		now:                    clock.Now,
		wait:                   waitDiscoveryPollInterval,
	}, runner, stdout)
}

func newPollDiscoveryRunner(
	opts pollDiscoveryOptions,
	policy *bridgepolicy.CanaryPolicy,
	resolver bridgepolicy.CommitTreeResolver,
	classifier bridgeworkflow.WorkflowClassifier,
	inventory *bridgepolicy.DirectRouteInventory,
	client *httpclient.Client,
	token []byte,
	obsRuntime *observability.Runtime,
	stderr io.Writer,
) discoveryPollCycleRunner {
	return func(ctx context.Context) (dispatchDiscoveryReport, int, error) {
		cycleCtx, finishSpan := obsRuntime.StartSpan(ctx, "bridge.poll_discovery")
		var out dispatchDiscoveryReport
		admissionCode := 0
		runErr := observability.RunWorkerErr(cycleCtx, obsRuntime.Tracker, obsRuntime.Logger, "bridge_poll_discovery", func(workerCtx context.Context) error {
			discoveryCtx, discoveryCancel := context.WithTimeout(workerCtx, opts.discoveryTimeout)
			report, err := executeDiscoveryCommand(discoveryCtx, opts.discoveryCommand)
			discoveryCancel()
			if err != nil {
				observability.AddBreadcrumb(workerCtx, "bridge.discovery", "discovery command failed", nil)
				return errors.New(bridgecontrol.Redact(err.Error(), string(token)))
			}
			admissionCtx, admissionCancel := context.WithTimeout(workerCtx, opts.controlTimeout)
			reconciliation, reconciliationErr := reconcileDiscoveryPullRequestJobs(admissionCtx, "poll-discovery", report, opts.target, client, stderr)
			if reconciliationErr != nil {
				admissionCancel()
				observability.AddBreadcrumb(workerCtx, "bridge.discovery", "reconciliation failed", nil)
				observability.CaptureError(workerCtx, reconciliationErr)
				out = dispatchDiscoveryReport{
					Kind:                "chef.bridge.discovery_admission",
					SchemaVersion:       "1.0",
					DiscoveryObservedAt: report.ObservedAt,
					Items:               []discoveryAdmissionItem{},
					Reconciliation:      &reconciliation,
				}
				admissionCode = 1
				return nil
			}
			out, admissionCode = executeDiscoveryAdmissions(admissionCtx, policy, report, resolver, classifier, inventory, opts.target, client, stderr)
			admissionCancel()
			out.Reconciliation = &reconciliation
			return nil
		})
		if runErr != nil || admissionCode != 0 {
			finishSpan(500)
		} else {
			finishSpan(200)
		}
		if runErr != nil {
			return dispatchDiscoveryReport{}, 1, runErr
		}
		return out, admissionCode, nil
	}
}
