// Command chef-runner is the headless workload runner entrypoint supporting
// one-shot execution (--run-attempt, --run-next) and continuous background
// worker operation (--daemon).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/coder/websocket"
)

// version is stamped at build time via -ldflags "-X main.version=...".
var version = "dev"

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

// report writes CLI output; a failed write to stdout/stderr has no recovery
// path, so the result is discarded explicitly.
func report(w io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(w, format, args...)
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs, flags := newRunnerFlagSet(stderr)

	if err := fs.Parse(args); err != nil {
		// -h/--help is a successful request for usage, not a flag error.
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if code, done := validateRunnerInvocation(fs, *flags.runAttempt, *flags.runNext, *flags.daemonMode, *flags.showVersion, *flags.checkPSI, *flags.validateTimers, *flags.enroll.enabled, stderr); done {
		return code
	}

	oauthIn := flags.oauthInput()

	switch {
	case *flags.showVersion:
		report(stdout, "chef-runner %s\n", version)
		return 0
	case *flags.checkPSI:
		return checkPSIAction(*flags.psiRoot, stdout, stderr)
	case *flags.enroll.enabled:
		return runEnrollAction(fs, stdout, stderr, *flags.nodeEndpoints, *flags.tokenFile, oauthIn,
			*flags.cpuMillis, *flags.memoryBytes, *flags.diskBytes, *flags.nodeResponseBytes, flags.enroll)
	case *flags.daemonMode:
		return runDaemonAction(fs, stdin, stdout, stderr, *flags.nodeEndpoints, *flags.systemID, *flags.tokenFile, oauthIn,
			*flags.cpuMillis, *flags.memoryBytes, *flags.diskBytes, *flags.availableSlots,
			*flags.timersJSON, *flags.timersFile, *flags.hbMS, *flags.acceptMS, *flags.runningMS, *flags.reaperMS, *flags.failoverMS, *flags.marginMS, *flags.outputDrainMS, *flags.bufferBytes, *flags.nodeResponseBytes,
			flags.derivationInput(), flags.artifacts.input(), fs.Args())
	case *flags.runAttempt != "" || *flags.runNext:
		return runAttemptAction(fs, stdin, stdout, stderr, *flags.runAttempt, *flags.nodeEndpoints, *flags.systemID, *flags.tokenFile, oauthIn,
			*flags.cpuMillis, *flags.memoryBytes, *flags.diskBytes, *flags.availableSlots,
			*flags.timersJSON, *flags.timersFile, *flags.hbMS, *flags.acceptMS, *flags.runningMS, *flags.reaperMS, *flags.failoverMS, *flags.marginMS, *flags.outputDrainMS, *flags.bufferBytes, *flags.nodeResponseBytes, *flags.runNext,
			flags.derivationInput(), flags.artifacts.input(), fs.Args())
	default:
		return validateTimersAction(fs, stdin, *flags.timersJSON, *flags.timersFile,
			*flags.hbMS, *flags.acceptMS, *flags.runningMS, *flags.reaperMS, *flags.failoverMS, *flags.marginMS, *flags.outputDrainMS, *flags.bufferBytes, *flags.nodeResponseBytes,
			stdout, stderr)
	}
}

func validateRunnerInvocation(fs *flag.FlagSet, runAttempt string, runNext, daemonMode, showVersion, checkPSI, validateTimers, enrollMode bool, stderr io.Writer) (int, bool) {
	executes := runAttempt != "" || runNext || daemonMode
	if fs.NArg() > 0 && !executes {
		report(stderr, "chef-runner: unexpected argument %q\n", fs.Arg(0))
		fs.Usage()
		return 2, true
	}
	actions := countRunnerActions(showVersion, checkPSI, validateTimers, runAttempt != "", runNext, daemonMode, enrollMode)
	if actions == 0 {
		report(stderr, "chef-runner: an action flag is required: --version, --check-psi, --validate-timers, --enroll, --run-attempt, --run-next or --daemon\n")
		fs.Usage()
		return 2, true
	}
	if actions > 1 {
		report(stderr, "chef-runner: action flags are mutually exclusive\n")
		fs.Usage()
		return 2, true
	}
	if err := validateEnrollOnlyFlags(fs, enrollMode); err != nil {
		report(stderr, "chef-runner: %v\n", err)
		fs.Usage()
		return 2, true
	}
	if err := validateArtifactOnlyFlags(fs, executes); err != nil {
		report(stderr, "chef-runner: %v\n", err)
		fs.Usage()
		return 2, true
	}
	return 0, false
}

func countRunnerActions(actions ...bool) int {
	count := 0
	for _, set := range actions {
		if set {
			count++
		}
	}
	return count
}

func checkPSIAction(root string, stdout, stderr io.Writer) int {
	snap, err := runtime.NewPSIReader(root).Read()
	result := struct {
		Available bool              `json:"available"`
		Error     string            `json:"error,omitempty"`
		CPU       *runtime.PSIStats `json:"cpu,omitempty"`
		Memory    *runtime.PSIStats `json:"memory,omitempty"`
		IO        *runtime.PSIStats `json:"io,omitempty"`
	}{Available: err == nil}
	if err != nil {
		result.Error = err.Error()
	} else {
		result.CPU = &snap.CPU
		result.Memory = &snap.Memory
		result.IO = &snap.IO
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if encErr := enc.Encode(result); encErr != nil {
		report(stderr, "chef-runner: encode psi report: %v\n", encErr)
		return 1
	}
	if err != nil {
		return 1
	}
	return 0
}

func validateTimersAction(fs *flag.FlagSet, stdin io.Reader, timersJSON, timersFile string,
	hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes int64,
	stdout, stderr io.Writer) int {

	policy, source, err := loadTimersPolicy(fs, stdin, timersJSON, timersFile,
		hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes)
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		return 2
	}

	verr := policy.Validate()
	result := struct {
		Valid      bool     `json:"valid"`
		Source     string   `json:"source"`
		Violations []string `json:"violations,omitempty"`
	}{Valid: verr == nil, Source: source}
	if verr != nil {
		if pe, ok := verr.(*runtime.PolicyError); ok {
			result.Violations = pe.Violations
		} else {
			result.Violations = []string{verr.Error()}
		}
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if encErr := enc.Encode(result); encErr != nil {
		report(stderr, "chef-runner: encode timers report: %v\n", encErr)
		return 1
	}
	if verr != nil {
		return 1
	}
	return 0
}

func policyLimitValue(data []byte, name, unit string) int64 {
	var doc struct {
		Limits []struct {
			Name  string `json:"name"`
			Value int64  `json:"value"`
			Unit  string `json:"unit"`
		} `json:"limits"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return 0
	}
	for _, limit := range doc.Limits {
		if limit.Name == name && limit.Unit == unit {
			return limit.Value
		}
	}
	return 0
}

func decodeTimersPolicy(data []byte) (runtime.RuntimePolicy, error) {
	var policy runtime.RuntimePolicy
	if err := json.Unmarshal(data, &policy); err != nil {
		return policy, err
	}
	if policy.OutputDrainTimeoutMs == 0 {
		policy.OutputDrainTimeoutMs = policyLimitValue(data, "command_output_drain", "milliseconds")
	}
	if policy.NodeMaxResponseBytes == 0 {
		policy.NodeMaxResponseBytes = policyLimitValue(data, "node_response_body", "bytes")
	}
	return policy, nil
}

func loadTimersPolicy(fs *flag.FlagSet, stdin io.Reader, timersJSON, timersFile string,
	hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes int64) (runtime.RuntimePolicy, string, error) {

	var flagGiven bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "heartbeat-interval-ms", "accept-ttl-ms", "running-lease-ttl-ms",
			"reaper-interval-ms", "failover-budget-ms", "self-fence-margin-ms", "output-drain-timeout-ms", "offline-log-buffer-bytes", "node-max-response-bytes":
			flagGiven = true
		}
	})

	var policy runtime.RuntimePolicy
	var source string

	jsonGiven := timersJSON != "" || timersFile != ""

	switch {
	case jsonGiven && flagGiven:
		return policy, "", fmt.Errorf("choose either JSON input or individual timer flags, not both")
	case jsonGiven:
		if timersJSON != "" && timersFile != "" {
			return policy, "", fmt.Errorf("choose either --timers-json or --timers-file, not both")
		}
		data := []byte(timersJSON)
		if timersFile != "" {
			var (
				raw []byte
				err error
			)
			if timersFile == "-" {
				raw, err = io.ReadAll(stdin)
			} else {
				raw, err = os.ReadFile(timersFile)
			}
			if err != nil {
				return policy, "", fmt.Errorf("read timers file: %w", err)
			}
			data = raw
		}
		decoded, err := decodeTimersPolicy(data)
		if err != nil {
			return policy, "", fmt.Errorf("parse timers JSON: %w", err)
		}
		policy = decoded
		source = "json"
	case flagGiven:
		policy = runtime.RuntimePolicy{
			HeartbeatIntervalMs:   hbMS,
			AcceptTTLMs:           acceptMS,
			RunningLeaseTTLMs:     runningMS,
			ReaperIntervalMs:      reaperMS,
			FailoverBudgetMs:      failoverMS,
			SelfFenceMarginMs:     marginMS,
			OutputDrainTimeoutMs:  outputDrainMS,
			OfflineLogBufferBytes: bufferBytes,
			NodeMaxResponseBytes:  nodeResponseBytes,
		}
		source = "flags"
	default:
		return policy, "", fmt.Errorf("timers source required: --timers-json, --timers-file or the individual --*-ms flags")
	}
	return policy, source, nil
}

type runnerClock struct{}

func (runnerClock) Now() time.Time { return time.Now().UTC() }

type derivationCLIInput struct {
	enabled                              bool
	workspaceRoot, gitBaseURL, gitCAFile string
	execEnvAllow                         string
	repoMaterializeMS                    int64
	toolchainProbeMS                     int64
}

type attemptCLIInput struct {
	policy                                            runtime.RuntimePolicy
	attemptID, endpointsRaw, systemID, tokenFile      string
	oauth                                             oauthCLIInput
	cpuMillis, memoryBytes, diskBytes, availableSlots int64
	command                                           []string
	derivation                                        derivationCLIInput
	artifacts                                         artifactCLIInput
}

func endpointsFromCSV(raw string) []string {
	endpoints := make([]string, 0)
	for _, endpoint := range strings.Split(raw, ",") {
		endpoint = strings.TrimSpace(endpoint)
		if endpoint != "" {
			endpoints = append(endpoints, endpoint)
		}
	}
	return endpoints
}

func runnerTokenRequestTimeout(policy runtime.RuntimePolicy) time.Duration {
	hb := time.Duration(policy.HeartbeatIntervalMs) * time.Millisecond
	lease := time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond
	if hb > 0 && (lease <= 0 || hb < lease) {
		return hb
	}
	if lease > 1 {
		return lease / 2
	}
	return 0
}

func buildRunnerTokenSource(in attemptCLIInput) (auth.TokenSource, error) {
	return auth.NewTokenSourceFromEnv(auth.TokenSourceEnvOptions{
		TokenURL:         in.oauth.tokenURL,
		ClientID:         in.oauth.clientID,
		ClientSecretFile: in.oauth.clientSecretFile,
		PrivateKeyFile:   in.oauth.privateKeyFile,
		PrivateKeyID:     in.oauth.privateKeyID,
		AuthMethod:       in.oauth.authMethod,
		Resource:         in.oauth.resource,
		Scope:            in.oauth.scope,
		StaticTokenFile:  in.tokenFile,
		RequireToken:     true,
		Component:        "runner",
		Version:          version,
		Timeout:          runnerTokenRequestTimeout(in.policy),
	})
}

func buildNodeClient(in attemptCLIInput, tokens auth.TokenSource) (*runtime.NodeClient, error) {
	timeout := time.Duration(in.policy.RunningLeaseTTLMs) * time.Millisecond
	client, err := runtime.NewNodeClient(runtime.NodeClientConfig{
		Endpoints:        endpointsFromCSV(in.endpointsRaw),
		SystemID:         in.systemID,
		TokenSource:      tokens,
		Version:          version,
		MaxResponseBytes: in.policy.NodeMaxResponseBytes,
		RequestTimeout:   timeout, // lifecycle operations must finish inside the Class-C running lease window
	})
	if err != nil {
		return nil, fmt.Errorf("node client: %w", err)
	}
	return client, nil
}

func buildRunnerConfig(client *runtime.NodeClient, in attemptCLIInput) (runtime.RunnerConfig, error) {
	runnerConfig := runtime.RunnerConfig{
		Policy:         in.policy,
		Capacity:       runtime.Capacity{CPUMillis: in.cpuMillis, MemoryBytes: in.memoryBytes, DiskBytes: in.diskBytes},
		AvailableSlots: in.availableSlots,
		Command:        in.command,
		Artifacts:      in.artifacts.config(),
	}
	if in.derivation.enabled {
		prepare, err := jobImpactPrepareFromCLI(client, in.derivation)
		if err != nil {
			return runtime.RunnerConfig{}, err
		}
		runnerConfig.Command = nil
		runnerConfig.Prepare = prepare
	}
	return runnerConfig, nil
}

func buildAttemptRunner(in attemptCLIInput, tokens auth.TokenSource) (*runtime.AttemptRunner, *runtime.NodeClient, error) {
	client, err := buildNodeClient(in, tokens)
	if err != nil {
		return nil, nil, err
	}
	fence, err := runtime.NewSelfFence(in.policy, runnerClock{}, func(runtime.FenceEvent) {})
	if err != nil {
		return nil, nil, fmt.Errorf("self fence: %w", err)
	}
	logbuf, err := runtime.NewLogBuffer(in.policy.OfflineLogBufferBytes)
	if err != nil {
		return nil, nil, fmt.Errorf("log buffer: %w", err)
	}
	runnerConfig, err := buildRunnerConfig(client, in)
	if err != nil {
		return nil, nil, err
	}
	runner, err := runtime.NewAttemptRunner(client, runnerConfig, fence, logbuf)
	if err != nil {
		return nil, nil, fmt.Errorf("runner config: %w", err)
	}
	return runner, client, nil
}

func buildDaemon(in attemptCLIInput, tokens auth.TokenSource, stdout, stderr io.Writer) (*runtime.Daemon, error) {
	client, err := buildNodeClient(in, tokens)
	if err != nil {
		return nil, err
	}
	runnerConfig, err := buildRunnerConfig(client, in)
	if err != nil {
		return nil, err
	}
	daemon, err := runtime.NewDaemon(client, runtime.DaemonConfig{
		Runner: runnerConfig,
		Clock:  runnerClock{},
		Stdout: stdout,
		Stderr: stderr,
	})
	if err != nil {
		return nil, fmt.Errorf("daemon config: %w", err)
	}
	return daemon, nil
}

func jobImpactPrepareFromCLI(client *runtime.NodeClient, in derivationCLIInput) (runtime.PrepareCommand, error) {
	materializer, err := runtime.NewExactRepoMaterializer(runtime.ExactRepoMaterializerConfig{
		WorkspaceRoot:      in.workspaceRoot,
		RemoteBase:         in.gitBaseURL,
		GitCAFile:          in.gitCAFile,
		MaterializeTimeout: time.Duration(in.repoMaterializeMS) * time.Millisecond,
	})
	if err != nil {
		return nil, fmt.Errorf("repository materializer: %w", err)
	}
	prepare, err := runtime.NewJobImpactPrepareCommand(client, materializer, csvValues(in.execEnvAllow), time.Duration(in.toolchainProbeMS)*time.Millisecond)
	if err != nil {
		return nil, fmt.Errorf("job impact execution: %w", err)
	}
	return prepare, nil
}

func runAttemptAction(fs *flag.FlagSet, stdin io.Reader, stdout, stderr io.Writer,
	attemptID, endpointsRaw, systemID, tokenFile string, oauth oauthCLIInput,
	cpuMillis, memoryBytes, diskBytes, availableSlots int64,
	timersJSON, timersFile string,
	hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes int64, discover bool,
	derivation derivationCLIInput, artifacts artifactCLIInput, command []string) int {

	in, err := loadAttemptCLIInput(fs, stdin, attemptID, endpointsRaw, systemID, tokenFile, oauth,
		cpuMillis, memoryBytes, diskBytes, availableSlots, timersJSON, timersFile,
		hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes, derivation, artifacts, command)
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		return 2
	}
	tokens, err := buildRunnerTokenSource(in)
	if err != nil {
		report(stderr, "chef-runner: token source: %v\n", err)
		return 2
	}
	runner, client, err := buildAttemptRunner(in, tokens)
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		return 2
	}
	if discover {
		conn, err := client.OpenOfferChannel(context.Background())
		if err != nil {
			report(stderr, "chef-runner: discover attempt: %v\n", err)
			return 1
		}
		discovered, err := runtime.WaitOffer(context.Background(), conn)
		_ = conn.Close(websocket.StatusNormalClosure, "attempt discovered")
		if err != nil {
			report(stderr, "chef-runner: discover attempt: %v\n", err)
			return 1
		}
		attemptID = discovered
	}
	code, err := runner.Run(context.Background(), attemptID)
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
	}
	result := struct {
		AttemptID string `json:"attempt_id"`
		ExitCode  int    `json:"exit_code"`
		OK        bool   `json:"ok"`
	}{AttemptID: attemptID, ExitCode: code, OK: err == nil && code == 0}
	if encErr := json.NewEncoder(stdout).Encode(result); encErr != nil {
		report(stderr, "chef-runner: encode result: %v\n", encErr)
		return 1
	}
	if err != nil {
		return 1
	}
	return code
}

func daemonSignalContexts(parent context.Context) (intakeCtx, attemptCtx context.Context, stop func()) {
	intakeCtx, cancelIntake := context.WithCancel(parent)
	attemptCtx, cancelAttempt := context.WithCancel(parent)
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer signal.Stop(sigCh)
		select {
		case <-parent.Done():
			cancelIntake()
			cancelAttempt()
			return
		case <-attemptCtx.Done():
			cancelIntake()
			return
		case <-sigCh:
			cancelIntake()
		}
		select {
		case <-parent.Done():
			cancelAttempt()
		case <-attemptCtx.Done():
		case <-sigCh:
			cancelAttempt()
		}
	}()
	return intakeCtx, attemptCtx, func() {
		signal.Stop(sigCh)
		cancelIntake()
		cancelAttempt()
		<-done
	}
}

func runDaemonAction(fs *flag.FlagSet, stdin io.Reader, stdout, stderr io.Writer,
	endpointsRaw, systemID, tokenFile string, oauth oauthCLIInput,
	cpuMillis, memoryBytes, diskBytes, availableSlots int64,
	timersJSON, timersFile string,
	hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes int64,
	derivation derivationCLIInput, artifacts artifactCLIInput, command []string) int {

	in, err := loadAttemptCLIInput(fs, stdin, "", endpointsRaw, systemID, tokenFile, oauth,
		cpuMillis, memoryBytes, diskBytes, availableSlots, timersJSON, timersFile,
		hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes, derivation, artifacts, command)
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		return 2
	}
	tokens, err := buildRunnerTokenSource(in)
	if err != nil {
		report(stderr, "chef-runner: token source: %v\n", err)
		return 2
	}
	daemon, err := buildDaemon(in, tokens, stdout, stderr)
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		return 2
	}
	intakeCtx, attemptCtx, stop := daemonSignalContexts(context.Background())
	defer stop()
	if err := daemon.Run(intakeCtx, attemptCtx); err != nil {
		report(stderr, "chef-runner: daemon exited: %v\n", err)
		return 1
	}
	return 0
}
