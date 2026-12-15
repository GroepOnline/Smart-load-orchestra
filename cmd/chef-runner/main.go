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
	fs := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
	fs.SetOutput(stderr)

	showVersion := fs.Bool("version", false, "print version and exit")
	checkPSI := fs.Bool("check-psi", false, "read Linux PSI pressure stats and exit")
	validateTimers := fs.Bool("validate-timers", false, "validate Class-C timer policy and exit")
	runAttempt := fs.String("run-attempt", "", "execute one explicitly assigned attempt and exit")
	runNext := fs.Bool("run-next", false, "discover the next offered attempt through the node channel, execute it and exit")
	daemonMode := fs.Bool("daemon", false, "run continuously, sending idle heartbeats and executing offered attempts until signaled")
	deriveJobCommand := fs.Bool("derive-job-command", false, "derive the exact command and repository checkout from canonical job impact")
	workspaceRoot := fs.String("workspace-root", "", "absolute root for fresh per-attempt execution workspaces")
	gitBaseURL := fs.String("git-base-url", "", "git remote base URL or absolute mirror root used to resolve owner/repo")
	gitTokenFile := fs.String("git-token-file", "", "optional file containing the git authentication token for private repositories")
	secretDir := fs.String("secret-dir", "", "optional confined local secret directory resolved via Plane 2 IssueAttemptCredentials")
	secretMaxBytes := fs.Int64("secret-max-bytes", 0, "maximum byte size for local secret files read from --secret-dir (Class-C policy)")
	gitCAFile := fs.String("git-ca-file", "", "optional absolute CA bundle file for an https git remote")
	repoMaterializeMS := fs.Int64("repo-materialize-timeout-ms", 0, "exact repository materialization timeout in milliseconds")
	toolchainProbeMS := fs.Int64("toolchain-probe-timeout-ms", 0, "exact toolchain version probe timeout in milliseconds")
	execEnvAllow := fs.String("exec-env-allow", "", "comma-separated environment variable allowlist for artifact/cache-free execution")

	psiRoot := fs.String("psi-root", "", "pressure file root (default /proc/pressure)")

	timersJSON := fs.String("timers-json", "", "Class-C timer policy as a JSON object")
	timersFile := fs.String("timers-file", "", "Class-C timer policy JSON file ('-' for stdin)")

	hbMS := fs.Int64("heartbeat-interval-ms", 0, "heartbeat_interval_ms")
	acceptMS := fs.Int64("accept-ttl-ms", 0, "accept_ttl_ms")
	runningMS := fs.Int64("running-lease-ttl-ms", 0, "running_lease_ttl_ms")
	reaperMS := fs.Int64("reaper-interval-ms", 0, "reaper_interval_ms")
	failoverMS := fs.Int64("failover-budget-ms", 0, "failover_budget_ms")
	marginMS := fs.Int64("self-fence-margin-ms", 0, "self_fence_margin_ms")
	outputDrainMS := fs.Int64("output-drain-timeout-ms", 0, "output_drain_timeout_ms")
	bufferBytes := fs.Int64("offline-log-buffer-bytes", 0, "offline_log_buffer_bytes")
	nodeResponseBytes := fs.Int64("node-max-response-bytes", 0, "node_max_response_bytes")
	nodeEndpoints := fs.String("node-endpoints", "", "ordered comma-separated control endpoints")
	systemID := fs.String("system-id", "", "bound System identifier")
	tokenFile := fs.String("token-file", "", "file containing the node bearer JWT")
	cpuMillis := fs.Int64("cpu-millis", 0, "runner CPU capacity in millicores")
	memoryBytes := fs.Int64("memory-bytes", 0, "runner memory capacity in bytes")
	diskBytes := fs.Int64("disk-bytes", 0, "runner disk capacity in bytes")
	availableSlots := fs.Int64("available-slots", 0, "currently available execution slots")

	if err := fs.Parse(args); err != nil {
		// -h/--help is a successful request for usage, not a flag error.
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if code, done := validateRunnerInvocation(fs, *runAttempt, *runNext, *daemonMode, *deriveJobCommand, *showVersion, *checkPSI, *validateTimers, stderr); done {
		return code
	}

	switch {
	case *showVersion:
		report(stdout, "chef-runner %s\n", version)
		return 0
	case *checkPSI:
		return checkPSIAction(*psiRoot, stdout, stderr)
	case *daemonMode:
		return runDaemonAction(fs, stdin, stdout, stderr, *nodeEndpoints, *systemID, *tokenFile,
			*cpuMillis, *memoryBytes, *diskBytes, *availableSlots,
			*timersJSON, *timersFile, *hbMS, *acceptMS, *runningMS, *reaperMS, *failoverMS, *marginMS, *outputDrainMS, *bufferBytes, *nodeResponseBytes,
			derivationCLIInput{enabled: *deriveJobCommand, workspaceRoot: *workspaceRoot, gitBaseURL: *gitBaseURL, gitTokenFile: *gitTokenFile, secretDir: *secretDir, secretMaxBytes: *secretMaxBytes, gitCAFile: *gitCAFile, repoMaterializeMS: *repoMaterializeMS, toolchainProbeMS: *toolchainProbeMS, execEnvAllow: *execEnvAllow}, fs.Args())
	case *runAttempt != "" || *runNext:
		return runAttemptAction(fs, stdin, stdout, stderr, *runAttempt, *nodeEndpoints, *systemID, *tokenFile,
			*cpuMillis, *memoryBytes, *diskBytes, *availableSlots,
			*timersJSON, *timersFile, *hbMS, *acceptMS, *runningMS, *reaperMS, *failoverMS, *marginMS, *outputDrainMS, *bufferBytes, *nodeResponseBytes, *runNext,
			derivationCLIInput{enabled: *deriveJobCommand, workspaceRoot: *workspaceRoot, gitBaseURL: *gitBaseURL, gitTokenFile: *gitTokenFile, secretDir: *secretDir, secretMaxBytes: *secretMaxBytes, gitCAFile: *gitCAFile, repoMaterializeMS: *repoMaterializeMS, toolchainProbeMS: *toolchainProbeMS, execEnvAllow: *execEnvAllow}, fs.Args())
	default:
		return validateTimersAction(fs, stdin, *timersJSON, *timersFile,
			*hbMS, *acceptMS, *runningMS, *reaperMS, *failoverMS, *marginMS, *outputDrainMS, *bufferBytes, *nodeResponseBytes,
			stdout, stderr)
	}
}

func validateRunnerInvocation(fs *flag.FlagSet, runAttempt string, runNext, daemonMode, deriveJobCommand, showVersion, checkPSI, validateTimers bool, stderr io.Writer) (int, bool) {
	if code, done := validateRunnerPositionalCommand(fs, runAttempt, runNext, daemonMode, deriveJobCommand, stderr); done {
		return code, true
	}
	actions := countRunnerActions(showVersion, checkPSI, validateTimers, runAttempt != "", runNext, daemonMode)
	if actions == 0 {
		report(stderr, "chef-runner: an action flag is required: --version, --check-psi, --validate-timers, --run-attempt, --run-next or --daemon\n")
		fs.Usage()
		return 2, true
	}
	if actions > 1 {
		report(stderr, "chef-runner: action flags are mutually exclusive\n")
		fs.Usage()
		return 2, true
	}
	return 0, false
}

func validateRunnerPositionalCommand(fs *flag.FlagSet, runAttempt string, runNext, daemonMode, deriveJobCommand bool, stderr io.Writer) (int, bool) {
	executes := runAttempt != "" || runNext || daemonMode
	switch {
	case fs.NArg() > 0 && !executes:
		report(stderr, "chef-runner: unexpected argument %q\n", fs.Arg(0))
	case executes && !deriveJobCommand && fs.NArg() == 0:
		report(stderr, "chef-runner: execution command is required after flags\n")
	case executes && deriveJobCommand && fs.NArg() != 0:
		report(stderr, "chef-runner: positional execution command is mutually exclusive with --derive-job-command\n")
	default:
		return 0, false
	}
	fs.Usage()
	return 2, true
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
	enabled                                                       bool
	workspaceRoot, gitBaseURL, gitTokenFile, secretDir, gitCAFile string
	execEnvAllow                                                  string
	secretMaxBytes                                                int64
	repoMaterializeMS                                             int64
	toolchainProbeMS                                              int64
}

type attemptCLIInput struct {
	policy                                            runtime.RuntimePolicy
	attemptID, endpointsRaw, systemID, tokenFile      string
	cpuMillis, memoryBytes, diskBytes, availableSlots int64
	command                                           []string
	derivation                                        derivationCLIInput
}

func loadAttemptCLIInput(fs *flag.FlagSet, stdin io.Reader,
	attemptID, endpointsRaw, systemID, tokenFile string,
	cpuMillis, memoryBytes, diskBytes, availableSlots int64,
	timersJSON, timersFile string,
	hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes int64,
	derivation derivationCLIInput, command []string) (attemptCLIInput, error) {
	in := attemptCLIInput{attemptID: attemptID, endpointsRaw: endpointsRaw, systemID: systemID, tokenFile: tokenFile,
		cpuMillis: cpuMillis, memoryBytes: memoryBytes, diskBytes: diskBytes, availableSlots: availableSlots, command: command, derivation: derivation}
	policy, _, err := loadTimersPolicy(fs, stdin, timersJSON, timersFile,
		hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes)
	if err != nil {
		return in, err
	}
	in.policy = policy
	if err := policy.Validate(); err != nil {
		return in, err
	}
	if endpointsRaw == "" || systemID == "" || tokenFile == "" {
		return in, fmt.Errorf("--node-endpoints, --system-id and --token-file are required")
	}
	if err := validateDerivationInput(derivation, policy); err != nil {
		return in, err
	}
	return in, nil
}

func validateDerivationInput(in derivationCLIInput, policy runtime.RuntimePolicy) error {
	if err := validateDerivationMode(in); err != nil || !in.enabled {
		return err
	}
	if err := validateDerivationRequiredFlags(in); err != nil {
		return err
	}
	return validateDerivationTimeouts(in, policy)
}

func validateDerivationMode(in derivationCLIInput) error {
	configured := in.workspaceRoot != "" || in.gitBaseURL != "" || in.gitTokenFile != "" || in.secretDir != "" || in.secretMaxBytes != 0 || in.gitCAFile != "" || in.execEnvAllow != "" || in.repoMaterializeMS != 0 || in.toolchainProbeMS != 0
	if !in.enabled && configured {
		return fmt.Errorf("job derivation flags require --derive-job-command")
	}
	return nil
}

func validateDerivationRequiredFlags(in derivationCLIInput) error {
	if in.workspaceRoot == "" || in.gitBaseURL == "" || in.execEnvAllow == "" || in.repoMaterializeMS == 0 || in.toolchainProbeMS == 0 {
		return fmt.Errorf("--workspace-root, --git-base-url, --exec-env-allow, --repo-materialize-timeout-ms and --toolchain-probe-timeout-ms are required with --derive-job-command")
	}
	if in.gitTokenFile != "" && in.secretDir != "" {
		return fmt.Errorf("--git-token-file and --secret-dir are mutually exclusive")
	}
	if in.secretDir != "" && in.secretMaxBytes <= 0 {
		return fmt.Errorf("--secret-max-bytes must be positive when --secret-dir is set")
	}
	if in.secretDir == "" && in.secretMaxBytes != 0 {
		return fmt.Errorf("--secret-max-bytes requires --secret-dir")
	}
	return nil
}

func validateDerivationTimeouts(in derivationCLIInput, policy runtime.RuntimePolicy) error {
	runningLease := time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond
	if in.repoMaterializeMS < 0 || time.Duration(in.repoMaterializeMS)*time.Millisecond >= runningLease {
		return fmt.Errorf("--repo-materialize-timeout-ms must be positive and lower than running_lease_ttl_ms")
	}
	if in.toolchainProbeMS < 0 || time.Duration(in.toolchainProbeMS)*time.Millisecond >= runningLease {
		return fmt.Errorf("--toolchain-probe-timeout-ms must be positive and lower than running_lease_ttl_ms")
	}
	return nil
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

func buildNodeClient(in attemptCLIInput, token string) (*runtime.NodeClient, error) {
	timeout := time.Duration(in.policy.RunningLeaseTTLMs) * time.Millisecond
	client, err := runtime.NewNodeClient(runtime.NodeClientConfig{
		Endpoints:        endpointsFromCSV(in.endpointsRaw),
		SystemID:         in.systemID,
		Token:            token,
		Version:          version,
		MaxResponseBytes: in.policy.NodeMaxResponseBytes,
		RequestTimeout:   timeout, // lifecycle operations must finish inside the Class-C running lease window
	})
	if err != nil {
		return nil, fmt.Errorf("node client: %w", err)
	}
	return client, nil
}

func buildRunnerConfig(client *runtime.NodeClient, in attemptCLIInput) (runtime.RunnerConfig, io.Closer, error) {
	runnerConfig := runtime.RunnerConfig{
		Policy:         in.policy,
		Capacity:       runtime.Capacity{CPUMillis: in.cpuMillis, MemoryBytes: in.memoryBytes, DiskBytes: in.diskBytes},
		AvailableSlots: in.availableSlots,
		Command:        in.command,
	}
	if in.derivation.enabled {
		prepare, closer, err := jobImpactPrepareFromCLI(client, in.derivation)
		if err != nil {
			return runtime.RunnerConfig{}, nil, err
		}
		runnerConfig.Command = nil
		runnerConfig.Prepare = prepare
		return runnerConfig, closer, nil
	}
	return runnerConfig, nil, nil
}

func buildAttemptRunner(in attemptCLIInput, token string) (*runtime.AttemptRunner, *runtime.NodeClient, io.Closer, error) {
	client, err := buildNodeClient(in, token)
	if err != nil {
		return nil, nil, nil, err
	}
	fence, err := runtime.NewSelfFence(in.policy, runnerClock{}, func(runtime.FenceEvent) {})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("self fence: %w", err)
	}
	logbuf, err := runtime.NewLogBuffer(in.policy.OfflineLogBufferBytes)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("log buffer: %w", err)
	}
	runnerConfig, closer, err := buildRunnerConfig(client, in)
	if err != nil {
		return nil, nil, nil, err
	}
	runner, err := runtime.NewAttemptRunner(client, runnerConfig, fence, logbuf)
	if err != nil {
		if closer != nil {
			_ = closer.Close()
		}
		return nil, nil, nil, fmt.Errorf("runner config: %w", err)
	}
	return runner, client, closer, nil
}

func buildDaemon(in attemptCLIInput, token string, stdout, stderr io.Writer) (*runtime.Daemon, io.Closer, error) {
	client, err := buildNodeClient(in, token)
	if err != nil {
		return nil, nil, err
	}
	runnerConfig, closer, err := buildRunnerConfig(client, in)
	if err != nil {
		return nil, nil, err
	}
	daemon, err := runtime.NewDaemon(client, runtime.DaemonConfig{
		Runner: runnerConfig,
		Clock:  runnerClock{},
		Stdout: stdout,
		Stderr: stderr,
	})
	if err != nil {
		if closer != nil {
			_ = closer.Close()
		}
		return nil, nil, fmt.Errorf("daemon config: %w", err)
	}
	return daemon, closer, nil
}

func csvValues(raw string) []string {
	values := make([]string, 0)
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item != "" {
			values = append(values, item)
		}
	}
	return values
}

func jobImpactPrepareFromCLI(client *runtime.NodeClient, in derivationCLIInput) (runtime.PrepareCommand, io.Closer, error) {
	gitToken := ""
	if in.gitTokenFile != "" {
		raw, err := os.ReadFile(in.gitTokenFile)
		if err != nil {
			return nil, nil, fmt.Errorf("read git token file: %w", err)
		}
		gitToken = strings.TrimSpace(string(raw))
	}
	materializer, err := runtime.NewExactRepoMaterializer(runtime.ExactRepoMaterializerConfig{
		WorkspaceRoot:      in.workspaceRoot,
		RemoteBase:         in.gitBaseURL,
		GitToken:           gitToken,
		GitCAFile:          in.gitCAFile,
		MaterializeTimeout: time.Duration(in.repoMaterializeMS) * time.Millisecond,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("repository materializer: %w", err)
	}
	var secretResolver *runtime.AttemptSecretResolver
	var closer io.Closer
	if in.secretDir != "" {
		backend, err := auth.NewFileBackend(in.secretDir, in.secretMaxBytes)
		if err != nil {
			return nil, nil, fmt.Errorf("local secret directory: %w", err)
		}
		if c, ok := backend.(io.Closer); ok {
			closer = c
		}
		secretResolver, err = runtime.NewAttemptSecretResolver(client, backend, runnerClock{})
		if err != nil {
			if closer != nil {
				_ = closer.Close()
			}
			return nil, nil, fmt.Errorf("attempt secret resolver: %w", err)
		}
	}
	prepare, err := runtime.NewJobImpactPrepareCommandWithSecrets(client, materializer, csvValues(in.execEnvAllow), time.Duration(in.toolchainProbeMS)*time.Millisecond, secretResolver)
	if err != nil {
		if closer != nil {
			_ = closer.Close()
		}
		return nil, nil, fmt.Errorf("job impact execution: %w", err)
	}
	return prepare, closer, nil
}

func runAttemptAction(fs *flag.FlagSet, stdin io.Reader, stdout, stderr io.Writer,
	attemptID, endpointsRaw, systemID, tokenFile string,
	cpuMillis, memoryBytes, diskBytes, availableSlots int64,
	timersJSON, timersFile string,
	hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes int64, discover bool,
	derivation derivationCLIInput, command []string) int {

	in, err := loadAttemptCLIInput(fs, stdin, attemptID, endpointsRaw, systemID, tokenFile,
		cpuMillis, memoryBytes, diskBytes, availableSlots, timersJSON, timersFile,
		hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes, derivation, command)
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		return 2
	}
	tokenRaw, err := os.ReadFile(tokenFile)
	if err != nil {
		report(stderr, "chef-runner: read token file: %v\n", err)
		return 2
	}
	runner, client, closer, err := buildAttemptRunner(in, strings.TrimSpace(string(tokenRaw)))
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		return 2
	}
	if closer != nil {
		defer func() { _ = closer.Close() }()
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
	endpointsRaw, systemID, tokenFile string,
	cpuMillis, memoryBytes, diskBytes, availableSlots int64,
	timersJSON, timersFile string,
	hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes int64,
	derivation derivationCLIInput, command []string) int {

	in, err := loadAttemptCLIInput(fs, stdin, "", endpointsRaw, systemID, tokenFile,
		cpuMillis, memoryBytes, diskBytes, availableSlots, timersJSON, timersFile,
		hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes, derivation, command)
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		return 2
	}
	tokenRaw, err := os.ReadFile(tokenFile)
	if err != nil {
		report(stderr, "chef-runner: read token file: %v\n", err)
		return 2
	}
	daemon, closer, err := buildDaemon(in, strings.TrimSpace(string(tokenRaw)), stdout, stderr)
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		return 2
	}
	if closer != nil {
		defer func() { _ = closer.Close() }()
	}
	intakeCtx, attemptCtx, stop := daemonSignalContexts(context.Background())
	defer stop()
	if err := daemon.Run(intakeCtx, attemptCtx); err != nil {
		report(stderr, "chef-runner: daemon exited: %v\n", err)
		return 1
	}
	return 0
}
