// Command chef-runner is the headless workload runner entrypoint supporting
// one-shot execution (--run-attempt, --run-next) and continuous background
// worker operation (--daemon).
package runnerapp

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/mobypod"
)

// version is stamped at build time via -ldflags "-X main.version=..." in cmd/chef-runner.
var version = "dev"

// Main executes chef-runner with the build-stamped version string and returns
// the process exit code.
func Main(ver string, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if ver != "" {
		version = ver
	}
	return run(args, stdin, stdout, stderr)
}

// report writes CLI output; a failed write to stdout/stderr has no recovery
// path, so the result is discarded explicitly.
func report(w io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(w, format, args...)
}

func dispatchSubcommand(args []string, stdin io.Reader, stdout, stderr io.Writer) (int, bool) {
	if len(args) == 0 {
		return 0, false
	}
	switch args[0] {
	case "cacheprog":
		return runtime.RunCacheProgCommand(args[1:], stdin, stdout, stderr), true
	case "probe":
		return mobypod.RunTCPProbeCommand(args[1:], stderr), true
	default:
		return 0, false
	}
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if code, ok := dispatchSubcommand(args, stdin, stdout, stderr); ok {
		return code
	}
	fs, flags := newRunnerFlagSet(stderr)

	if err := fs.Parse(args); err != nil {
		// -h/--help is a successful request for usage, not a flag error.
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	envState, err := runtime.ApplyRunnerEnvBindings(fs)
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		return 2
	}
	if code, done := validateRunnerInvocation(fs, *flags.actions.runAttempt, *flags.actions.runNext, *flags.actions.daemonMode, *flags.actions.showVersion, *flags.actions.checkPSI, *flags.actions.validateTimers, *flags.enroll.enabled, stderr); done {
		return code
	}

	oauthIn := flags.oauthInput()
	t := flags.timers
	n := flags.node
	c := flags.capacity

	switch {
	case *flags.actions.showVersion:
		report(stdout, "chef-runner %s\n", version)
		return 0
	case *flags.actions.checkPSI:
		return checkPSIAction(*n.psiRoot, stdout, stderr)
	case *flags.enroll.enabled:
		return runEnrollAction(envState, stdout, stderr, flags, oauthIn)
	case *flags.actions.daemonMode:
		return runDaemonAction(fs, stdin, stdout, stderr, *n.endpoints, *n.systemID, *n.tokenFile, *n.psiRoot, oauthIn,
			*c.cpuMillis, *c.memoryBytes, *c.diskBytes, *c.availableSlots,
			*t.timersJSON, *t.timersFile, *t.hbMS, *t.acceptMS, *t.runningMS, *t.reaperMS, *t.failoverMS, *t.marginMS, *t.outputDrainMS, *t.bufferBytes, *t.nodeResponseBytes,
			flags.derivationInput(), flags.artifacts.input(), fs.Args())
	case *flags.actions.runAttempt != "" || *flags.actions.runNext:
		return runAttemptAction(fs, stdin, stdout, stderr, *flags.actions.runAttempt, *n.endpoints, *n.systemID, *n.tokenFile, *n.psiRoot, oauthIn,
			*c.cpuMillis, *c.memoryBytes, *c.diskBytes, *c.availableSlots,
			*t.timersJSON, *t.timersFile, *t.hbMS, *t.acceptMS, *t.runningMS, *t.reaperMS, *t.failoverMS, *t.marginMS, *t.outputDrainMS, *t.bufferBytes, *t.nodeResponseBytes, *flags.actions.runNext,
			flags.derivationInput(), flags.artifacts.input(), fs.Args())
	default:
		return validateTimersAction(fs, stdin, *t.timersJSON, *t.timersFile,
			*t.hbMS, *t.acceptMS, *t.runningMS, *t.reaperMS, *t.failoverMS, *t.marginMS, *t.outputDrainMS, *t.bufferBytes, *t.nodeResponseBytes,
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
		if pe, ok := errors.AsType[*runtime.PolicyError](verr); ok {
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

func anyNonZeroInt64(vals ...int64) bool {
	for _, v := range vals {
		if v != 0 {
			return true
		}
	}
	return false
}

func readTimersJSONInput(stdin io.Reader, timersJSON, timersFile string) ([]byte, error) {
	if timersJSON != "" && timersFile != "" {
		return nil, fmt.Errorf("choose either --timers-json or --timers-file, not both")
	}
	if timersFile == "" {
		return []byte(timersJSON), nil
	}
	if timersFile == "-" {
		raw, err := io.ReadAll(stdin)
		if err != nil {
			return nil, fmt.Errorf("read timers file: %w", err)
		}
		return raw, nil
	}
	raw, err := os.ReadFile(timersFile) //nolint:gosec // CLI/server reads operator-specified file path
	if err != nil {
		return nil, fmt.Errorf("read timers file: %w", err)
	}
	return raw, nil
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

	jsonGiven := timersJSON != "" || timersFile != ""
	if !flagGiven && !jsonGiven {
		flagGiven = anyNonZeroInt64(hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes)
	}

	var policy runtime.RuntimePolicy
	switch {
	case jsonGiven && flagGiven:
		return policy, "", fmt.Errorf("choose either JSON input or individual timer flags, not both")
	case jsonGiven:
		data, err := readTimersJSONInput(stdin, timersJSON, timersFile)
		if err != nil {
			return policy, "", err
		}
		decoded, err := decodeTimersPolicy(data)
		if err != nil {
			return policy, "", fmt.Errorf("parse timers JSON: %w", err)
		}
		return decoded, "json", nil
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
		return policy, "flags", nil
	default:
		return policy, "", fmt.Errorf("timers source required: --timers-json, --timers-file or the individual --*-ms flags")
	}
}
