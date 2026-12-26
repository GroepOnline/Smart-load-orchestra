// Command chef-runner is the headless workload runner entrypoint supporting
// one-shot execution (--run-attempt, --run-next) and continuous background
// worker operation (--daemon).
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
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
