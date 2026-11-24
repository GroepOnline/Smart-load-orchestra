// Command chef-runner is the headless workload runner entrypoint. This
// milestone ships the runtime primitives and operational flags; the dispatch
// loop lands in a later milestone.
package main

import (
	"encoding/json"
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
	fs := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
	fs.SetOutput(stderr)

	showVersion := fs.Bool("version", false, "print version and exit")
	checkPSI := fs.Bool("check-psi", false, "read Linux PSI pressure stats and exit")
	validateTimers := fs.Bool("validate-timers", false, "validate Class-C timer policy and exit")

	psiRoot := fs.String("psi-root", "", "pressure file root (default /proc/pressure)")

	timersJSON := fs.String("timers-json", "", "Class-C timer policy as a JSON object")
	timersFile := fs.String("timers-file", "", "Class-C timer policy JSON file ('-' for stdin)")

	hbMS := fs.Int64("heartbeat-interval-ms", 0, "heartbeat_interval_ms")
	acceptMS := fs.Int64("accept-ttl-ms", 0, "accept_ttl_ms")
	runningMS := fs.Int64("running-lease-ttl-ms", 0, "running_lease_ttl_ms")
	reaperMS := fs.Int64("reaper-interval-ms", 0, "reaper_interval_ms")
	failoverMS := fs.Int64("failover-budget-ms", 0, "failover_budget_ms")
	marginMS := fs.Int64("self-fence-margin-ms", 0, "self_fence_margin_ms")
	bufferBytes := fs.Int64("offline-log-buffer-bytes", 0, "offline_log_buffer_bytes")

	if err := fs.Parse(args); err != nil {
		return 2
	}

	actions := 0
	for _, set := range []bool{*showVersion, *checkPSI, *validateTimers} {
		if set {
			actions++
		}
	}
	if actions == 0 {
		report(stderr, "chef-runner: an action flag is required: --version, --check-psi or --validate-timers\n")
		fs.Usage()
		return 2
	}
	if actions > 1 {
		report(stderr, "chef-runner: action flags are mutually exclusive\n")
		return 2
	}

	switch {
	case *showVersion:
		report(stdout, "chef-runner %s\n", version)
		return 0
	case *checkPSI:
		return checkPSIAction(*psiRoot, stdout)
	default:
		return validateTimersAction(fs, stdin, *timersJSON, *timersFile,
			*hbMS, *acceptMS, *runningMS, *reaperMS, *failoverMS, *marginMS, *bufferBytes,
			stdout, stderr)
	}
}

func checkPSIAction(root string, stdout io.Writer) int {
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
		report(os.Stderr, "chef-runner: encode psi report: %v\n", encErr)
		return 1
	}
	if err != nil {
		return 1
	}
	return 0
}

func validateTimersAction(fs *flag.FlagSet, stdin io.Reader, timersJSON, timersFile string,
	hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, bufferBytes int64,
	stdout, stderr io.Writer) int {

	policy, source, err := loadTimersPolicy(fs, stdin, timersJSON, timersFile,
		hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, bufferBytes)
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
		report(os.Stderr, "chef-runner: encode timers report: %v\n", encErr)
		return 1
	}
	if verr != nil {
		return 1
	}
	return 0
}

func loadTimersPolicy(fs *flag.FlagSet, stdin io.Reader, timersJSON, timersFile string,
	hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, bufferBytes int64) (runtime.RuntimePolicy, string, error) {

	flagsSet := map[string]bool{}
	fs.Visit(func(f *flag.Flag) { flagsSet[f.Name] = true })

	var policy runtime.RuntimePolicy
	var source string

	jsonGiven := timersJSON != "" || timersFile != ""
	flagGiven := flagsSet["heartbeat-interval-ms"] || flagsSet["accept-ttl-ms"] ||
		flagsSet["running-lease-ttl-ms"] || flagsSet["reaper-interval-ms"] ||
		flagsSet["failover-budget-ms"] || flagsSet["self-fence-margin-ms"] ||
		flagsSet["offline-log-buffer-bytes"]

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
		if err := json.Unmarshal(data, &policy); err != nil {
			return policy, "", fmt.Errorf("parse timers JSON: %w", err)
		}
		source = "json"
	case flagGiven:
		policy = runtime.RuntimePolicy{
			HeartbeatIntervalMs:   hbMS,
			AcceptTTLMs:           acceptMS,
			RunningLeaseTTLMs:     runningMS,
			ReaperIntervalMs:      reaperMS,
			FailoverBudgetMs:      failoverMS,
			SelfFenceMarginMs:     marginMS,
			OfflineLogBufferBytes: bufferBytes,
		}
		source = "flags"
	default:
		return policy, "", fmt.Errorf("timers source required: --timers-json, --timers-file or the individual --*-ms flags")
	}
	return policy, source, nil
}
