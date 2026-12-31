package runtime

import (
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
)

// RunnerEnvState tracks which CLI flags were explicitly passed on the command
// line versus populated from CHEF_RUNNER_* environment variables.
type RunnerEnvState struct {
	Explicit   map[string]bool
	EnvApplied map[string]bool
}

// IsProvided reports whether flagName was supplied via CLI flag or env var.
func (s RunnerEnvState) IsProvided(flagName string) bool {
	return s.Explicit[flagName] || s.EnvApplied[flagName]
}

func (s RunnerEnvState) hasExplicitTimerFlag() bool {
	return slices.ContainsFunc([]string{
		"heartbeat-interval-ms", "accept-ttl-ms", "running-lease-ttl-ms",
		"reaper-interval-ms", "failover-budget-ms", "self-fence-margin-ms",
		"output-drain-timeout-ms", "offline-log-buffer-bytes", "node-max-response-bytes",
	}, s.IsProvided)
}

type appliedRunnerEnvFlag struct {
	flag *flag.Flag
	prev string
}

// ApplyRunnerEnvBindings populates unset configuration flags in fs from
// CHEF_RUNNER_<UPPER_SNAKE> environment variables without mutating fs.Visit
// membership. Explicit CLI flags always take precedence, and invalid integer,
// duration, or boolean env values fail fast with an error naming the variable
// without leaving earlier flags mutated.
func ApplyRunnerEnvBindings(fs *flag.FlagSet) (RunnerEnvState, error) {
	state := RunnerEnvState{
		Explicit:   make(map[string]bool),
		EnvApplied: make(map[string]bool),
	}
	fs.Visit(func(f *flag.Flag) {
		state.Explicit[f.Name] = true
	})

	ordered := collectRunnerEnvBindOrder(fs)
	applied := make([]appliedRunnerEnvFlag, 0, len(ordered))
	for _, f := range ordered {
		if !shouldBindRunnerEnvFlag(state, f.Name) {
			continue
		}
		envName := "CHEF_RUNNER_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		raw := strings.TrimSpace(os.Getenv(envName))
		if raw == "" {
			continue
		}
		prev := f.Value.String()
		if err := f.Value.Set(raw); err != nil {
			_ = f.Value.Set(prev)
			rollbackRunnerEnvFlags(applied)
			return RunnerEnvState{
				Explicit:   state.Explicit,
				EnvApplied: make(map[string]bool),
			}, fmt.Errorf("invalid %s=%q: %w", envName, raw, err)
		}
		applied = append(applied, appliedRunnerEnvFlag{flag: f, prev: prev})
		state.EnvApplied[f.Name] = true
	}
	return state, nil
}

func collectRunnerEnvBindOrder(fs *flag.FlagSet) []*flag.Flag {
	var (
		regular    []*flag.Flag
		timersFile *flag.Flag
		timersJSON *flag.Flag
	)
	fs.VisitAll(func(f *flag.Flag) {
		switch f.Name {
		case "timers-file":
			timersFile = f
		case "timers-json":
			timersJSON = f
		default:
			regular = append(regular, f)
		}
	})
	if timersFile != nil {
		regular = append(regular, timersFile)
	}
	if timersJSON != nil {
		regular = append(regular, timersJSON)
	}
	return regular
}

func rollbackRunnerEnvFlags(applied []appliedRunnerEnvFlag) {
	for _, item := range slices.Backward(applied) {
		_ = item.flag.Value.Set(item.prev)
	}
}

func shouldBindRunnerEnvFlag(state RunnerEnvState, flagName string) bool {
	if state.Explicit[flagName] || strings.HasPrefix(flagName, "oauth-") {
		return false
	}
	switch flagName {
	case "version", "check-psi", "validate-timers", "enroll", "run-attempt", "run-next", "daemon":
		return false
	case "timers-file":
		return !state.IsProvided("timers-json") && !state.hasExplicitTimerFlag()
	case "timers-json":
		return !state.IsProvided("timers-file") && !state.hasExplicitTimerFlag()
	default:
		return true
	}
}
