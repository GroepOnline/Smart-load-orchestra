package runtime

import (
	"flag"
	"fmt"
	"os"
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
	for _, name := range []string{
		"heartbeat-interval-ms", "accept-ttl-ms", "running-lease-ttl-ms",
		"reaper-interval-ms", "failover-budget-ms", "self-fence-margin-ms",
		"output-drain-timeout-ms", "offline-log-buffer-bytes", "node-max-response-bytes",
	} {
		if s.Explicit[name] {
			return true
		}
	}
	return false
}

// ApplyRunnerEnvBindings populates unset configuration flags in fs from
// CHEF_RUNNER_<UPPER_SNAKE> environment variables without mutating fs.Visit
// membership. Explicit CLI flags always take precedence, and invalid integer,
// duration, or boolean env values fail fast with an error naming the variable.
func ApplyRunnerEnvBindings(fs *flag.FlagSet) (RunnerEnvState, error) {
	state := RunnerEnvState{
		Explicit:   make(map[string]bool),
		EnvApplied: make(map[string]bool),
	}
	fs.Visit(func(f *flag.Flag) {
		state.Explicit[f.Name] = true
	})

	var bindErr error
	fs.VisitAll(func(f *flag.Flag) {
		if bindErr != nil || !shouldBindRunnerEnvFlag(state, f.Name) {
			return
		}
		envName := "CHEF_RUNNER_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
		raw := strings.TrimSpace(os.Getenv(envName))
		if raw == "" {
			return
		}
		if err := f.Value.Set(raw); err != nil {
			bindErr = fmt.Errorf("invalid %s=%q: %w", envName, raw, err)
			return
		}
		state.EnvApplied[f.Name] = true
	})
	if bindErr != nil {
		return state, bindErr
	}
	return state, nil
}

func shouldBindRunnerEnvFlag(state RunnerEnvState, flagName string) bool {
	if state.Explicit[flagName] || strings.HasPrefix(flagName, "oauth-") {
		return false
	}
	switch flagName {
	case "version", "check-psi", "validate-timers", "enroll", "run-attempt", "run-next", "daemon":
		return false
	case "timers-file":
		return !state.Explicit["timers-json"] && !state.hasExplicitTimerFlag()
	case "timers-json":
		return !state.Explicit["timers-file"] && !state.hasExplicitTimerFlag()
	default:
		return true
	}
}
