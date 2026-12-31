package runtime

import (
	"errors"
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

	regular, timerSources := collectRunnerEnvBindOrder(fs)
	applied := make([]appliedRunnerEnvFlag, 0, len(regular)+len(timerSources))
	for _, f := range regular {
		if err := applyRunnerEnvFlag(f, &state, &applied); err != nil {
			rollbackRunnerEnvFlags(applied)
			return RunnerEnvState{
				Explicit:   state.Explicit,
				EnvApplied: make(map[string]bool),
			}, err
		}
	}
	if err := checkConflictingTimerEnvVars(fs, state); err != nil {
		rollbackRunnerEnvFlags(applied)
		return RunnerEnvState{
			Explicit:   state.Explicit,
			EnvApplied: make(map[string]bool),
		}, err
	}
	for _, f := range timerSources {
		if err := applyRunnerEnvFlag(f, &state, &applied); err != nil {
			rollbackRunnerEnvFlags(applied)
			return RunnerEnvState{
				Explicit:   state.Explicit,
				EnvApplied: make(map[string]bool),
			}, err
		}
	}
	return state, nil
}

func applyRunnerEnvFlag(f *flag.Flag, state *RunnerEnvState, applied *[]appliedRunnerEnvFlag) error {
	if !shouldBindRunnerEnvFlag(*state, f.Name) {
		return nil
	}
	envName := "CHEF_RUNNER_" + strings.ToUpper(strings.ReplaceAll(f.Name, "-", "_"))
	raw := strings.TrimSpace(os.Getenv(envName))
	if raw == "" {
		return nil
	}
	prev := f.Value.String()
	if err := f.Value.Set(raw); err != nil {
		_ = f.Value.Set(prev)
		return fmt.Errorf("invalid %s=%q: %w", envName, raw, err)
	}
	*applied = append(*applied, appliedRunnerEnvFlag{flag: f, prev: prev})
	state.EnvApplied[f.Name] = true
	return nil
}

func checkConflictingTimerEnvVars(fs *flag.FlagSet, state RunnerEnvState) error {
	if fs.Lookup("timers-file") == nil || fs.Lookup("timers-json") == nil {
		return nil
	}
	if state.Explicit["timers-file"] || state.Explicit["timers-json"] || state.hasExplicitTimerFlag() {
		return nil
	}
	if strings.TrimSpace(os.Getenv("CHEF_RUNNER_TIMERS_FILE")) != "" &&
		strings.TrimSpace(os.Getenv("CHEF_RUNNER_TIMERS_JSON")) != "" {
		return errors.New("conflicting environment variables: CHEF_RUNNER_TIMERS_FILE and CHEF_RUNNER_TIMERS_JSON cannot both be set")
	}
	return nil
}

func collectRunnerEnvBindOrder(fs *flag.FlagSet) (regular, timerSources []*flag.Flag) {
	var (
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
		timerSources = append(timerSources, timersFile)
	}
	if timersJSON != nil {
		timerSources = append(timerSources, timersJSON)
	}
	return regular, timerSources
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
		return !state.Explicit["timers-json"] && !state.hasExplicitTimerFlag()
	case "timers-json":
		return !state.Explicit["timers-file"] && !state.hasExplicitTimerFlag()
	default:
		return true
	}
}
