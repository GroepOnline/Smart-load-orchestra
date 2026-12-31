package runtime

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func projectTriggerContextEnv(tc *domain.TriggerContext) ([]string, error) {
	if tc == nil {
		return nil, nil
	}
	if err := tc.Validate(domain.KindJob, "trigger_context"); err != nil {
		return nil, fmt.Errorf("runtime: invalid trigger_context: %w", err)
	}
	if tc.Bindings == nil {
		return nil, nil
	}
	var env []string
	if tc.Bindings.ExposeCoreFields {
		core, err := coreTriggerContextEnv(tc)
		if err != nil {
			return nil, err
		}
		env = append(env, core...)
	}
	labels, err := labelTriggerContextEnv(tc)
	if err != nil {
		return nil, err
	}
	env = append(env, labels...)
	return env, nil
}

func coreTriggerContextEnv(tc *domain.TriggerContext) ([]string, error) {
	pairs := [][2]string{
		{domain.TriggerEnvPrefix + "SOURCE", string(tc.Source)},
		{domain.TriggerEnvPrefix + "ID", tc.TriggerID},
		{domain.TriggerEnvPrefix + "SCHEDULE_ID", tc.ScheduleID},
		{domain.TriggerEnvPrefix + "EVENT_ID", tc.EventID},
		{domain.TriggerEnvPrefix + "EVENT_TYPE", tc.EventType},
		{domain.TriggerEnvPrefix + "RAW_SOURCE", tc.RawSource},
		{domain.TriggerEnvPrefix + "SUBJECT", tc.Subject},
		{domain.TriggerEnvPrefix + "LABEL", tc.Label},
		{domain.TriggerEnvPrefix + "HOP_DEPTH", strconv.Itoa(tc.HopDepth)},
	}
	out := make([]string, 0, len(pairs))
	for _, p := range pairs {
		if p[1] == "" {
			continue
		}
		entry, err := formatTriggerEnvEntry(p[0], p[1])
		if err != nil {
			return nil, err
		}
		out = append(out, entry)
	}
	return out, nil
}

func labelTriggerContextEnv(tc *domain.TriggerContext) ([]string, error) {
	if len(tc.Bindings.AllowedLabels) == 0 || len(tc.Labels) == 0 {
		return nil, nil
	}
	entries := make([]string, 0, len(tc.Bindings.AllowedLabels))
	for _, labelKey := range tc.Bindings.AllowedLabels {
		val, ok := tc.Labels[labelKey]
		if !ok {
			continue
		}
		envName, ok := domain.NormalizeTriggerLabelEnvKey(labelKey)
		if !ok {
			return nil, fmt.Errorf("runtime: trigger_context label %q cannot map to env var", labelKey)
		}
		entry, err := formatTriggerEnvEntry(envName, val)
		if err != nil {
			return nil, err
		}
		entries = append(entries, entry)
	}
	slices.Sort(entries)
	return entries, nil
}

func formatTriggerEnvEntry(name, value string) (string, error) {
	if !strings.HasPrefix(name, domain.TriggerEnvPrefix) {
		return "", fmt.Errorf("runtime: trigger env variable %q must start with %s", name, domain.TriggerEnvPrefix)
	}
	if len(name) == len(domain.TriggerEnvPrefix) {
		return "", fmt.Errorf("runtime: trigger env variable %q has empty suffix", name)
	}
	for i, r := range name {
		if !validEnvNameRune(r, i) {
			return "", fmt.Errorf("runtime: invalid trigger env variable name %q", name)
		}
	}
	if domain.HasUnsafeTriggerControlChar(value) {
		return "", fmt.Errorf("runtime: trigger env variable %q contains unsafe control characters", name)
	}
	return name + "=" + value, nil
}
