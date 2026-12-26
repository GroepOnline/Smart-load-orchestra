package main

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/spf13/pflag"
)

type retryJobOverrideFlags struct {
	poolID      *string
	profileID   *string
	priority    *int64
	cpuMillis   *int64
	memoryBytes *int64
	diskBytes   *int64
	budgetID    *string
}

type retryJobResourcesOverridePayload struct {
	CPUMillis   *int64 `json:"cpu_millis,omitempty"`
	MemoryBytes *int64 `json:"memory_bytes,omitempty"`
	DiskBytes   *int64 `json:"disk_bytes,omitempty"`
}

type retryJobRequestPayload struct {
	PoolID            *string                           `json:"pool_id,omitempty"`
	ProfileID         *string                           `json:"profile_id,omitempty"`
	Priority          *int64                            `json:"priority,omitempty"`
	ResourcesOverride *retryJobResourcesOverridePayload `json:"resources_override,omitempty"`
	BudgetID          *string                           `json:"budget_id,omitempty"`
}

func registerRetryJobOverrideFlags(fs *pflag.FlagSet, poolID *string) retryJobOverrideFlags {
	return retryJobOverrideFlags{
		poolID:      poolID,
		profileID:   fs.String("profile-id", "", "optional override profile_id for the retried job"),
		priority:    fs.Int64("priority", 0, "optional override priority for the retried job"),
		cpuMillis:   fs.Int64("cpu-millis", 0, "optional override resources_override.cpu_millis (> 0)"),
		memoryBytes: fs.Int64("memory-bytes", 0, "optional override resources_override.memory_bytes (> 0)"),
		diskBytes:   fs.Int64("disk-bytes", 0, "optional override resources_override.disk_bytes (>= 0)"),
		budgetID:    fs.String("budget-id", "", "optional override budget_id for the retried job"),
	}
}

func hasRetryOverrideOnlyFlags(fs *pflag.FlagSet) bool {
	for _, name := range []string{"profile-id", "priority", "cpu-millis", "memory-bytes", "disk-bytes", "budget-id"} {
		if fs.Changed(name) {
			return true
		}
	}
	return false
}

func buildRetryJobRequestBody(fs *pflag.FlagSet, flags retryJobOverrideFlags) ([]byte, error) {
	var payload retryJobRequestPayload
	hasOverride := false
	if fs.Changed("pool-id") {
		v := strings.TrimSpace(*flags.poolID)
		if v == "" {
			return nil, fmt.Errorf("--pool-id must not be empty")
		}
		payload.PoolID = &v
		hasOverride = true
	}
	if fs.Changed("profile-id") {
		v := strings.TrimSpace(*flags.profileID)
		if v == "" {
			return nil, fmt.Errorf("--profile-id must not be empty")
		}
		payload.ProfileID = &v
		hasOverride = true
	}
	if fs.Changed("priority") {
		v := *flags.priority
		payload.Priority = &v
		hasOverride = true
	}
	if fs.Changed("budget-id") {
		v := strings.TrimSpace(*flags.budgetID)
		if v == "" {
			return nil, fmt.Errorf("--budget-id must not be empty")
		}
		payload.BudgetID = &v
		hasOverride = true
	}
	resOverride, hasRes, err := buildRetryResourcesOverride(fs, flags)
	if err != nil {
		return nil, err
	}
	if hasRes {
		payload.ResourcesOverride = resOverride
		hasOverride = true
	}
	if !hasOverride {
		return nil, nil
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("encode retry job overrides: %w", err)
	}
	return raw, nil
}

func buildRetryResourcesOverride(fs *pflag.FlagSet, flags retryJobOverrideFlags) (*retryJobResourcesOverridePayload, bool, error) {
	var res retryJobResourcesOverridePayload
	hasRes := false
	if fs.Changed("cpu-millis") {
		if *flags.cpuMillis <= 0 {
			return nil, false, fmt.Errorf("--cpu-millis must be positive")
		}
		v := *flags.cpuMillis
		res.CPUMillis = &v
		hasRes = true
	}
	if fs.Changed("memory-bytes") {
		if *flags.memoryBytes <= 0 {
			return nil, false, fmt.Errorf("--memory-bytes must be positive")
		}
		v := *flags.memoryBytes
		res.MemoryBytes = &v
		hasRes = true
	}
	if fs.Changed("disk-bytes") {
		if *flags.diskBytes < 0 {
			return nil, false, fmt.Errorf("--disk-bytes must be non-negative")
		}
		v := *flags.diskBytes
		res.DiskBytes = &v
		hasRes = true
	}
	if !hasRes {
		return nil, false, nil
	}
	return &res, true, nil
}
