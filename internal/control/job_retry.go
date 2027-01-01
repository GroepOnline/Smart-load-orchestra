package control

import (
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/sidecar"
)

// RetryJobResourcesOverride holds optional resource overrides for RetryJob.
// Partial updates merge onto the source job's existing resources_override and
// must produce positive cpu_millis and memory_bytes and non-negative disk_bytes.
type RetryJobResourcesOverride struct {
	CPUMillis   *int64 `json:"cpu_millis,omitempty"`
	MemoryBytes *int64 `json:"memory_bytes,omitempty"`
	DiskBytes   *int64 `json:"disk_bytes,omitempty"`
}

// RetryJobOverrides holds optional scheduling, resource, dependency-remap, and
// budget overrides applied when cloning a terminal job for retry.
type RetryJobOverrides struct {
	PoolID            *string                    `json:"pool_id,omitempty"`
	ProfileID         *string                    `json:"profile_id,omitempty"`
	Priority          *int64                     `json:"priority,omitempty"`
	ResourcesOverride *RetryJobResourcesOverride `json:"resources_override,omitempty"`
	BudgetID          *string                    `json:"budget_id,omitempty"`
	DependsOnRemap    map[string]string          `json:"depends_on_remap,omitempty"`
}

func (o RetryJobOverrides) isEmpty() bool {
	return o.PoolID == nil && o.ProfileID == nil && o.Priority == nil && o.ResourcesOverride == nil && o.BudgetID == nil && len(o.DependsOnRemap) == 0
}

func nonEmptyRetryJobOverrides(o RetryJobOverrides) *RetryJobOverrides {
	if o.isEmpty() {
		return nil
	}
	cp := o
	return &cp
}

type retryJobIdempotencyPayload struct {
	ExpectedDispatchMode *domain.DispatchMode `json:"expected_dispatch_mode,omitempty"`
	Overrides            *RetryJobOverrides   `json:"overrides,omitempty"`
}

func retryJobRequestPayload(expectedDispatchMode *domain.DispatchMode, o RetryJobOverrides) retryJobIdempotencyPayload {
	return retryJobIdempotencyPayload{
		ExpectedDispatchMode: expectedDispatchMode,
		Overrides:            nonEmptyRetryJobOverrides(o),
	}
}

func resolveAndValidateRetryJobOverrides(overrides []RetryJobOverrides) (RetryJobOverrides, error) {
	if len(overrides) > 1 {
		return RetryJobOverrides{}, badRequest("at most one RetryJobOverrides argument may be provided", nil)
	}
	if len(overrides) == 0 {
		return RetryJobOverrides{}, nil
	}
	if err := validateRetryJobOverrides(overrides[0]); err != nil {
		return RetryJobOverrides{}, err
	}
	return overrides[0], nil
}

func validateRetryJobOverrides(overrides RetryJobOverrides) error {
	if overrides.PoolID != nil {
		if err := domain.ValidateEntityID(domain.KindPool, *overrides.PoolID); err != nil {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("pool_id: %s", err.Error()), err)
		}
	}
	if overrides.ProfileID != nil {
		if err := domain.ValidateEntityID(domain.KindExecutionProfile, *overrides.ProfileID); err != nil {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("profile_id: %s", err.Error()), err)
		}
	}
	if overrides.BudgetID != nil {
		if err := domain.ValidateEntityID(domain.KindBudget, *overrides.BudgetID); err != nil {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("budget_id: %s", err.Error()), err)
		}
	}
	if overrides.ResourcesOverride != nil {
		if overrides.ResourcesOverride.CPUMillis != nil && *overrides.ResourcesOverride.CPUMillis <= 0 {
			return unprocessable(ErrCodeUnprocessable, "resources_override.cpu_millis: must be positive", nil)
		}
		if overrides.ResourcesOverride.MemoryBytes != nil && *overrides.ResourcesOverride.MemoryBytes <= 0 {
			return unprocessable(ErrCodeUnprocessable, "resources_override.memory_bytes: must be positive", nil)
		}
		if overrides.ResourcesOverride.DiskBytes != nil && *overrides.ResourcesOverride.DiskBytes < 0 {
			return unprocessable(ErrCodeUnprocessable, "resources_override.disk_bytes: must be non-negative", nil)
		}
	}
	return validateRetryDependsOnRemap(overrides.DependsOnRemap)
}

func validateRetryDependsOnRemap(remap map[string]string) error {
	for oldID, newID := range remap {
		if err := domain.ValidateEntityID(domain.KindJob, oldID); err != nil {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("depends_on_remap[%q]: %s", oldID, err.Error()), err)
		}
		if err := domain.ValidateEntityID(domain.KindJob, newID); err != nil {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("depends_on_remap[%q]: %s", oldID, err.Error()), err)
		}
	}
	return nil
}

func cloneJobForRetry(source domain.Job, idempotencyKey string) domain.Job {
	sourceID := source.ID
	cloned := domain.Job{
		TenantID:       source.TenantID,
		PoolID:         source.PoolID,
		SourceID:       source.SourceID,
		ProfileID:      source.ProfileID,
		Priority:       source.Priority,
		TrustTier:      source.TrustTier,
		HandoffMode:    source.HandoffMode,
		EstimatedUnits: source.EstimatedUnits,
		IdempotencyKey: idempotencyKey,
		State:          domain.JobQueued,
		RetryOfJobID:   &sourceID,
		Impact:         source.Impact,
		TriggerContext: source.TriggerContext.Clone(),
		Services:       sidecar.CloneServiceContainers(source.Services),
	}
	if len(source.DependsOn) > 0 {
		cloned.DependsOn = cloneJobDependencies(source.DependsOn)
	}
	if source.ResourcesOverride != nil {
		override := *source.ResourcesOverride
		if source.ResourcesOverride.DiskBytes != nil {
			disk := *source.ResourcesOverride.DiskBytes
			override.DiskBytes = &disk
		}
		cloned.ResourcesOverride = &override
	}
	if source.BudgetID != nil {
		budgetID := *source.BudgetID
		cloned.BudgetID = &budgetID
	}
	if source.RetryPolicy != nil {
		cloned.RetryPolicy = source.RetryPolicy.Clone()
	}
	return cloned
}

func applyScalarRetryOverrides(source domain.Job, cloned *domain.Job, overrides RetryJobOverrides) []string {
	changed := make([]string, 0, 6)
	if overrides.BudgetID != nil {
		budgetID := *overrides.BudgetID
		cloned.BudgetID = &budgetID
		if source.BudgetID == nil || *source.BudgetID != budgetID {
			changed = append(changed, "budget_id")
		}
	}
	if overrides.PoolID != nil {
		cloned.PoolID = *overrides.PoolID
		if *overrides.PoolID != source.PoolID {
			changed = append(changed, "pool_id")
		}
	}
	if overrides.Priority != nil {
		cloned.Priority = *overrides.Priority
		if *overrides.Priority != source.Priority {
			changed = append(changed, "priority")
		}
	}
	if overrides.ProfileID != nil {
		cloned.ProfileID = *overrides.ProfileID
		if *overrides.ProfileID != source.ProfileID {
			changed = append(changed, "profile_id")
		}
	}
	return changed
}

func applyRetryJobOverrides(source domain.Job, idempotencyKey string, overrides RetryJobOverrides) (domain.Job, []string, error) {
	cloned := cloneJobForRetry(source, idempotencyKey)
	changed := applyScalarRetryOverrides(source, &cloned, overrides)
	if overrides.ResourcesOverride != nil {
		merged, err := mergeRetryResourcesOverride(source.ResourcesOverride, overrides.ResourcesOverride)
		if err != nil {
			return domain.Job{}, nil, err
		}
		cloned.ResourcesOverride = &merged
		if !resourcesEqual(source.ResourcesOverride, cloned.ResourcesOverride) {
			changed = append(changed, "resources_override")
		}
	}
	if len(overrides.DependsOnRemap) > 0 && len(cloned.DependsOn) > 0 {
		remapped, didChange, err := remapJobDependencies(cloned.DependsOn, overrides.DependsOnRemap)
		if err != nil {
			return domain.Job{}, nil, err
		}
		cloned.DependsOn = remapped
		if didChange {
			changed = append(changed, "depends_on")
		}
	}
	return cloned, changed, nil
}

func cloneJobDependencies(deps []domain.JobDependency) []domain.JobDependency {
	out := make([]domain.JobDependency, len(deps))
	for i, dep := range deps {
		out[i] = dep
		if len(dep.ArtifactInputs) > 0 {
			out[i].ArtifactInputs = append([]domain.ArtifactInput(nil), dep.ArtifactInputs...)
		}
		if len(dep.OutputInputs) > 0 {
			out[i].OutputInputs = append([]domain.OutputInput(nil), dep.OutputInputs...)
		}
	}
	return out
}

func remapJobDependencies(deps []domain.JobDependency, remap map[string]string) ([]domain.JobDependency, bool, error) {
	out := cloneJobDependencies(deps)
	seen := make(map[string]struct{}, len(out))
	changed := false
	for i := range out {
		if replacement, ok := remap[out[i].JobID]; ok {
			if replacement != out[i].JobID {
				changed = true
			}
			out[i].JobID = replacement
		}
		if _, dup := seen[out[i].JobID]; dup {
			return nil, false, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("depends_on_remap produces duplicate dependency %q", out[i].JobID), nil)
		}
		seen[out[i].JobID] = struct{}{}
	}
	return out, changed, nil
}

// suppliedRetryOverrideFieldNames returns the sorted field names present in a
// validated RetryJobOverrides payload without comparing against a source job.
//
// Unlike applyRetryJobOverrides (which diffs against the live source job and
// omits no-op overrides), this helper is used exclusively by
// recoverRetryJobWithoutSource after a double-fault where retry finalization
// was interrupted after clone persistence and the source job was deleted before
// recovery. Reporting the request-hash-bound supplied override keys is an
// intentional bounded best-effort fallback so source-less recovery does not
// require expanding the public domain.Job wire schema or adding extra Valkey
// state.
func suppliedRetryOverrideFieldNames(overrides RetryJobOverrides) []string {
	fields := make([]string, 0, 6)
	if overrides.BudgetID != nil {
		fields = append(fields, "budget_id")
	}
	if len(overrides.DependsOnRemap) > 0 {
		fields = append(fields, "depends_on")
	}
	if overrides.PoolID != nil {
		fields = append(fields, "pool_id")
	}
	if overrides.Priority != nil {
		fields = append(fields, "priority")
	}
	if overrides.ProfileID != nil {
		fields = append(fields, "profile_id")
	}
	if overrides.ResourcesOverride != nil &&
		(overrides.ResourcesOverride.CPUMillis != nil ||
			overrides.ResourcesOverride.MemoryBytes != nil ||
			overrides.ResourcesOverride.DiskBytes != nil) {
		fields = append(fields, "resources_override")
	}
	return fields
}

func mergeRetryResourcesOverride(base *domain.Resources, override *RetryJobResourcesOverride) (domain.Resources, error) {
	var merged domain.Resources
	if base != nil {
		merged.CPUMillis = base.CPUMillis
		merged.MemoryBytes = base.MemoryBytes
		if base.DiskBytes != nil {
			disk := *base.DiskBytes
			merged.DiskBytes = &disk
		}
	}
	if override.CPUMillis != nil {
		merged.CPUMillis = *override.CPUMillis
	}
	if override.MemoryBytes != nil {
		merged.MemoryBytes = *override.MemoryBytes
	}
	if override.DiskBytes != nil {
		disk := *override.DiskBytes
		merged.DiskBytes = &disk
	}
	if merged.CPUMillis <= 0 {
		return domain.Resources{}, unprocessable(ErrCodeUnprocessable, "resources_override.cpu_millis: must be positive", nil)
	}
	if merged.MemoryBytes <= 0 {
		return domain.Resources{}, unprocessable(ErrCodeUnprocessable, "resources_override.memory_bytes: must be positive", nil)
	}
	if merged.DiskBytes != nil && *merged.DiskBytes < 0 {
		return domain.Resources{}, unprocessable(ErrCodeUnprocessable, "resources_override.disk_bytes: must be non-negative", nil)
	}
	return merged, nil
}

func resourcesEqual(a, b *domain.Resources) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.CPUMillis != b.CPUMillis || a.MemoryBytes != b.MemoryBytes {
		return false
	}
	if a.DiskBytes == nil && b.DiskBytes == nil {
		return true
	}
	if a.DiskBytes == nil || b.DiskBytes == nil {
		return false
	}
	return *a.DiskBytes == *b.DiskBytes
}
