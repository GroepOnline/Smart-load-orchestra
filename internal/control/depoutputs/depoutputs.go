package depoutputs

import (
	"context"
	"maps"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	domainoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/outputs"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

// Failure describes a fail-closed output resolution failure on an upstream edge.
type Failure struct {
	UpstreamID string
	Reason     string
}

// HasInputs reports whether any dependency edge declares output_inputs.
func HasInputs(deps []domain.JobDependency) bool {
	for _, dep := range deps {
		if len(dep.OutputInputs) > 0 {
			return true
		}
	}
	return false
}

func sanitizeValue(key, val string) string {
	if redact.IsSensitiveKey(key) {
		return redact.RedactedValue
	}
	if scrubbed, ok := redact.ScrubStringValue(val); ok {
		return scrubbed
	}
	return val
}

func applyDep(job domain.Job, dep domain.JobDependency, upstream *domain.Job, envMap, needsMap map[string]string) *Failure {
	if len(dep.OutputInputs) == 0 {
		return nil
	}
	if upstream == nil {
		for _, binding := range dep.OutputInputs {
			if binding.Required {
				return &Failure{UpstreamID: dep.JobID, Reason: "missing_output:" + binding.Key}
			}
		}
		return nil
	}
	if upstream.TenantID != job.TenantID || upstream.TrustTier != job.TrustTier {
		return &Failure{UpstreamID: dep.JobID, Reason: "isolation_violation"}
	}
	for _, binding := range dep.OutputInputs {
		rawVal, ok := upstream.Outputs[binding.Key]
		if !ok {
			if binding.Required {
				return &Failure{UpstreamID: dep.JobID, Reason: "missing_output:" + binding.Key}
			}
			continue
		}
		val := sanitizeValue(binding.Key, rawVal)
		if binding.Env != "" {
			envMap[binding.Env] = val
		} else if binding.NeedsJobID == "" {
			envMap[binding.Key] = val
		}
		if binding.NeedsJobID != "" {
			needsMap[binding.NeedsJobID+"."+binding.Key] = val
		}
	}
	return nil
}

// Resolve computes the server-attached ResolvedJobOutputs for job from loaded
// upstream jobs, enforcing same-tenant and same-trust-tier isolation.
func Resolve(job domain.Job, upstreams map[string]*domain.Job) (*domain.ResolvedJobOutputs, *Failure) {
	if !HasInputs(job.DependsOn) {
		return nil, nil
	}
	envMap := make(map[string]string)
	needsMap := make(map[string]string)
	for _, dep := range job.DependsOn {
		if fail := applyDep(job, dep, upstreams[dep.JobID], envMap, needsMap); fail != nil {
			return nil, fail
		}
	}
	if len(envMap) == 0 && len(needsMap) == 0 {
		return nil, nil
	}
	resolved := &domain.ResolvedJobOutputs{}
	if len(envMap) > 0 {
		resolved.Env = envMap
	}
	if len(needsMap) > 0 {
		resolved.Needs = needsMap
	}
	if _, err := domainoutputs.ValidateResolved(resolved, domain.TriggerEnvPrefix); err != nil {
		return nil, &Failure{UpstreamID: job.ID, Reason: "output_budget_exceeded"}
	}
	return resolved, nil
}

// Equal reports whether two ResolvedJobOutputs snapshots are identical.
func Equal(a, b *domain.ResolvedJobOutputs) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return maps.Equal(a.Env, b.Env) && maps.Equal(a.Needs, b.Needs)
}

// AttachOps provides the control-plane callbacks needed to resolve and persist
// server-attached dependency outputs onto a queued job.
type AttachOps struct {
	Preload     func(ctx context.Context, ids []string, cache map[string]*domain.Job) error
	LoadJob     func(ctx context.Context, id string) (domain.Job, error)
	IsNotFound  func(err error) bool
	PutJob      func(ctx context.Context, current, next domain.Job) (domain.Job, error)
	IsRetryable func(err error) bool
	CancelJob   func(ctx context.Context, job domain.Job, fail Failure) (domain.Job, error)
	Exhausted   func(jobID string) error
}

func loadUpstreamCache(ctx context.Context, job domain.Job, cache map[string]*domain.Job, ops AttachOps) (map[string]*domain.Job, error) {
	if cache == nil {
		cache = make(map[string]*domain.Job, len(job.DependsOn))
	}
	if ops.Preload != nil {
		ids := make([]string, len(job.DependsOn))
		for i, dep := range job.DependsOn {
			ids[i] = dep.JobID
		}
		if err := ops.Preload(ctx, ids, cache); err != nil {
			return nil, err
		}
	}
	for _, dep := range job.DependsOn {
		if len(dep.OutputInputs) == 0 {
			continue
		}
		if _, ok := cache[dep.JobID]; ok {
			continue
		}
		upstream, err := ops.LoadJob(ctx, dep.JobID)
		if err != nil {
			if ops.IsNotFound(err) {
				cache[dep.JobID] = nil
				continue
			}
			return nil, err
		}
		u := upstream
		cache[dep.JobID] = &u
	}
	return cache, nil
}

func persistResolvedOutputs(ctx context.Context, job domain.Job, resolved *domain.ResolvedJobOutputs, ops AttachOps) (domain.Job, error) {
	current := job
	for attempt := range 3 {
		if current.State != domain.JobQueued || Equal(current.ResolvedOutputs, resolved) {
			return current, nil
		}
		next := current
		next.ResolvedOutputs = resolved.Clone()
		updated, err := ops.PutJob(ctx, current, next)
		if err == nil {
			return updated, nil
		}
		if !ops.IsRetryable(err) || attempt+1 >= 3 {
			return domain.Job{}, err
		}
		if current, err = ops.LoadJob(ctx, current.ID); err != nil {
			return domain.Job{}, err
		}
	}
	return domain.Job{}, ops.Exhausted(job.ID)
}

// ResolveAndAttach resolves upstream outputs for job, cancels job fail-closed
// on isolation/required-output failure, or persists ResolvedOutputs with bounded
// revision retries.
func ResolveAndAttach(ctx context.Context, job domain.Job, cache map[string]*domain.Job, ops AttachOps) (domain.Job, bool, error) {
	if !HasInputs(job.DependsOn) {
		return job, false, nil
	}
	loaded, err := loadUpstreamCache(ctx, job, cache, ops)
	if err != nil {
		return job, false, err
	}
	resolved, fail := Resolve(job, loaded)
	if fail != nil {
		cancelled, err := ops.CancelJob(ctx, job, *fail)
		return cancelled, true, err
	}
	if resolved == nil || Equal(job.ResolvedOutputs, resolved) {
		return job, false, nil
	}
	updated, err := persistResolvedOutputs(ctx, job, resolved, ops)
	return updated, false, err
}
