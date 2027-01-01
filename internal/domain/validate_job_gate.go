package domain

import (
	"fmt"
	"maps"
	"strings"
	"unicode/utf8"
)

const (
	maxOutputKeys = 64
	maxOutputKeyB = 128
	maxOutputValB = 8 * 1024
	maxOutputTotB = 64 * 1024
)

// JobMatrixConfig groups optional matrix strategy fields on Job.
type JobMatrixConfig struct {
	MatrixGroupID *string `json:"matrix_group_id,omitempty"`
	FailFast      *bool   `json:"fail_fast,omitempty"`
	MaxParallel   *int64  `json:"max_parallel,omitempty"`
}

// OutputInput binds one upstream output key to a downstream env var or needs expr.
type OutputInput struct {
	Key        string `json:"key"`
	Env        string `json:"env,omitempty"`
	NeedsJobID string `json:"needs_job_id,omitempty"`
	Required   bool   `json:"required,omitempty"`
}

// ResolvedJobOutputs carries server-attached resolved upstream outputs on a Job.
type ResolvedJobOutputs struct {
	Env   map[string]string `json:"env,omitempty"`
	Needs map[string]string `json:"needs,omitempty"`
}

// Clone returns a deep copy of r.
func (r *ResolvedJobOutputs) Clone() *ResolvedJobOutputs {
	if r == nil {
		return nil
	}
	return &ResolvedJobOutputs{Env: maps.Clone(r.Env), Needs: maps.Clone(r.Needs)}
}

func validOutputKey(k string) bool {
	return k != "" && len(k) <= maxOutputKeyB && utf8.ValidString(k) && !strings.ContainsAny(k, "=\r\n\x00 \t")
}

var forbiddenOutputEnv = map[string]bool{"PATH": true, "CI": true, "GIT_TERMINAL_PROMPT": true, "CHEF_OUTPUT": true, "PWD": true, "OLDPWD": true, "SHLVL": true, "_": true, "HOME": true, "TMPDIR": true, "TEMP": true, "TMP": true, "GOPATH": true, "GOMODCACHE": true, "CARGO_HOME": true, "RUSTUP_HOME": true}

func validOutputEnv(name string) bool {
	if name == "" || len(name) > maxOutputKeyB {
		return false
	}
	for i, r := range name {
		if c := r | 0x20; r != '_' && (c < 'a' || c > 'z') && (i == 0 || r < '0' || r > '9') {
			return false
		}
	}
	u := strings.ToUpper(name)
	return !forbiddenOutputEnv[u] && !strings.Contains(u, "CACHE") && !strings.HasPrefix(u, "GITHUB_") && !strings.HasPrefix(u, "RUNNER_") && !strings.HasPrefix(u, TriggerEnvPrefix)
}

func validateOutputsKV(kind EntityKind, field string, m map[string]string, checkEnv bool) error {
	if len(m) > maxOutputKeys {
		return invalid(kind, field, fmt.Sprintf("must have at most %d entries", maxOutputKeys))
	}
	total := 0
	for k, v := range m {
		if (checkEnv && !validOutputEnv(k)) || (!checkEnv && !validOutputKey(k)) {
			return invalid(kind, field, fmt.Sprintf("invalid output key %q", k))
		}
		if len(v) > maxOutputValB || !utf8.ValidString(v) || strings.ContainsRune(v, '\x00') {
			return invalid(kind, field, fmt.Sprintf("value for %q exceeds bounds or is invalid UTF-8", k))
		}
		if total += len(k) + len(v); total > maxOutputTotB {
			return invalid(kind, field, fmt.Sprintf("exceeds maximum total size of %d bytes", maxOutputTotB))
		}
	}
	return nil
}

func validateOutputInputs(kind EntityKind, field string, inputs []OutputInput) error {
	if len(inputs) > maxOutputKeys {
		return invalid(kind, field, fmt.Sprintf("must have at most %d output inputs", maxOutputKeys))
	}
	for i, in := range inputs {
		p := fmt.Sprintf("%s[%d]", field, i)
		if !validOutputKey(in.Key) {
			return invalid(kind, p+".key", "invalid output key")
		}
		if in.Env != "" && !validOutputEnv(in.Env) {
			return invalid(kind, p+".env", "invalid or reserved env name")
		}
		if in.NeedsJobID != "" && (len(in.NeedsJobID) > maxOutputKeyB || strings.ContainsAny(in.NeedsJobID, " \t\r\n\x00.")) {
			return invalid(kind, p+".needs_job_id", "must be a valid workflow job identifier")
		}
		if in.Env == "" && in.NeedsJobID == "" && !validOutputEnv(in.Key) {
			return invalid(kind, p, "must specify env or needs_job_id when key is not a valid env name")
		}
	}
	return nil
}

func (j *Job) validateJobOutputs() error {
	if err := validateOutputsKV(KindJob, "outputs", j.Outputs, false); err != nil {
		return err
	}
	if j.ResolvedOutputs == nil {
		return nil
	}
	if err := validateOutputsKV(KindJob, "resolved_outputs.env", j.ResolvedOutputs.Env, true); err != nil {
		return err
	}
	return validateOutputsKV(KindJob, "resolved_outputs.needs", j.ResolvedOutputs.Needs, false)
}

func validateAttemptOutputs(kind EntityKind, a *Attempt, terminal bool) error {
	if len(a.Outputs) == 0 {
		return nil
	}
	if !terminal {
		return invalid(kind, "outputs", "must be absent before a terminal outcome")
	}
	return validateOutputsKV(kind, "outputs", a.Outputs, false)
}

func validateJobDependencyArtifactInputs(kind EntityKind, field string, inputs []ArtifactInput) error {
	if len(inputs) > MaxJobDependencyArtifactInputs {
		return invalid(kind, field, fmt.Sprintf("must have at most %d artifact inputs", MaxJobDependencyArtifactInputs))
	}
	for i, input := range inputs {
		itemField := fmt.Sprintf("%s[%d]", field, i)
		if err := validateArtifactPathPattern(input.Path); err != nil {
			return invalid(kind, itemField+".path", err.Error())
		}
		if input.Dest != "" {
			if err := ValidateArtifactDestPath(input.Dest); err != nil {
				return invalid(kind, itemField+".dest", err.Error())
			}
		}
	}
	return nil
}

// JobDependency declares one upstream job dependency edge.
type JobDependency struct {
	JobID          string          `json:"job_id"`
	AllowFailure   bool            `json:"allow_failure,omitempty"`
	ArtifactInputs []ArtifactInput `json:"artifact_inputs,omitempty"`
	OutputInputs   []OutputInput   `json:"output_inputs,omitempty"`
}

// IsApprovalGate reports whether j is a runner-less manual approval gate node.
func (j Job) IsApprovalGate() bool { return j.Kind == JobKindApprovalGate }

func (j *Job) validateApprovalGate() error {
	const kind = KindJob
	for _, f := range []struct{ name, val string }{{"tenant_id", j.TenantID}, {"trust_tier", j.TrustTier}, {"idempotency_key", j.IdempotencyKey}} {
		if err := checkNonEmpty(kind, f.name, f.val); err != nil {
			return err
		}
	}
	if j.SourceID != "" {
		if err := checkRef(kind, "source_id", j.SourceID, KindSource); err != nil {
			return err
		}
	}
	if err := j.validateApprovalGateRunnerless(); err != nil {
		return err
	}
	if err := checkOptRef(kind, "retry_of_job_id", j.RetryOfJobID, KindJob); err != nil {
		return err
	}
	if j.RetryOfJobID != nil && *j.RetryOfJobID == j.ID {
		return invalid(kind, "retry_of_job_id", "must not reference the job itself")
	}
	if err := j.validateDependsOn(); err != nil {
		return err
	}
	if err := j.TriggerContext.Validate(kind, "trigger_context"); err != nil {
		return err
	}
	switch j.State {
	case JobQueued, JobAwaitingApproval, JobSucceeded, JobCancelled:
		return nil
	default:
		return invalid(kind, "state", fmt.Sprintf("invalid approval_gate state %q", j.State))
	}
}

func (j *Job) validateApprovalGateRunnerless() error {
	const msg = "must be omitted for approval_gate jobs"
	for _, c := range []struct {
		bad        bool
		field, msg string
	}{
		{j.PoolID != "", "pool_id", msg}, {j.ProfileID != "", "profile_id", msg},
		{j.HandoffMode != "", "handoff_mode", msg}, {j.EstimatedUnits != 0, "estimated_units", "must be 0 or omitted for approval_gate jobs"},
		{j.BudgetID != nil, "budget_id", msg}, {j.ResourcesOverride != nil, "resources_override", msg},
		{j.LatestAttemptID != nil, "latest_attempt_id", msg}, {j.Impact != nil, "impact", msg},
	} {
		if c.bad {
			return invalid(KindJob, c.field, c.msg)
		}
	}
	return nil
}
