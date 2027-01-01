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

// ServiceContainer declares an ephemeral OCI sidecar container attached to the
// attempt's isolated per-attempt bridge network under Name as its DNS alias.
type ServiceContainer struct {
	Name      string                 `json:"name"`
	Image     string                 `json:"image"`
	Env       map[string]string      `json:"env,omitempty"`
	Ports     []int32                `json:"ports,omitempty"`
	Readiness *ServiceReadinessCheck `json:"readiness,omitempty"`
	Resources *ServiceResources      `json:"resources,omitempty"`
}

// ServiceReadinessCheck configures bounded readiness polling for a sidecar container.
type ServiceReadinessCheck struct {
	TCPPort    int32 `json:"tcp_port,omitempty"`
	TimeoutSec int64 `json:"timeout_sec,omitempty"`
	IntervalMs int64 `json:"interval_ms,omitempty"`
}

// ServiceResources bounds per-sidecar CPU and memory limits.
type ServiceResources struct {
	CPUMillis   int64 `json:"cpu_millis,omitempty"`
	MemoryBytes int64 `json:"memory_bytes,omitempty"`
}

func (j *Job) validateJobServices(primaryCPU, primaryMem int64) error {
	if len(j.Services) > 8 {
		return invalid(KindJob, "services", "must have at most 8 services")
	}
	seen, totalCPU, totalMem := make(map[string]struct{}, len(j.Services)), primaryCPU, primaryMem
	for i, svc := range j.Services {
		p := fmt.Sprintf("services[%d]", i)
		if _, dup := seen[svc.Name]; dup || !validServiceDNS(svc.Name) {
			return invalid(KindJob, p+".name", fmt.Sprintf("invalid or duplicate DNS alias %q", svc.Name))
		}
		seen[svc.Name] = struct{}{}
		if err := validateServiceSpec(p, svc); err != nil {
			return err
		}
		if r := svc.Resources; r != nil {
			if r.CPUMillis > 64_000-totalCPU || r.MemoryBytes > (128<<30)-totalMem {
				return invalid(KindJob, "services", "combined primary and sidecar resources exceed ceiling")
			}
			totalCPU, totalMem = totalCPU+r.CPUMillis, totalMem+r.MemoryBytes
		}
	}
	return nil
}

func validServiceDNS(s string) bool {
	if len(s) == 0 || len(s) > 63 || s == "localhost" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if c := s[i]; (c < 'a' || c > 'z') && (c < '0' || c > '9') && (c != '-' || i == 0 || i == len(s)-1) {
			return false
		}
	}
	return true
}

func validateServiceSpec(p string, svc ServiceContainer) error {
	if name, dg, ok := strings.Cut(svc.Image, "@"); len(svc.Image) == 0 || len(svc.Image) > 512 || strings.Contains(svc.Image, "${{") || strings.ContainsAny(svc.Image, " \t\r\n\x00") || !ok || strings.TrimSpace(name) == "" || !ValidSHA256Digest(dg) {
		return invalid(KindJob, p+".image", "must be pinned by immutable @sha256:<64 lowercase hex> digest")
	}
	if err := validateServiceEnvAndPorts(p, svc); err != nil {
		return err
	}
	return validateServiceBounds(p, svc)
}

func validateServiceEnvAndPorts(p string, svc ServiceContainer) error {
	if len(svc.Env) > 64 || len(svc.Ports) > 16 {
		return invalid(KindJob, p, "exceeds maximum env entries (64) or ports (16)")
	}
	for k, v := range svc.Env {
		if strings.ContainsRune(v, '\x00') || strings.Contains(v, "${{") || !isPOSIXEnvName(k) {
			return invalid(KindJob, p+".env", fmt.Sprintf("invalid environment variable entry %q", k))
		}
	}
	seen := make(map[int32]struct{}, len(svc.Ports))
	for _, port := range svc.Ports {
		if _, dup := seen[port]; dup || port < 1 || port > 65535 {
			return invalid(KindJob, p+".ports", "ports must be unique values between 1 and 65535")
		}
		seen[port] = struct{}{}
	}
	return nil
}

func isPOSIXEnvName(k string) bool {
	if k == "" || len(k) > maxOutputKeyB {
		return false
	}
	for i := 0; i < len(k); i++ {
		if c := k[i] | 0x20; k[i] != '_' && (c < 'a' || c > 'z') && (i == 0 || k[i] < '0' || k[i] > '9') {
			return false
		}
	}
	return true
}

func validateServiceBounds(p string, svc ServiceContainer) error {
	if r := svc.Readiness; r != nil && (r.TCPPort < 0 || r.TCPPort > 65535 || r.TimeoutSec < 0 || r.TimeoutSec > 300 || (r.IntervalMs != 0 && (r.IntervalMs < 50 || r.IntervalMs > 30_000))) {
		return invalid(KindJob, p+".readiness", "readiness settings out of bounds")
	}
	if res := svc.Resources; res != nil && (res.CPUMillis < 0 || res.CPUMillis > 16_000 || res.MemoryBytes < 0 || res.MemoryBytes > 32<<30) {
		return invalid(KindJob, p+".resources", "sidecar resource limits out of bounds")
	}
	return nil
}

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
	if !isPOSIXEnvName(name) {
		return false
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
	if err := validateOutputsKV(KindJob, "outputs", j.Outputs, false); err != nil || j.ResolvedOutputs == nil {
		return err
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
		if err := ValidateArtifactDestPath(input.Dest); input.Dest != "" && err != nil {
			return invalid(kind, itemField+".dest", err.Error())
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
	if err := checkRef(kind, "source_id", j.SourceID, KindSource); j.SourceID != "" && err != nil {
		return err
	}
	for _, err := range []error{
		checkNonEmpty(kind, "tenant_id", j.TenantID), checkNonEmpty(kind, "trust_tier", j.TrustTier), checkNonEmpty(kind, "idempotency_key", j.IdempotencyKey),
		j.validateApprovalGateRunnerless(), checkOptRef(kind, "retry_of_job_id", j.RetryOfJobID, KindJob),
		checkOptRef(kind, "approval_id", j.ApprovalID, KindApproval), j.validateDependsOn(), j.TriggerContext.Validate(kind, "trigger_context"),
	} {
		if err != nil {
			return err
		}
	}
	if j.RetryOfJobID != nil && *j.RetryOfJobID == j.ID {
		return invalid(kind, "retry_of_job_id", "must not reference the job itself")
	}
	if j.State == JobQueued || j.State == JobAwaitingApproval || j.State == JobSucceeded || j.State == JobCancelled {
		return nil
	}
	return invalid(kind, "state", fmt.Sprintf("invalid approval_gate state %q", j.State))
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
