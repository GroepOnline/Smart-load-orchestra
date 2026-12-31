package domain

import (
	"fmt"
	"slices"
	"strings"
)

// MaxWorkflowSteps is the domain/schema upper bound on steps in one
// WorkflowTemplate so Valkey batch loads remain bounded.
const MaxWorkflowSteps = 64

// WorkflowStepDependency declares an intra-workflow dependency edge targeting
// another step's local step_id.
type WorkflowStepDependency struct {
	StepID         string          `json:"step_id"`
	AllowFailure   bool            `json:"allow_failure,omitempty"`
	ArtifactInputs []ArtifactInput `json:"artifact_inputs,omitempty"`
}

// WorkflowStepTemplate defines one named DAG node inside a WorkflowTemplate.
type WorkflowStepTemplate struct {
	StepID                 string                   `json:"step_id"`
	Kind                   JobKind                  `json:"kind,omitempty"`
	TenantID               string                   `json:"tenant_id"`
	PoolID                 string                   `json:"pool_id,omitempty"`
	SourceID               string                   `json:"source_id,omitempty"`
	ProfileID              string                   `json:"profile_id,omitempty"`
	Priority               int64                    `json:"priority"`
	TrustTier              string                   `json:"trust_tier"`
	HandoffMode            HandoffMode              `json:"handoff_mode,omitempty"`
	EstimatedUnits         int64                    `json:"estimated_units,omitempty"`
	ResourcesOverride      *Resources               `json:"resources_override,omitempty"`
	BudgetID               *string                  `json:"budget_id,omitempty"`
	DependsOn              []WorkflowStepDependency `json:"depends_on,omitempty"`
	Impact                 *JobImpact               `json:"impact,omitempty"`
	TriggerContextBindings *TriggerContextBindings  `json:"trigger_context_bindings,omitempty"`
}

// IsApprovalGate reports whether s declares a runner-less manual approval gate step.
func (s WorkflowStepTemplate) IsApprovalGate() bool {
	return s.Kind == JobKindApprovalGate
}

// JobTemplate returns the ScheduleJobTemplate projection of this workflow step.
func (s WorkflowStepTemplate) JobTemplate() ScheduleJobTemplate {
	return ScheduleJobTemplate{
		TenantID:               s.TenantID,
		PoolID:                 s.PoolID,
		SourceID:               s.SourceID,
		ProfileID:              s.ProfileID,
		Priority:               s.Priority,
		TrustTier:              s.TrustTier,
		HandoffMode:            s.HandoffMode,
		EstimatedUnits:         s.EstimatedUnits,
		ResourcesOverride:      s.ResourcesOverride,
		BudgetID:               s.BudgetID,
		Impact:                 s.Impact,
		TriggerContextBindings: s.TriggerContextBindings,
	}
}

// WorkflowTemplate declares an acyclic multi-step DAG of jobs materialized by a
// Schedule or EventTrigger.
type WorkflowTemplate struct {
	Steps []WorkflowStepTemplate `json:"steps"`
}

// Validate checks step count bounds, unique step IDs, per-step job template
// invariants, tenant homogeneity, dependency bounds, and acyclicity.
func (w *WorkflowTemplate) Validate(kind EntityKind) error {
	if w == nil || len(w.Steps) == 0 {
		return invalid(kind, "workflow_template.steps", "must contain at least one step")
	}
	if len(w.Steps) > MaxWorkflowSteps {
		return invalid(kind, "workflow_template.steps", fmt.Sprintf("must contain at most %d steps", MaxWorkflowSteps))
	}
	seenIDs := make(map[string]int, len(w.Steps))
	var tenantID string
	for i := range w.Steps {
		step := &w.Steps[i]
		prefix := fmt.Sprintf("workflow_template.steps[%d]", i)
		if !validWorkflowStepID(step.StepID) {
			return invalid(kind, prefix+".step_id", fmt.Sprintf("invalid step_id %q", step.StepID))
		}
		if _, dup := seenIDs[step.StepID]; dup {
			return invalid(kind, prefix+".step_id", fmt.Sprintf("duplicate step_id %q", step.StepID))
		}
		seenIDs[step.StepID] = i
		if err := validateWorkflowStepTemplate(kind, prefix, step); err != nil {
			return err
		}
		if tenantID == "" {
			tenantID = step.TenantID
		} else if step.TenantID != tenantID {
			return invalid(kind, prefix+".tenant_id", "all workflow steps must belong to the same tenant")
		}
		if len(step.DependsOn) > MaxJobDependencies {
			return invalid(kind, prefix+".depends_on", fmt.Sprintf("exceeds maximum of %d dependencies", MaxJobDependencies))
		}
	}
	if err := validateWorkflowDependencies(kind, w.Steps, seenIDs); err != nil {
		return err
	}
	if _, err := w.TopologicalOrder(); err != nil {
		return invalid(kind, "workflow_template.steps", err.Error())
	}
	return nil
}

func validateWorkflowStepTemplate(kind EntityKind, prefix string, step *WorkflowStepTemplate) error {
	if step.Kind != "" && !step.Kind.Valid() {
		return invalid(kind, prefix+".kind", fmt.Sprintf("invalid value %q", step.Kind))
	}
	if !step.IsApprovalGate() {
		tpl := step.JobTemplate()
		return validateScheduleJobTemplate(kind, prefix, &tpl)
	}
	if err := checkNonEmpty(kind, prefix+".tenant_id", step.TenantID); err != nil {
		return err
	}
	if err := checkNonEmpty(kind, prefix+".trust_tier", step.TrustTier); err != nil {
		return err
	}
	if step.Priority < 0 || step.Priority > 100 {
		return invalid(kind, prefix+".priority", "must be between 0 and 100")
	}
	if step.SourceID != "" {
		if err := checkRef(kind, prefix+".source_id", step.SourceID, KindSource); err != nil {
			return err
		}
	}
	return validateApprovalGateStepRunnerless(kind, prefix, step)
}

func validateApprovalGateStepRunnerless(kind EntityKind, prefix string, step *WorkflowStepTemplate) error {
	if step.PoolID != "" {
		return invalid(kind, prefix+".pool_id", "must be omitted for approval_gate steps")
	}
	if step.ProfileID != "" {
		return invalid(kind, prefix+".profile_id", "must be omitted for approval_gate steps")
	}
	if step.HandoffMode != "" {
		return invalid(kind, prefix+".handoff_mode", "must be omitted for approval_gate steps")
	}
	if step.EstimatedUnits != 0 {
		return invalid(kind, prefix+".estimated_units", "must be 0 or omitted for approval_gate steps")
	}
	if step.BudgetID != nil {
		return invalid(kind, prefix+".budget_id", "must be omitted for approval_gate steps")
	}
	if step.ResourcesOverride != nil {
		return invalid(kind, prefix+".resources_override", "must be omitted for approval_gate steps")
	}
	if step.Impact != nil {
		return invalid(kind, prefix+".impact", "must be omitted for approval_gate steps")
	}
	if step.TriggerContextBindings != nil {
		return invalid(kind, prefix+".trigger_context_bindings", "must be omitted for approval_gate steps")
	}
	return nil
}

func validateWorkflowDependencies(kind EntityKind, steps []WorkflowStepTemplate, seenIDs map[string]int) error {
	for i := range steps {
		step := &steps[i]
		prefix := fmt.Sprintf("workflow_template.steps[%d].depends_on", i)
		seenDeps := make(map[string]struct{}, len(step.DependsOn))
		for j, dep := range step.DependsOn {
			if dep.StepID == step.StepID {
				return invalid(kind, fmt.Sprintf("%s[%d].step_id", prefix, j), fmt.Sprintf("step %q cannot depend on itself", step.StepID))
			}
			if _, ok := seenIDs[dep.StepID]; !ok {
				return invalid(kind, fmt.Sprintf("%s[%d].step_id", prefix, j), fmt.Sprintf("unknown upstream step_id %q", dep.StepID))
			}
			if _, dup := seenDeps[dep.StepID]; dup {
				return invalid(kind, fmt.Sprintf("%s[%d].step_id", prefix, j), fmt.Sprintf("duplicate dependency on step_id %q", dep.StepID))
			}
			seenDeps[dep.StepID] = struct{}{}
			if err := validateJobDependencyArtifactInputs(kind, fmt.Sprintf("%s[%d].artifact_inputs", prefix, j), dep.ArtifactInputs); err != nil {
				return err
			}
		}
	}
	return nil
}

// TopologicalOrder returns workflow steps in a deterministic topological order
// (preserving declaration order among ready steps) or an error if a cycle exists.
func (w *WorkflowTemplate) TopologicalOrder() ([]WorkflowStepTemplate, error) {
	if w == nil || len(w.Steps) == 0 {
		return nil, fmt.Errorf("%w: workflow_template has no steps", ErrValidation)
	}
	indexByID := make(map[string]int, len(w.Steps))
	for i, step := range w.Steps {
		indexByID[step.StepID] = i
	}
	inDegree := make([]int, len(w.Steps))
	dependents := make([][]int, len(w.Steps))
	for i, step := range w.Steps {
		for _, dep := range step.DependsOn {
			upIdx, ok := indexByID[dep.StepID]
			if !ok {
				return nil, fmt.Errorf("%w: unknown upstream step_id %q", ErrValidation, dep.StepID)
			}
			inDegree[i]++
			dependents[upIdx] = append(dependents[upIdx], i)
		}
	}
	ready := make([]int, 0, len(w.Steps))
	for i, deg := range inDegree {
		if deg == 0 {
			ready = append(ready, i)
		}
	}
	ordered := make([]WorkflowStepTemplate, 0, len(w.Steps))
	for len(ready) > 0 {
		idx := ready[0]
		ready = ready[1:]
		ordered = append(ordered, w.Steps[idx])
		inserted := false
		for _, next := range dependents[idx] {
			inDegree[next]--
			if inDegree[next] == 0 {
				ready = append(ready, next)
				inserted = true
			}
		}
		if inserted {
			slices.Sort(ready)
		}
	}
	if len(ordered) != len(w.Steps) {
		return nil, fmt.Errorf("%w: workflow_template contains a dependency cycle", ErrValidation)
	}
	return ordered, nil
}

func validWorkflowStepID(id string) bool {
	if len(id) == 0 || len(id) > 64 || strings.TrimSpace(id) != id {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		alphaNum := isASCIIAlphaNum(c)
		if i == 0 && !alphaNum {
			return false
		}
		if !alphaNum && c != '.' && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

func isASCIIAlphaNum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

// CloneJobImpact returns a deep copy of impact so materialized jobs do not
// share mutable slices or nested pointers with a Schedule or EventTrigger.
func CloneJobImpact(in *JobImpact) *JobImpact {
	if in == nil {
		return nil
	}
	cp := *in
	if in.ExecutionTimeoutSec != nil {
		v := *in.ExecutionTimeoutSec
		cp.ExecutionTimeoutSec = &v
	}
	if in.CheckoutFetchDepth != nil {
		v := *in.CheckoutFetchDepth
		cp.CheckoutFetchDepth = &v
	}
	if in.SecondaryCheckouts != nil {
		cp.SecondaryCheckouts = slices.Clone(in.SecondaryCheckouts)
	}
	if in.ToolchainRequirements != nil {
		cp.ToolchainRequirements = make([]ImpactToolchainRequirement, len(in.ToolchainRequirements))
		for i, req := range in.ToolchainRequirements {
			req.Components = slices.Clone(req.Components)
			cp.ToolchainRequirements[i] = req
		}
	}
	if in.DependencyClosure != nil {
		cp.DependencyClosure = slices.Clone(in.DependencyClosure)
	}
	if in.ArtifactPaths != nil {
		cp.ArtifactPaths = slices.Clone(in.ArtifactPaths)
	}
	if in.SourceEvent != nil {
		se := *in.SourceEvent
		se.TriggerEvents = slices.Clone(se.TriggerEvents)
		se.FindingCodes = slices.Clone(se.FindingCodes)
		if se.Selectors != nil {
			se.Selectors = make([]ImpactWorkflowSelector, len(se.Selectors))
			for i, sel := range in.SourceEvent.Selectors {
				if sel.Group != nil {
					g := *sel.Group
					sel.Group = &g
				}
				sel.Labels = slices.Clone(sel.Labels)
				se.Selectors[i] = sel
			}
		}
		if se.Capabilities != nil {
			caps := *se.Capabilities
			caps.WritePermissions = slices.Clone(caps.WritePermissions)
			caps.SecretReferences = slices.Clone(caps.SecretReferences)
			se.Capabilities = &caps
		}
		if se.Concurrency != nil {
			conc := *se.Concurrency
			se.Concurrency = &conc
		}
		cp.SourceEvent = &se
	}
	return &cp
}
