package control

import (
	"context"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const defaultMaxWorkflowSteps = 32

func (s *Service) maxWorkflowSteps() int {
	if s.cfg.MaxWorkflowSteps > 0 {
		return s.cfg.MaxWorkflowSteps
	}
	return defaultMaxWorkflowSteps
}

func stepIdempotencyKey(baseKey, stepID string) string {
	return fmt.Sprintf("%s:step:%s", baseKey, stepID)
}

func scheduleLastRunJobIDs(sched domain.Schedule) []string {
	if len(sched.LastRunJobIDs) > 0 {
		out := make([]string, 0, len(sched.LastRunJobIDs))
		for _, id := range sched.LastRunJobIDs {
			if id != "" {
				out = append(out, id)
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	if sched.LastJobID != nil && *sched.LastJobID != "" {
		return []string{*sched.LastJobID}
	}
	return nil
}

func collectTemplateSourceIDs(jobTpl domain.ScheduleJobTemplate, wf *domain.WorkflowTemplate, dst []string, seen map[string]struct{}) []string {
	add := func(sid string) {
		if sid == "" {
			return
		}
		if _, ok := seen[sid]; ok {
			return
		}
		seen[sid] = struct{}{}
		dst = append(dst, sid)
	}
	if wf != nil {
		for _, step := range wf.Steps {
			add(step.SourceID)
		}
		return dst
	}
	add(jobTpl.SourceID)
	return dst
}

func (s *Service) prefetchScheduleSources(ctx context.Context, sched domain.Schedule) (*scheduleTickPrefetch, error) {
	sourceIDs := collectTemplateSourceIDs(sched.JobTemplate, sched.WorkflowTemplate, nil, make(map[string]struct{}))
	if len(sourceIDs) == 0 {
		return &scheduleTickPrefetch{sources: map[string]prefetchedSource{}}, nil
	}
	if len(sourceIDs) == 1 {
		return s.prefetchSingleScheduleSource(ctx, sourceIDs[0])
	}
	prefetch := &scheduleTickPrefetch{
		sources: make(map[string]prefetchedSource, len(sourceIDs)),
	}
	if err := s.populatePrefetchedSources(ctx, sourceIDs, prefetch.sources); err != nil {
		return nil, translateError(err)
	}
	return prefetch, nil
}

func (s *Service) enforceTemplateConstraintsWithPrefetch(
	ctx context.Context,
	jobTpl domain.ScheduleJobTemplate,
	wf *domain.WorkflowTemplate,
	prefetch *scheduleTickPrefetch,
) error {
	if wf != nil {
		if len(wf.Steps) > s.maxWorkflowSteps() {
			return unprocessable(
				ErrCodeUnprocessable,
				fmt.Sprintf("workflow_template has %d steps, exceeding configured max_workflow_steps %d", len(wf.Steps), s.maxWorkflowSteps()),
				nil,
			)
		}
		for _, step := range wf.Steps {
			if err := s.enforceSourceCronPriorityCapWithPrefetch(ctx, step.SourceID, step.Priority, prefetch); err != nil {
				return err
			}
		}
		return nil
	}
	return s.enforceSourceCronPriorityCapWithPrefetch(ctx, jobTpl.SourceID, jobTpl.Priority, prefetch)
}

func (s *Service) admitWorkflowOrJob(
	ctx context.Context,
	jobTpl domain.ScheduleJobTemplate,
	wf *domain.WorkflowTemplate,
	baseIdemKey string,
	dryRun bool,
) (*string, []string, error) {
	if wf == nil {
		job := buildJobFromTemplate(jobTpl, baseIdemKey, nil)
		created, _, err := s.CreateJob(ctx, MutateOptions{
			IdempotencyKey: baseIdemKey,
			TenantID:       jobTpl.TenantID,
			DryRun:         dryRun,
		}, job)
		if err != nil {
			return nil, nil, err
		}
		id := created.ID
		return &id, []string{id}, nil
	}
	if len(wf.Steps) > s.maxWorkflowSteps() {
		return nil, nil, unprocessable(
			ErrCodeUnprocessable,
			fmt.Sprintf("workflow_template has %d steps, exceeding configured max_workflow_steps %d", len(wf.Steps), s.maxWorkflowSteps()),
			nil,
		)
	}
	ordered, err := wf.TopologicalOrder()
	if err != nil {
		return nil, nil, unprocessable(ErrCodeUnprocessable, err.Error(), err)
	}
	stepJobIDs := make(map[string]string, len(ordered))
	admittedIDs := make([]string, 0, len(ordered))
	for _, step := range ordered {
		deps := make([]domain.JobDependency, 0, len(step.DependsOn))
		for _, dep := range step.DependsOn {
			upstreamID, ok := stepJobIDs[dep.StepID]
			if !ok {
				return nil, nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("unresolved upstream step %q for step %q", dep.StepID, step.StepID), nil)
			}
			deps = append(deps, domain.JobDependency{
				JobID:        upstreamID,
				AllowFailure: dep.AllowFailure,
			})
		}
		stepKey := stepIdempotencyKey(baseIdemKey, step.StepID)
		job := buildJobFromTemplate(step.JobTemplate(), stepKey, deps)
		created, _, err := s.CreateJob(ctx, MutateOptions{
			IdempotencyKey: stepKey,
			TenantID:       step.TenantID,
			DryRun:         dryRun,
		}, job)
		if err != nil {
			if !dryRun && len(admittedIDs) > 0 {
				if rbErr := s.rollbackAdmittedWorkflowJobs(ctx, baseIdemKey, step.TenantID, admittedIDs); rbErr != nil {
					return nil, nil, errors.Join(err, rbErr)
				}
			}
			return nil, nil, err
		}
		stepJobIDs[step.StepID] = created.ID
		admittedIDs = append(admittedIDs, created.ID)
	}
	return nil, admittedIDs, nil
}

func (s *Service) rollbackAdmittedWorkflowJobs(ctx context.Context, baseIdemKey, tenantID string, admittedIDs []string) error {
	rollbackCtx := context.WithoutCancel(ctx)
	var errs []error
	for i := len(admittedIDs) - 1; i >= 0; i-- {
		jobID := admittedIDs[i]
		if _, _, err := s.CancelJob(rollbackCtx, MutateOptions{
			IdempotencyKey: fmt.Sprintf("%s:rollback:%s", baseIdemKey, jobID),
			TenantID:       tenantID,
		}, jobID); err != nil {
			errs = append(errs, fmt.Errorf("rollback cancel job %s: %w", jobID, err))
		}
	}
	return errors.Join(errs...)
}

func buildJobFromTemplate(tpl domain.ScheduleJobTemplate, idemKey string, deps []domain.JobDependency) domain.Job {
	var resOverride *domain.Resources
	if tpl.ResourcesOverride != nil {
		copied := *tpl.ResourcesOverride
		if copied.DiskBytes != nil {
			d := *copied.DiskBytes
			copied.DiskBytes = &d
		}
		resOverride = &copied
	}
	var budgetID *string
	if tpl.BudgetID != nil {
		b := *tpl.BudgetID
		budgetID = &b
	}
	return domain.Job{
		TenantID:          tpl.TenantID,
		PoolID:            tpl.PoolID,
		SourceID:          tpl.SourceID,
		ProfileID:         tpl.ProfileID,
		Priority:          tpl.Priority,
		TrustTier:         tpl.TrustTier,
		HandoffMode:       tpl.HandoffMode,
		EstimatedUnits:    tpl.EstimatedUnits,
		ResourcesOverride: resOverride,
		IdempotencyKey:    idemKey,
		BudgetID:          budgetID,
		State:             domain.JobQueued,
		DependsOn:         deps,
		Impact:            domain.CloneJobImpact(tpl.Impact),
	}
}
