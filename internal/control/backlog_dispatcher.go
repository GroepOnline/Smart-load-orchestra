package control

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

const (
	defaultBacklogAgeStep        = 30 * time.Second
	defaultBacklogMaxAgeBoost    = int64(100)
	defaultBacklogPerTenantLimit = 16
	defaultBacklogBatchLimit     = 64
	defaultBacklogPoolSweepLimit = 64
)

// BacklogDrainReport summarizes one DrainBacklog or DrainPoolBacklog pass.
type BacklogDrainReport struct {
	PoolsScanned         int
	Dispatched           int
	PreemptionsRequested int
	Pruned               int
	SkippedQuota         int
	Deferred             int
}

func dispatchTraceIDForGeneration(jobID string, generation int64) string {
	if generation <= 0 {
		return dispatchTraceID(jobID)
	}
	return deterministicEntityID(domain.KindDecisionTrace, "dispatch", "trace", jobID, "gen", strconv.FormatInt(generation, 10))
}

func dispatchAttemptIDForGeneration(jobID string, generation int64) (string, error) {
	baseID := dispatchAttemptID(jobID)
	if generation <= 0 {
		return baseID, nil
	}
	return domain.DeterministicGenerationEntityID(domain.KindAttempt, baseID, generation, "dispatch", "attempt", jobID)
}

func isTransientCapacitySaturation(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, redisstore.ErrSystemAtCapacity) {
		return true
	}
	if ds, ok := errors.AsType[*ilb.DeadSelectorError](err); ok && ds.TransientSaturation {
		return true
	}
	return false
}

// BacklogWakeChan returns the in-process wake channel signaled whenever local
// capacity opens or a system transitions online.
func (s *backlogService) BacklogWakeChan() <-chan struct{} {
	return s.wakeCh
}

// NotifyPoolBacklogWake persists a durable capacity-wake signal for poolID and
// performs a non-blocking wake on the local backlog dispatcher channel.
func (s *backlogService) NotifyPoolBacklogWake(ctx context.Context, poolID string) {
	if poolID != "" {
		if err := s.svc.deps.Aux.SignalPoolCapacityWake(ctx, poolID); err != nil {
			slog.WarnContext(ctx, "control: signal pool capacity wake failed", "pool_id", poolID, "error", err)
		}
	}
	select {
	case s.wakeCh <- struct{}{}:
	default:
	}
}

func (s *backlogService) backlogOrderConfig() ilb.BacklogOrderConfig {
	step := s.svc.cfg.BacklogAgeStep
	if step <= 0 {
		step = defaultBacklogAgeStep
	}
	maxBoost := s.svc.cfg.BacklogMaxAgeBoost
	if maxBoost <= 0 {
		maxBoost = defaultBacklogMaxAgeBoost
	}
	return ilb.BacklogOrderConfig{
		AgeStepMs:   step.Milliseconds(),
		MaxAgeBoost: maxBoost,
	}
}

func (s *backlogService) backlogLimits() (perTenant, total int) {
	perTenant = s.svc.cfg.BacklogPerTenantLimit
	if perTenant <= 0 {
		perTenant = defaultBacklogPerTenantLimit
	}
	total = s.svc.cfg.BacklogBatchLimit
	if total <= 0 {
		total = defaultBacklogBatchLimit
	}
	return perTenant, total
}

func (s *backlogService) handleSaturatedAdmission(ctx context.Context, job domain.Job, policy domain.PlatformPolicy, cause error) error {
	st, err := s.svc.deps.Aux.LoadJobBacklogState(ctx, job.PoolID, job.ID)
	if err != nil {
		return translateError(err)
	}
	if _, err := s.svc.deps.Aux.EnqueuePoolBacklog(ctx, job.PoolID, job.ID, job.TenantID, job.Priority, st.FrontOfTier); err != nil {
		return translateError(err)
	}
	reason := "capacity_saturated"
	if errors.Is(cause, redisstore.ErrSystemAtCapacity) {
		reason = "system_at_capacity"
	} else if ds, ok := errors.AsType[*ilb.DeadSelectorError](cause); ok && ds.TransientSaturation {
		reason = "ilb_transient_saturation"
	}
	if err := s.svc.emitEventWithID(
		ctx,
		deterministicEventID("control-job-backlog-enqueued-v1", job.ID, strconv.FormatInt(st.AttemptGeneration, 10)),
		"job.backlog.enqueued",
		job.ID,
		nil,
		nil,
		map[string]any{
			"job_id":             job.ID,
			"pool_id":            job.PoolID,
			"tenant_id":          job.TenantID,
			"priority":           job.Priority,
			"reason":             reason,
			"attempt_generation": st.AttemptGeneration,
		},
	); err != nil {
		return err
	}
	if _, preemptErr := s.svc.tryPreemptForJob(ctx, job, policy); preemptErr != nil {
		slog.WarnContext(ctx, "control: preemption attempt failed after backlog enqueue",
			"pool_id", job.PoolID, "job_id", job.ID, "error", preemptErr)
	}
	return nil
}

// DrainBacklog drains woken pools first, then performs a bounded sweep of all
// active backlog pools.
func (s *backlogService) DrainBacklog(ctx context.Context) (BacklogDrainReport, error) {
	var total BacklogDrainReport
	woken, err := s.svc.deps.Aux.PopPoolCapacityWakes(ctx, defaultBacklogPoolSweepLimit)
	if err != nil {
		return total, translateError(err)
	}
	active, err := s.svc.deps.Aux.ListActiveBacklogPools(ctx, defaultBacklogPoolSweepLimit)
	if err != nil {
		return total, translateError(err)
	}
	seen := make(map[string]struct{}, len(woken)+len(active))
	ordered := make([]string, 0, len(woken)+len(active))
	for _, pid := range woken {
		if _, ok := seen[pid]; !ok {
			seen[pid] = struct{}{}
			ordered = append(ordered, pid)
		}
	}
	for _, pid := range active {
		if _, ok := seen[pid]; !ok {
			seen[pid] = struct{}{}
			ordered = append(ordered, pid)
		}
	}
	for _, pid := range ordered {
		rep, drainErr := s.svc.DrainPoolBacklog(ctx, pid)
		total.PoolsScanned += rep.PoolsScanned
		total.Dispatched += rep.Dispatched
		total.PreemptionsRequested += rep.PreemptionsRequested
		total.Pruned += rep.Pruned
		total.SkippedQuota += rep.SkippedQuota
		total.Deferred += rep.Deferred
		if drainErr != nil {
			return total, drainErr
		}
	}
	return total, nil
}

// DrainPoolBacklog ranks queued jobs in poolID using fair-share + aging and
// dispatches as many as fit current pool capacity and tenant concurrency quotas.
func (s *backlogService) DrainPoolBacklog(ctx context.Context, poolID string) (BacklogDrainReport, error) {
	report := BacklogDrainReport{PoolsScanned: 1}
	perTenant, batchLimit := s.backlogLimits()
	entries, err := s.svc.deps.Aux.ListPoolBacklogCandidates(ctx, poolID, perTenant, batchLimit)
	if err != nil {
		return report, translateError(err)
	}
	if len(entries) == 0 {
		_ = s.svc.deps.Aux.ClearActiveBacklogPoolIfEmpty(ctx, poolID)
		return report, nil
	}
	policy, err := s.svc.admissionPolicy(ctx)
	if err != nil {
		return report, err
	}
	jobsByID, entryByID, candidates, pruned, err := s.loadAndPruneBacklogCandidates(ctx, poolID, entries)
	if err != nil {
		return report, err
	}
	report.Pruned += pruned
	if len(candidates) == 0 {
		_ = s.svc.deps.Aux.ClearActiveBacklogPoolIfEmpty(ctx, poolID)
		return report, nil
	}
	activeAttempts, inFlightByTenant, err := s.loadPoolActiveAttemptsWithJobs(ctx, poolID)
	if err != nil {
		return report, err
	}
	for i := range candidates {
		candidates[i].TenantInFlight = inFlightByTenant[candidates[i].TenantID]
	}
	nowMs := s.svc.nowUTC().UnixMilli()
	ranked := ilb.OrderBacklogCandidates(candidates, s.backlogOrderConfig(), nowMs)
	if err := s.dispatchRankedBacklog(ctx, poolID, policy, ranked, jobsByID, entryByID, activeAttempts, inFlightByTenant, &report); err != nil {
		return report, err
	}
	_ = s.svc.deps.Aux.ClearActiveBacklogPoolIfEmpty(ctx, poolID)
	return report, nil
}

func (s *backlogService) loadAndPruneBacklogCandidates(
	ctx context.Context,
	poolID string,
	entries []redisstore.PoolBacklogEntry,
) (map[string]domain.Job, map[string]redisstore.PoolBacklogEntry, []ilb.BacklogCandidate, int, error) {
	ids := make([]string, len(entries))
	for i, e := range entries {
		ids[i] = e.JobID
	}
	loaded, err := s.svc.deps.Aux.LoadJobsBatch(ctx, ids)
	if err != nil {
		return nil, nil, nil, 0, translateError(err)
	}
	jobsByID := make(map[string]domain.Job, len(entries))
	entryByID := make(map[string]redisstore.PoolBacklogEntry, len(entries))
	candidates := make([]ilb.BacklogCandidate, 0, len(entries))
	pruned := 0
	for i, e := range entries {
		if i >= len(loaded) || !loaded[i].Found {
			_, _ = s.svc.deps.Aux.RemovePoolBacklog(ctx, poolID, e.JobID, e.TenantID)
			pruned++
			continue
		}
		var job domain.Job
		if err := json.Unmarshal(loaded[i].Payload, &job); err != nil || job.State != domain.JobQueued || job.PoolID != poolID {
			_, _ = s.svc.deps.Aux.RemovePoolBacklog(ctx, poolID, e.JobID, e.TenantID)
			pruned++
			continue
		}
		jobsByID[job.ID] = job
		entryByID[job.ID] = e
		candidates = append(candidates, ilb.BacklogCandidate{
			JobID:        job.ID,
			TenantID:     job.TenantID,
			Priority:     job.Priority,
			EnqueuedAtMs: e.EnqueuedAtMs,
			FrontOfTier:  e.FrontOfTier,
		})
	}
	return jobsByID, entryByID, candidates, pruned, nil
}

func (s *backlogService) dispatchRankedBacklog(
	ctx context.Context,
	poolID string,
	policy domain.PlatformPolicy,
	ranked []ilb.RankedBacklogCandidate,
	jobsByID map[string]domain.Job,
	entryByID map[string]redisstore.PoolBacklogEntry,
	activeAttempts []activeAttemptWithJob,
	inFlightByTenant map[string]int64,
	report *BacklogDrainReport,
) error {
	quotaCache := make(map[string]int64)
	preemptSnap := newPoolPreemptionSnapshot(poolID, activeAttempts)
	for _, item := range ranked {
		job := jobsByID[item.JobID]
		entry := entryByID[item.JobID]
		maxActive, err := s.cachedTenantMaxActive(ctx, job.TenantID, quotaCache)
		if err != nil {
			return err
		}
		if maxActive > 0 && inFlightByTenant[job.TenantID] >= maxActive {
			report.SkippedQuota++
			continue
		}
		schedMeta := &domain.TraceScheduling{
			BacklogEnqueued:   true,
			WaitMs:            item.WaitMs,
			EffectivePriority: item.EffectivePriority,
			TenantInFlight:    inFlightByTenant[job.TenantID],
			FairShareRank:     item.Rank,
			VictimRequeued:    entry.PreemptionCount > 0,
			AttemptGeneration: entry.AttemptGeneration,
			Reason:            "backlog_fair_share",
		}
		_, err = s.svc.dispatchAcceptedJobForGeneration(ctx, job, policy, nil, entry.AttemptGeneration, schedMeta)
		if err == nil {
			if _, rmErr := s.svc.deps.Aux.RemovePoolBacklog(ctx, poolID, job.ID, job.TenantID); rmErr != nil {
				return translateError(rmErr)
			}
			inFlightByTenant[job.TenantID]++
			report.Dispatched++
			_ = s.svc.emitEventWithID(
				ctx,
				deterministicEventID("control-job-backlog-dispatched-v1", job.ID, strconv.FormatInt(entry.AttemptGeneration, 10)),
				"job.backlog.dispatched",
				job.ID,
				nil,
				nil,
				map[string]any{
					"job_id":             job.ID,
					"pool_id":            poolID,
					"tenant_id":          job.TenantID,
					"base_priority":      item.Priority,
					"effective_priority": item.EffectivePriority,
					"wait_ms":            item.WaitMs,
					"fair_share_rank":    item.Rank,
					"attempt_generation": entry.AttemptGeneration,
				},
			)
			continue
		}
		if isTransientCapacitySaturation(err) {
			report.Deferred++
			if preempted, preemptErr := s.tryPreemptWithSnapshot(ctx, job, &preemptSnap); preemptErr == nil && preempted {
				report.PreemptionsRequested++
			}
			continue
		}
		slog.WarnContext(ctx, "control: backlog dispatch skipped job with non-capacity error",
			"pool_id", poolID, "job_id", job.ID, "error", err)
	}
	return nil
}

func (s *backlogService) cachedTenantMaxActive(ctx context.Context, tenantID string, cache map[string]int64) (int64, error) {
	if v, ok := cache[tenantID]; ok {
		return v, nil
	}
	quota, found, err := s.svc.findTenantQuota(ctx, tenantID)
	if err != nil {
		return 0, err
	}
	if !found {
		cache[tenantID] = 0
		return 0, nil
	}
	cache[tenantID] = quota.MaxConcurrentJobs
	return quota.MaxConcurrentJobs, nil
}
