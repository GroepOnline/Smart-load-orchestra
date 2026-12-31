package control

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

const (
	defaultPreemptionMinRuntimeGrace = 15 * time.Second
	defaultPreemptionMaxPerJob       = int64(3)
	maxActiveAttemptsPreemptionScan  = 500
	activeAttemptScanPageSize        = 100
)

func (s *backlogService) preemptionLimits() (minGraceMs, maxPerJob int64) {
	grace := s.svc.cfg.PreemptionMinRuntimeGrace
	if grace <= 0 {
		grace = defaultPreemptionMinRuntimeGrace
	}
	maxCount := s.svc.cfg.PreemptionMaxPerJob
	if maxCount <= 0 {
		maxCount = defaultPreemptionMaxPerJob
	}
	return grace.Milliseconds(), maxCount
}

func (s *backlogService) collectPoolActiveAttempts(ctx context.Context, poolID string) ([]domain.Attempt, error) {
	poolSysIDs, err := s.listPoolSystemIDSet(ctx, poolID)
	if err != nil || len(poolSysIDs) == 0 {
		return nil, err
	}
	var out []domain.Attempt
	cursor := ""
	scanned := 0
	for scanned < maxActiveAttemptsPreemptionScan {
		raws, next, err := s.svc.deps.Aux.ListActiveAttempts(ctx, cursor, activeAttemptScanPageSize)
		if err != nil {
			return nil, translateError(err)
		}
		for _, raw := range raws {
			var att domain.Attempt
			if json.Unmarshal(raw, &att) != nil {
				continue
			}
			if !poolSysIDs[att.SystemID] {
				continue
			}
			if att.State == domain.AttemptOffered || att.State == domain.AttemptClaimed || att.State == domain.AttemptRunning {
				out = append(out, att)
			}
		}
		scanned += len(raws)
		if next == "" || len(raws) == 0 {
			break
		}
		cursor = next
	}
	return out, nil
}

func (s *backlogService) listPoolSystemIDSet(ctx context.Context, poolID string) (map[string]bool, error) {
	set := make(map[string]bool)
	cursor := ""
	for {
		ids, next, err := s.svc.deps.Aux.ListSystemPoolIDs(ctx, poolID, cursor, 100)
		if err != nil {
			return nil, translateError(err)
		}
		for _, id := range ids {
			set[id] = true
		}
		if next == "" || len(ids) == 0 {
			break
		}
		cursor = next
	}
	return set, nil
}

func (s *backlogService) countPoolActiveTenantJobs(ctx context.Context, poolID string) (map[string]int64, error) {
	counts := make(map[string]int64)
	attempts, err := s.collectPoolActiveAttempts(ctx, poolID)
	if err != nil || len(attempts) == 0 {
		return counts, err
	}
	jobIDs := make([]string, len(attempts))
	for i, att := range attempts {
		jobIDs[i] = att.JobID
	}
	loaded, err := s.svc.deps.Aux.LoadJobsBatch(ctx, jobIDs)
	if err != nil {
		return nil, translateError(err)
	}
	for _, ent := range loaded {
		if !ent.Found {
			continue
		}
		var job domain.Job
		if json.Unmarshal(ent.Payload, &job) == nil && job.TenantID != "" {
			counts[job.TenantID]++
		}
	}
	return counts, nil
}

func (s *backlogService) buildPreemptionCandidates(
	ctx context.Context,
	poolID string,
	attempts []domain.Attempt,
) ([]ilb.ActiveAttemptCandidate, map[string]int64, error) {
	jobIDs := make([]string, len(attempts))
	for i, att := range attempts {
		jobIDs[i] = att.JobID
	}
	loaded, err := s.svc.deps.Aux.LoadJobsBatch(ctx, jobIDs)
	if err != nil {
		return nil, nil, translateError(err)
	}
	candidates := make([]ilb.ActiveAttemptCandidate, 0, len(attempts))
	genByJob := make(map[string]int64, len(attempts))
	for i, att := range attempts {
		if i >= len(loaded) || !loaded[i].Found {
			continue
		}
		var job domain.Job
		if json.Unmarshal(loaded[i].Payload, &job) != nil {
			continue
		}
		st, err := s.svc.deps.Aux.LoadJobBacklogState(ctx, poolID, job.ID)
		if err != nil {
			return nil, nil, translateError(err)
		}
		_, alreadyPreempting, err := s.svc.deps.Aux.LoadAttemptPreemption(ctx, poolID, att.ID)
		if err != nil {
			return nil, nil, translateError(err)
		}
		genByJob[job.ID] = st.AttemptGeneration
		candidates = append(candidates, ilb.ActiveAttemptCandidate{
			AttemptID:         att.ID,
			JobID:             job.ID,
			SystemID:          att.SystemID,
			TenantID:          job.TenantID,
			Priority:          job.Priority,
			HandoffMode:       string(job.HandoffMode),
			StartedAtMs:       att.CreatedAt.UnixMilli(),
			PreemptionCount:   st.PreemptionCount,
			AlreadyCancelling: alreadyPreempting,
		})
	}
	return candidates, genByJob, nil
}

func (s *backlogService) activatePreemptionVictim(
	ctx context.Context,
	incoming domain.Job,
	victim ilb.PreemptionVictim,
	nextGen, nowMs int64,
) (bool, error) {
	rec := redisstore.PreemptionRecord{
		AttemptID:      victim.AttemptID,
		JobID:          victim.JobID,
		PreemptorJobID: incoming.ID,
		NextGeneration: nextGen,
		PreemptCount:   victim.PreemptionCount + 1,
		RequestedAtMs:  nowMs,
	}
	created, err := s.svc.deps.Aux.RecordAttemptPreemption(ctx, incoming.PoolID, victim.AttemptID, rec)
	if err != nil {
		return false, translateError(err)
	}
	if !created {
		return false, nil
	}
	if _, err := s.svc.deps.Attempts.ActivateAttemptCancellation(ctx, incoming.PoolID, victim.AttemptID, victim.JobID, s.svc.deps.AttemptPin); err != nil {
		_ = s.svc.deps.Aux.ClearAttemptPreemption(ctx, incoming.PoolID, victim.AttemptID)
		return false, translateError(err)
	}
	if err := s.svc.emitEventWithID(
		ctx,
		deterministicEventID("control-job-preemption-requested-v1", incoming.ID, victim.AttemptID, strconv.FormatInt(rec.NextGeneration, 10)),
		"job.preemption.requested",
		victim.JobID,
		&victim.SystemID,
		nil,
		map[string]any{
			"pool_id":           incoming.PoolID,
			"preemptor_job_id":  incoming.ID,
			"incoming_priority": incoming.Priority,
			"victim_job_id":     victim.JobID,
			"victim_attempt_id": victim.AttemptID,
			"victim_priority":   victim.Priority,
			"next_generation":   rec.NextGeneration,
			"preempt_count":     rec.PreemptCount,
		},
	); err != nil {
		return false, err
	}
	return true, nil
}

func (s *backlogService) tryPreemptForJob(ctx context.Context, incoming domain.Job, _ domain.PlatformPolicy) (bool, error) {
	if s.svc.deps.Attempts == nil {
		return false, nil
	}
	ruleInput, err := s.svc.matchRuleForPoolWithPrune(ctx, incoming.PoolID, false)
	if err != nil || !ruleInput.Preemption {
		return false, err
	}
	profile, _, err := getEntity[domain.ExecutionProfile](ctx, s.svc, domain.KindExecutionProfile, incoming.ProfileID)
	if err != nil {
		return false, err
	}
	systems, err := s.svc.collectPoolSystemsWithPrune(ctx, incoming.PoolID, false)
	if err != nil || len(systems) == 0 {
		return false, err
	}
	incomingJob := toILBJob(incoming, profile)
	eligibleSystemIDs := ilb.EligiblePreemptionSystemIDs(incomingJob, systems)
	if len(eligibleSystemIDs) == 0 {
		return false, nil
	}
	attempts, err := s.collectPoolActiveAttempts(ctx, incoming.PoolID)
	if err != nil || len(attempts) == 0 {
		return false, err
	}
	candidates, genByJob, err := s.buildPreemptionCandidates(ctx, incoming.PoolID, attempts)
	if err != nil {
		return false, err
	}
	nowMs := s.svc.nowUTC().UnixMilli()
	minGraceMs, maxPerJob := s.preemptionLimits()
	victim, found := ilb.SelectPreemptionVictim(ilb.PreemptionInput{
		Incoming:             incomingJob,
		Rule:                 ruleInput,
		ActiveAttempts:       candidates,
		EligibleSystemIDs:    eligibleSystemIDs,
		MaxPreemptionsPerJob: maxPerJob,
		MinRuntimeGraceMs:    minGraceMs,
		NowMs:                nowMs,
	})
	if !found {
		return false, nil
	}
	return s.activatePreemptionVictim(ctx, incoming, victim, genByJob[victim.JobID]+1, nowMs)
}
