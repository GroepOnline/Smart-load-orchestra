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

type activeAttemptWithJob struct {
	attempt domain.Attempt
	job     domain.Job
}

type poolPreemptionSnapshot struct {
	poolID         string
	active         []activeAttemptWithJob
	initialized    bool
	disabled       bool
	ruleInput      ilb.RuleInput
	systems        []ilb.SystemInput
	profilesByID   map[string]domain.ExecutionProfile
	candidates     []ilb.ActiveAttemptCandidate
	genByJob       map[string]int64
	candIdxByAttID map[string]int
	remaining      int
}

func newPoolPreemptionSnapshot(poolID string, active []activeAttemptWithJob) poolPreemptionSnapshot {
	return poolPreemptionSnapshot{
		poolID: poolID,
		active: active,
	}
}

func (s *backlogService) loadPoolActiveAttemptsWithJobs(ctx context.Context, poolID string) ([]activeAttemptWithJob, map[string]int64, error) {
	counts := make(map[string]int64)
	attempts, err := s.collectPoolActiveAttempts(ctx, poolID)
	if err != nil || len(attempts) == 0 {
		return nil, counts, err
	}
	jobIDs := make([]string, len(attempts))
	for i, att := range attempts {
		jobIDs[i] = att.JobID
	}
	loaded, err := s.svc.deps.Aux.LoadJobsBatch(ctx, jobIDs)
	if err != nil {
		return nil, nil, translateError(err)
	}
	active := make([]activeAttemptWithJob, 0, len(attempts))
	for i, att := range attempts {
		if i >= len(loaded) || !loaded[i].Found {
			continue
		}
		var job domain.Job
		if json.Unmarshal(loaded[i].Payload, &job) != nil {
			continue
		}
		if job.TenantID != "" {
			counts[job.TenantID]++
		}
		active = append(active, activeAttemptWithJob{attempt: att, job: job})
	}
	return active, counts, nil
}

func (s *backlogService) buildPreemptionCandidates(
	ctx context.Context,
	poolID string,
	active []activeAttemptWithJob,
) ([]ilb.ActiveAttemptCandidate, map[string]int64, error) {
	if len(active) == 0 {
		return nil, nil, nil
	}
	jobIDs := make([]string, len(active))
	attIDs := make([]string, len(active))
	for i, item := range active {
		jobIDs[i] = item.job.ID
		attIDs[i] = item.attempt.ID
	}
	stateBatch, err := s.svc.deps.Aux.LoadPreemptionStateBatch(ctx, poolID, jobIDs, attIDs)
	if err != nil {
		return nil, nil, translateError(err)
	}
	candidates := make([]ilb.ActiveAttemptCandidate, 0, len(active))
	genByJob := make(map[string]int64, len(active))
	for _, item := range active {
		st := stateBatch.JobStates[item.job.ID]
		_, alreadyPreempting := stateBatch.AttemptPreemptions[item.attempt.ID]
		genByJob[item.job.ID] = st.AttemptGeneration
		candidates = append(candidates, ilb.ActiveAttemptCandidate{
			AttemptID:         item.attempt.ID,
			JobID:             item.job.ID,
			SystemID:          item.attempt.SystemID,
			TenantID:          item.job.TenantID,
			Priority:          item.job.Priority,
			HandoffMode:       string(item.job.HandoffMode),
			StartedAtMs:       item.attempt.CreatedAt.UnixMilli(),
			PreemptionCount:   st.PreemptionCount,
			AlreadyCancelling: alreadyPreempting,
		})
	}
	return candidates, genByJob, nil
}

func countPreemptibleCandidates(candidates []ilb.ActiveAttemptCandidate, maxPerJob int64) (map[string]int, int) {
	idxByAtt := make(map[string]int, len(candidates))
	remaining := 0
	for i, cand := range candidates {
		idxByAtt[cand.AttemptID] = i
		if cand.AttemptID == "" || cand.JobID == "" || cand.AlreadyCancelling || cand.HandoffMode == ilb.HandoffCD {
			continue
		}
		if maxPerJob > 0 && cand.PreemptionCount >= maxPerJob {
			continue
		}
		remaining++
	}
	return idxByAtt, remaining
}

func (s *backlogService) initPreemptionSnapshot(ctx context.Context, snap *poolPreemptionSnapshot) error {
	snap.initialized = true
	ruleInput, err := s.svc.matchRuleForPoolWithPrune(ctx, snap.poolID, false)
	if err != nil {
		snap.disabled = true
		return err
	}
	if !ruleInput.Preemption || len(snap.active) == 0 {
		snap.disabled = true
		return nil
	}
	systems, err := s.svc.collectPoolSystemsWithPrune(ctx, snap.poolID, false)
	if err != nil {
		snap.disabled = true
		return err
	}
	if len(systems) == 0 {
		snap.disabled = true
		return nil
	}
	candidates, genByJob, err := s.buildPreemptionCandidates(ctx, snap.poolID, snap.active)
	if err != nil {
		snap.disabled = true
		return err
	}
	_, maxPerJob := s.preemptionLimits()
	idxByAtt, remaining := countPreemptibleCandidates(candidates, maxPerJob)
	snap.ruleInput = ruleInput
	snap.systems = systems
	snap.profilesByID = make(map[string]domain.ExecutionProfile)
	snap.candidates = candidates
	snap.genByJob = genByJob
	snap.candIdxByAttID = idxByAtt
	snap.remaining = remaining
	if remaining == 0 {
		snap.disabled = true
	}
	return nil
}

func (snap *poolPreemptionSnapshot) markCandidateCancelling(attemptID string) {
	idx, ok := snap.candIdxByAttID[attemptID]
	if !ok || idx < 0 || idx >= len(snap.candidates) {
		return
	}
	if !snap.candidates[idx].AlreadyCancelling {
		snap.candidates[idx].AlreadyCancelling = true
		if snap.remaining > 0 {
			snap.remaining--
		}
		if snap.remaining == 0 {
			snap.disabled = true
		}
	}
}

func (s *backlogService) tryPreemptWithSnapshot(ctx context.Context, incoming domain.Job, snap *poolPreemptionSnapshot) (bool, error) {
	if s.svc.deps.Attempts == nil || snap.disabled {
		return false, nil
	}
	if !snap.initialized {
		if err := s.initPreemptionSnapshot(ctx, snap); err != nil {
			return false, err
		}
		if snap.disabled {
			return false, nil
		}
	}
	profile, ok := snap.profilesByID[incoming.ProfileID]
	if !ok {
		var err error
		profile, _, err = getEntity[domain.ExecutionProfile](ctx, s.svc, domain.KindExecutionProfile, incoming.ProfileID)
		if err != nil {
			return false, err
		}
		snap.profilesByID[incoming.ProfileID] = profile
	}
	incomingJob := toILBJob(incoming, profile)
	eligibleSystemIDs := ilb.EligiblePreemptionSystemIDs(incomingJob, snap.systems)
	if len(eligibleSystemIDs) == 0 {
		return false, nil
	}
	nowMs := s.svc.nowUTC().UnixMilli()
	minGraceMs, maxPerJob := s.preemptionLimits()
	victim, found := ilb.SelectPreemptionVictim(ilb.PreemptionInput{
		Incoming:             incomingJob,
		Rule:                 snap.ruleInput,
		ActiveAttempts:       snap.candidates,
		EligibleSystemIDs:    eligibleSystemIDs,
		MaxPreemptionsPerJob: maxPerJob,
		MinRuntimeGraceMs:    minGraceMs,
		NowMs:                nowMs,
	})
	if !found {
		return false, nil
	}
	activated, markCancelling, err := s.activatePreemptionVictimWithState(ctx, incoming, victim, snap.genByJob[victim.JobID]+1, nowMs)
	if markCancelling {
		snap.markCandidateCancelling(victim.AttemptID)
	}
	return activated, err
}

func (s *backlogService) activatePreemptionVictim(
	ctx context.Context,
	incoming domain.Job,
	victim ilb.PreemptionVictim,
	nextGen, nowMs int64,
) (bool, error) {
	activated, _, err := s.activatePreemptionVictimWithState(ctx, incoming, victim, nextGen, nowMs)
	return activated, err
}

func (s *backlogService) activatePreemptionVictimWithState(
	ctx context.Context,
	incoming domain.Job,
	victim ilb.PreemptionVictim,
	nextGen, nowMs int64,
) (bool, bool, error) {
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
		return false, false, translateError(err)
	}
	if !created {
		return false, true, nil
	}
	if _, err := s.svc.deps.Attempts.ActivateAttemptCancellation(ctx, incoming.PoolID, victim.AttemptID, victim.JobID, s.svc.deps.AttemptPin); err != nil {
		_ = s.svc.deps.Aux.ClearAttemptPreemption(ctx, incoming.PoolID, victim.AttemptID)
		return false, false, translateError(err)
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
		return false, true, err
	}
	return true, true, nil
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
	active, _, err := s.loadPoolActiveAttemptsWithJobs(ctx, incoming.PoolID)
	if err != nil || len(active) == 0 {
		return false, err
	}
	candidates, genByJob, err := s.buildPreemptionCandidates(ctx, incoming.PoolID, active)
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
