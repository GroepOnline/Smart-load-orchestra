package control

import (
	"context"
	"encoding/json"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (s *Service) shouldRunBufferedWaitSweep(now time.Time) bool {
	interval := s.scheduleBufferedWaitSweepInterval()
	s.bufferedWaitSweepMu.Lock()
	defer s.bufferedWaitSweepMu.Unlock()
	if s.bufferedWaitLastSweep.IsZero() {
		s.bufferedWaitLastSweep = now
		return false
	}
	if now.Sub(s.bufferedWaitLastSweep) < interval {
		return false
	}
	s.bufferedWaitLastSweep = now
	return true
}

func (s *Service) maybeSweepBufferedSchedules(ctx context.Context, now time.Time, limit int) {
	if !s.shouldRunBufferedWaitSweep(now) {
		return
	}
	_, _ = s.ReconcileBufferedSchedules(ctx, limit)
}

// ReconcileBufferedSchedules performs one bounded cursor-paginated recovery
// sweep over parked BUFFER_ONE schedules using LoadJobsBatch, re-enqueuing any
// schedule whose active LastJobID became terminal or disappeared out-of-band.
func (s *Service) ReconcileBufferedSchedules(ctx context.Context, limit int) (int, error) {
	if limit < 1 {
		limit = s.cfg.DefaultPageLimit
	}
	s.bufferedWaitSweepMu.Lock()
	cursor := s.bufferedWaitSweepCursor
	s.bufferedWaitSweepMu.Unlock()

	ids, nextCursor, err := s.deps.Aux.ScanBufferedWaitScheduleIDs(ctx, cursor, limit)
	if err != nil {
		return 0, translateError(err)
	}
	if len(ids) == 0 {
		s.saveBufferedWaitSweepCursor(nextCursor)
		return 0, nil
	}

	loaded, err := s.deps.Aux.LoadSchedulesBatch(ctx, ids)
	if err != nil {
		return 0, translateError(err)
	}
	waiting, jobIDs := s.collectWaitingBufferedSchedules(ctx, ids, loaded)
	if len(waiting) == 0 {
		s.saveBufferedWaitSweepCursor(nextCursor)
		return 0, nil
	}

	jobs := make(map[string]prefetchedJob, len(jobIDs))
	if err := s.populatePrefetchedJobs(ctx, jobIDs, jobs); err != nil {
		return 0, translateError(err)
	}
	woken, err := s.wakeTerminalWaitingSchedules(ctx, waiting, jobs)
	if err != nil {
		return woken, err
	}
	s.saveBufferedWaitSweepCursor(nextCursor)
	return woken, nil
}

func (s *Service) saveBufferedWaitSweepCursor(nextCursor string) {
	s.bufferedWaitSweepMu.Lock()
	s.bufferedWaitSweepCursor = nextCursor
	s.bufferedWaitSweepMu.Unlock()
}

func (s *Service) collectWaitingBufferedSchedules(ctx context.Context, ids []string, loaded []redisstore.LoadedEntity) ([]domain.Schedule, []string) {
	waiting := make([]domain.Schedule, 0, len(loaded))
	jobIDs := make([]string, 0, len(loaded))
	seenJobs := make(map[string]struct{}, len(loaded))
	for i, item := range loaded {
		schedID := ids[i]
		if !item.Found {
			_ = s.deps.Aux.ClearScheduleBufferedWait(ctx, schedID)
			continue
		}
		var sched domain.Schedule
		if err := json.Unmarshal(item.Payload, &sched); err != nil {
			_ = s.deps.Aux.ClearScheduleBufferedWait(ctx, schedID)
			continue
		}
		if !scheduleHasBufferedWaitTarget(sched) {
			if !sched.Paused && sched.DueAt() != nil {
				if err := s.deps.Aux.SyncScheduleDueIndex(ctx, sched.ID, sched.DueAt(), false); err != nil {
					continue
				}
			}
			_ = s.deps.Aux.ClearScheduleBufferedWait(ctx, schedID)
			continue
		}
		waiting = append(waiting, sched)
		for _, jid := range scheduleLastRunJobIDs(sched) {
			if _, seen := seenJobs[jid]; !seen {
				seenJobs[jid] = struct{}{}
				jobIDs = append(jobIDs, jid)
			}
		}
	}
	return waiting, jobIDs
}

func (s *Service) wakeTerminalWaitingSchedules(ctx context.Context, waiting []domain.Schedule, jobs map[string]prefetchedJob) (int, error) {
	woken := 0
	for _, sched := range waiting {
		stillActive := false
		for _, jid := range scheduleLastRunJobIDs(sched) {
			pj := jobs[jid]
			if pj.found && jobCancellableActive(pj.job.State) {
				stillActive = true
				break
			}
		}
		if stillActive {
			continue
		}
		dueAt := sched.DueAt()
		if dueAt != nil {
			if err := s.deps.Aux.SyncScheduleDueIndex(ctx, sched.ID, dueAt, false); err != nil {
				return woken, translateError(err)
			}
		}
		if err := s.deps.Aux.ClearScheduleBufferedWait(ctx, sched.ID); err != nil {
			return woken, translateError(err)
		}
		if dueAt != nil {
			woken++
		}
	}
	return woken, nil
}
