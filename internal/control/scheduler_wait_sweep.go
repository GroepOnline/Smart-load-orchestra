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
	s.bufferedWaitSweepMu.Lock()
	s.bufferedWaitSweepCursor = nextCursor
	s.bufferedWaitSweepMu.Unlock()
	if len(ids) == 0 {
		return 0, nil
	}

	loaded, err := s.deps.Aux.LoadSchedulesBatch(ctx, ids)
	if err != nil {
		return 0, translateError(err)
	}
	waiting, jobIDs := s.collectWaitingBufferedSchedules(ctx, ids, loaded)
	if len(waiting) == 0 {
		return 0, nil
	}

	jobs := make(map[string]prefetchedJob, len(jobIDs))
	if err := s.populatePrefetchedJobs(ctx, jobIDs, jobs); err != nil {
		return 0, translateError(err)
	}
	return s.wakeTerminalWaitingSchedules(ctx, waiting, jobs)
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
			_ = s.deps.Aux.ClearScheduleBufferedWait(ctx, schedID)
			if !sched.Paused && sched.DueAt() != nil {
				_ = s.deps.Aux.SyncScheduleDueIndex(ctx, sched.ID, sched.DueAt(), false)
			}
			continue
		}
		waiting = append(waiting, sched)
		jid := *sched.LastJobID
		if _, seen := seenJobs[jid]; !seen {
			seenJobs[jid] = struct{}{}
			jobIDs = append(jobIDs, jid)
		}
	}
	return waiting, jobIDs
}

func (s *Service) wakeTerminalWaitingSchedules(ctx context.Context, waiting []domain.Schedule, jobs map[string]prefetchedJob) (int, error) {
	woken := 0
	for _, sched := range waiting {
		pj := jobs[*sched.LastJobID]
		if pj.found && jobCancellableActive(pj.job.State) {
			continue
		}
		if err := s.deps.Aux.ClearScheduleBufferedWait(ctx, sched.ID); err != nil {
			return woken, translateError(err)
		}
		if dueAt := sched.DueAt(); dueAt != nil {
			if err := s.deps.Aux.SyncScheduleDueIndex(ctx, sched.ID, dueAt, false); err != nil {
				return woken, translateError(err)
			}
			woken++
		}
	}
	return woken, nil
}
