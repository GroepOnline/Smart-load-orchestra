package control

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (s *eventTriggerService) eventTriggerEnabledIndexReady(ctx context.Context) (bool, error) {
	if s.enabledIndexReady.Load() {
		return true, nil
	}
	completed, err := s.svc.deps.Aux.EventTriggerEnabledIndexBackfillCompleted(ctx)
	if err != nil {
		return false, translateError(err)
	}
	if completed {
		s.enabledIndexReady.Store(true)
	}
	return completed, nil
}

// listEnabledEventTriggersForEvent reads candidate enabled EventTrigger records
// for (source, tenantID) from the same-slot secondary index, falling back to
// listAllEventTriggers only while the one-time startup backfill marker is absent.
func (s *eventTriggerService) listEnabledEventTriggersForEvent(
	ctx context.Context,
	source domain.EventTriggerSource,
	tenantID string,
) ([]domain.EventTrigger, error) {
	ready, err := s.eventTriggerEnabledIndexReady(ctx)
	if err != nil {
		return nil, err
	}
	if !ready {
		return s.listAllEventTriggers(ctx)
	}
	var triggers []domain.EventTrigger
	var staleIDs []string
	cursor := ""
	seenCursors := map[string]bool{cursor: true}
	for {
		ids, nextCursor, err := s.svc.deps.Aux.ListEnabledEventTriggerIDs(ctx, source, tenantID, cursor, s.svc.cfg.MaxPageLimit)
		if err != nil {
			return nil, translateError(err)
		}
		if len(ids) > 0 {
			pageTriggers, pageStale, err := s.loadEventTriggerBatchPage(ctx, source, tenantID, ids)
			if err != nil {
				return nil, err
			}
			triggers = append(triggers, pageTriggers...)
			staleIDs = append(staleIDs, pageStale...)
		}
		if nextCursor == "" {
			break
		}
		if seenCursors[nextCursor] {
			return nil, conflict(ErrCodeStateConflict, "event trigger enabled index cursor did not make progress", nil)
		}
		seenCursors[nextCursor] = true
		cursor = nextCursor
	}
	if len(staleIDs) > 0 {
		// Best-effort lazy pruning: stale members are already excluded above.
		_ = s.svc.deps.Aux.PruneEnabledEventTriggerIDs(ctx, source, tenantID, staleIDs...)
	}
	return triggers, nil
}

func (s *eventTriggerService) loadEventTriggerBatchPage(
	ctx context.Context,
	source domain.EventTriggerSource,
	tenantID string,
	ids []string,
) (triggers []domain.EventTrigger, stale []string, err error) {
	loaded, err := s.svc.deps.Aux.LoadEventTriggersBatch(ctx, ids)
	if err != nil {
		return nil, nil, translateError(err)
	}
	if len(loaded) != len(ids) {
		return nil, nil, fmt.Errorf("control: unexpected batch event trigger load count %d for %d ids", len(loaded), len(ids))
	}
	for _, entry := range loaded {
		id := entry.ID
		if !entry.Found {
			stale = append(stale, id)
			continue
		}
		var trg domain.EventTrigger
		if err := json.Unmarshal(entry.Payload, &trg); err != nil {
			return nil, nil, fmt.Errorf("control: decode event trigger %q: %w", id, err)
		}
		if !trg.Enabled || trg.EventSource != source || trg.TenantID != tenantID {
			stale = append(stale, id)
			continue
		}
		triggers = append(triggers, trg)
	}
	return triggers, stale, nil
}

type prefetchedJobBatch struct {
	jobs       map[string]*domain.Job
	decodeErrs map[string]error
}

// prefetchJobsForInternalEvents collects unique valid job IDs referenced by
// triggerable outbox events and loads them in bounded same-slot batches.
// Map entries with a nil *domain.Job represent confirmed ErrNotFound records;
// per-job JSON decode errors are isolated in decodeErrs so valid events in the
// same shard batch still process and advance the cursor.
func (s *eventTriggerService) prefetchJobsForInternalEvents(ctx context.Context, events []domain.Event) (*prefetchedJobBatch, error) {
	seen := make(map[string]struct{}, len(events))
	ids := make([]string, 0, len(events))
	for _, ev := range events {
		if ev.Provenance != domain.EventProvenanceInternal || !isTriggerableInternalEvent(ev.Type) {
			continue
		}
		jobID, _ := ev.Data["job_id"].(string)
		if jobID == "" || domain.ValidateEntityID(domain.KindJob, jobID) != nil {
			continue
		}
		if _, dup := seen[jobID]; dup {
			continue
		}
		seen[jobID] = struct{}{}
		ids = append(ids, jobID)
	}
	if len(ids) == 0 {
		return nil, nil
	}
	return s.loadJobsBatchMap(ctx, ids)
}

func (s *eventTriggerService) loadJobsBatchMap(ctx context.Context, ids []string) (*prefetchedJobBatch, error) {
	loaded, err := s.svc.deps.Aux.LoadJobsBatch(ctx, ids)
	if err != nil {
		return nil, translateError(err)
	}
	if len(loaded) != len(ids) {
		return nil, fmt.Errorf("control: unexpected batch job load count %d for %d ids", len(loaded), len(ids))
	}
	out := make(map[string]*domain.Job, len(ids))
	var decodeErrs map[string]error
	for _, entry := range loaded {
		id := entry.ID
		if !entry.Found {
			out[id] = nil
			continue
		}
		var job domain.Job
		if err := json.Unmarshal(entry.Payload, &job); err != nil {
			if decodeErrs == nil {
				decodeErrs = make(map[string]error)
			}
			decodeErrs[id] = unprocessable(
				ErrCodeUnprocessable,
				fmt.Sprintf("control: decode %s %q: %v", domain.KindJob, id, err),
				err,
			)
			continue
		}
		out[id] = &job
	}
	return &prefetchedJobBatch{jobs: out, decodeErrs: decodeErrs}, nil
}

type triggerHopChain struct {
	rootJobID   string
	current     domain.Job
	depth       int
	visited     map[string]struct{}
	nextEventID string
	nextJobID   string
}

// computeJobTriggerHopDepthsBatch computes trigger hop depths for all non-nil
// jobs in prefetchedJobs using breadth-first batched LoadEventsBatch and
// LoadJobsBatch calls per hop level, preserving MaxEventTriggerDepth bounds
// and cycle detection.
func (s *eventTriggerService) computeJobTriggerHopDepthsBatch(
	ctx context.Context,
	prefetchedJobs map[string]*domain.Job,
) map[string]int {
	if len(prefetchedJobs) == 0 {
		return nil
	}
	depths := make(map[string]int, len(prefetchedJobs))
	jobCache := make(map[string]*domain.Job, len(prefetchedJobs))
	active := make([]*triggerHopChain, 0, len(prefetchedJobs))
	for id, job := range prefetchedJobs {
		jobCache[id] = job
		if job == nil {
			continue
		}
		active = append(active, &triggerHopChain{
			rootJobID: id,
			current:   *job,
			visited:   map[string]struct{}{job.ID: {}},
		})
	}

	for len(active) > 0 {
		active = s.advanceHopChainsEvents(ctx, active, depths)
		if len(active) == 0 {
			break
		}
		active = s.advanceHopChainsJobs(ctx, active, jobCache, depths)
	}
	return depths
}

func collectHopEventRequests(
	active []*triggerHopChain,
	depths map[string]int,
) (waiting []*triggerHopChain, eventIDs []string) {
	seenEvents := make(map[string]struct{}, len(active))
	for _, ch := range active {
		if ch.depth >= domain.MaxEventTriggerDepth+1 {
			depths[ch.rootJobID] = ch.depth
			continue
		}
		eventID, ok := parseTriggerEventIDFromIdempotencyKey(ch.current.IdempotencyKey)
		if !ok {
			depths[ch.rootJobID] = ch.depth
			continue
		}
		ch.depth++
		if domain.ValidateEntityID(domain.KindEvent, eventID) != nil {
			depths[ch.rootJobID] = ch.depth
			continue
		}
		ch.nextEventID = eventID
		waiting = append(waiting, ch)
		if _, dup := seenEvents[eventID]; !dup {
			seenEvents[eventID] = struct{}{}
			eventIDs = append(eventIDs, eventID)
		}
	}
	return waiting, eventIDs
}

func (s *eventTriggerService) advanceHopChainsEvents(
	ctx context.Context,
	active []*triggerHopChain,
	depths map[string]int,
) []*triggerHopChain {
	waiting, eventIDs := collectHopEventRequests(active, depths)
	if len(waiting) == 0 {
		return nil
	}
	loadedEvents, err := s.svc.deps.Aux.LoadEventsBatch(ctx, eventIDs)
	if err != nil || len(loadedEvents) != len(eventIDs) {
		for _, ch := range waiting {
			depths[ch.rootJobID] = ch.depth
		}
		return nil
	}
	evByID := decodeLoadedEventsMap(loadedEvents)
	var nextActive []*triggerHopChain
	for _, ch := range waiting {
		parentEv := evByID[ch.nextEventID]
		if parentEv == nil {
			depths[ch.rootJobID] = ch.depth
			continue
		}
		parentJobID, _ := parentEv.Data["job_id"].(string)
		if parentJobID == "" || domain.ValidateEntityID(domain.KindJob, parentJobID) != nil {
			depths[ch.rootJobID] = ch.depth
			continue
		}
		if _, seen := ch.visited[parentJobID]; seen {
			depths[ch.rootJobID] = domain.MaxEventTriggerDepth + 1
			continue
		}
		ch.visited[parentJobID] = struct{}{}
		ch.nextJobID = parentJobID
		nextActive = append(nextActive, ch)
	}
	return nextActive
}

func decodeLoadedEventsMap(loaded []redisstore.LoadedEntity) map[string]*domain.Event {
	evByID := make(map[string]*domain.Event, len(loaded))
	for _, entry := range loaded {
		if !entry.Found {
			continue
		}
		var ev domain.Event
		if err := json.Unmarshal(entry.Payload, &ev); err != nil {
			continue
		}
		evByID[entry.ID] = &ev
	}
	return evByID
}

func (s *eventTriggerService) advanceHopChainsJobs(
	ctx context.Context,
	active []*triggerHopChain,
	jobCache map[string]*domain.Job,
	depths map[string]int,
) []*triggerHopChain {
	var missingJobIDs []string
	seenMissing := make(map[string]struct{}, len(active))
	for _, ch := range active {
		if _, cached := jobCache[ch.nextJobID]; cached {
			continue
		}
		if _, dup := seenMissing[ch.nextJobID]; !dup {
			seenMissing[ch.nextJobID] = struct{}{}
			missingJobIDs = append(missingJobIDs, ch.nextJobID)
		}
	}
	if len(missingJobIDs) > 0 {
		loadedJobs, err := s.svc.deps.Aux.LoadJobsBatch(ctx, missingJobIDs)
		if err != nil || len(loadedJobs) != len(missingJobIDs) {
			for _, ch := range active {
				if job, ok := jobCache[ch.nextJobID]; !ok || job == nil {
					depths[ch.rootJobID] = ch.depth
				}
			}
			// Continue only for chains whose parent job was already cached.
			var cachedOnly []*triggerHopChain
			for _, ch := range active {
				if job := jobCache[ch.nextJobID]; job != nil {
					ch.current = *job
					cachedOnly = append(cachedOnly, ch)
				}
			}
			return cachedOnly
		}
		decodeLoadedJobsIntoCache(missingJobIDs, loadedJobs, jobCache)
	}
	var nextActive []*triggerHopChain
	for _, ch := range active {
		parentJob := jobCache[ch.nextJobID]
		if parentJob == nil {
			depths[ch.rootJobID] = ch.depth
			continue
		}
		ch.current = *parentJob
		nextActive = append(nextActive, ch)
	}
	return nextActive
}

func decodeLoadedJobsIntoCache(ids []string, loaded []redisstore.LoadedEntity, cache map[string]*domain.Job) {
	for i, entry := range loaded {
		id := ids[i]
		if !entry.Found {
			cache[id] = nil
			continue
		}
		var job domain.Job
		if err := json.Unmarshal(entry.Payload, &job); err != nil {
			cache[id] = nil
			continue
		}
		cache[id] = &job
	}
}

func (s *eventTriggerService) evaluateInternalEventWithPrefetch(
	ctx context.Context,
	ev domain.Event,
	prefetched *prefetchedJobBatch,
	prefetchedHopDepths map[string]int,
) (TriggerEvalResult, error) {
	if ev.ID == "" || ev.Type == "" || ev.Provenance != domain.EventProvenanceInternal || !isTriggerableInternalEvent(ev.Type) {
		return TriggerEvalResult{}, nil
	}
	jobID, _ := ev.Data["job_id"].(string)
	tenantID, tenantValid := extractOptionalEventTenantID(ev.Data)
	if !tenantValid {
		return TriggerEvalResult{}, nil
	}
	hopDepth := 0
	var additionalTypes []string
	if jobID != "" && domain.ValidateEntityID(domain.KindJob, jobID) == nil {
		job, err := s.resolvePrefetchedJob(ctx, jobID, prefetched)
		if err != nil {
			return TriggerEvalResult{}, err
		}
		if job != nil {
			jobTenantID := strings.TrimSpace(job.TenantID)
			if tenantID != "" && tenantID != jobTenantID {
				return TriggerEvalResult{}, nil
			}
			tenantID = jobTenantID
			if prefetchedHopDepths != nil {
				hopDepth = prefetchedHopDepths[job.ID]
			} else {
				hopDepth = s.computeJobTriggerHopDepth(ctx, *job)
			}
			additionalTypes = derivedTerminalJobEventTypes(ev, *job)
		}
	}
	labels := extractStringLabels(ev.Data)
	input := TriggerEventInput{
		EventID:         ev.ID,
		Source:          domain.EventTriggerSourceInternalEvent,
		TenantID:        tenantID,
		EventType:       ev.Type,
		AdditionalTypes: additionalTypes,
		Subject:         jobID,
		Labels:          labels,
		HopDepth:        hopDepth,
	}
	return s.EvaluateEventTriggers(ctx, input)
}

func extractOptionalEventTenantID(data map[string]any) (string, bool) {
	if len(data) == 0 {
		return "", true
	}
	raw, exists := data["tenant_id"]
	if !exists || raw == nil {
		return "", true
	}
	s, ok := raw.(string)
	if !ok {
		return "", false
	}
	return strings.TrimSpace(s), true
}

func (s *eventTriggerService) resolvePrefetchedJob(
	ctx context.Context,
	jobID string,
	prefetched *prefetchedJobBatch,
) (*domain.Job, error) {
	if prefetched != nil {
		if decodeErr, failed := prefetched.decodeErrs[jobID]; failed {
			return nil, decodeErr
		}
		return prefetched.jobs[jobID], nil
	}
	loaded, err := s.loadJobsBatchMap(ctx, []string{jobID})
	if err != nil {
		return nil, err
	}
	if decodeErr, failed := loaded.decodeErrs[jobID]; failed {
		return nil, decodeErr
	}
	return loaded.jobs[jobID], nil
}
