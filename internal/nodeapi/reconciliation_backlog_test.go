package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type preemptionTestEntityStore struct {
	domain.EntityStore
	preempts   map[string]redisstore.PreemptionRecord
	completed  map[string]redisstore.JobBacklogState
	enqueued   []string
	frontFlags map[string]bool
	wakes      []string
	enqueueErr error
}

func (p *preemptionTestEntityStore) SaveJobAdmission(ctx context.Context, payload json.RawMessage, ifMatch int64, _, _, _ string) (int64, error) {
	return p.Save(ctx, domain.KindJob, payload, ifMatch)
}

func (p *preemptionTestEntityStore) LoadAttemptPreemption(_ context.Context, poolID, attemptID string) (redisstore.PreemptionRecord, bool, error) {
	rec, ok := p.preempts[poolID+":"+attemptID]
	return rec, ok, nil
}

func (p *preemptionTestEntityStore) CompleteAttemptPreemption(_ context.Context, poolID, attemptID, jobID string, nextGen, preemptCount int64) error {
	delete(p.preempts, poolID+":"+attemptID)
	p.completed[poolID+":"+jobID] = redisstore.JobBacklogState{
		AttemptGeneration: nextGen,
		PreemptionCount:   preemptCount,
		FrontOfTier:       true,
	}
	return nil
}

func (p *preemptionTestEntityStore) EnqueuePoolBacklog(_ context.Context, _ string, jobID, _ string, _ int64, frontOfTier bool) (bool, error) {
	if p.enqueueErr != nil {
		return false, p.enqueueErr
	}
	p.enqueued = append(p.enqueued, jobID)
	p.frontFlags[jobID] = frontOfTier
	return true, nil
}

func (p *preemptionTestEntityStore) SignalPoolCapacityWake(_ context.Context, poolID string) error {
	p.wakes = append(p.wakes, poolID)
	return nil
}

type noopOutbox struct {
	domain.EventOutbox
	events []domain.Event
}

func (n *noopOutbox) Append(_ context.Context, ev domain.Event) error {
	n.events = append(n.events, ev)
	return nil
}

type fixedNodeClock struct{ now time.Time }

func (c fixedNodeClock) Now() time.Time { return c.now }

type mapEntityStore struct {
	domain.EntityStore
	items map[string]struct {
		raw json.RawMessage
		rev int64
	}
}

func (m *mapEntityStore) Create(_ context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	var env struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(payload, &env)
	k := string(kind) + ":" + env.ID
	if _, ok := m.items[k]; ok {
		return redisstore.ErrAlreadyExists
	}
	m.items[k] = struct {
		raw json.RawMessage
		rev int64
	}{raw: append(json.RawMessage(nil), payload...), rev: 1}
	return nil
}

func (m *mapEntityStore) Load(_ context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	v, ok := m.items[string(kind)+":"+id]
	if !ok {
		return nil, 0, redisstore.ErrNotFound
	}
	return append(json.RawMessage(nil), v.raw...), v.rev, nil
}

func (m *mapEntityStore) Save(_ context.Context, kind domain.EntityKind, payload json.RawMessage, ifMatch int64) (int64, error) {
	var env struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(payload, &env)
	k := string(kind) + ":" + env.ID
	v, ok := m.items[k]
	if !ok {
		return 0, redisstore.ErrNotFound
	}
	if v.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	v.raw = append(json.RawMessage(nil), payload...)
	v.rev++
	m.items[k] = v
	return v.rev, nil
}

func (m *mapEntityStore) Remove(_ context.Context, _ domain.EntityKind, _ string, _ int64) error {
	return nil
}

func (m *mapEntityStore) Scan(_ context.Context, _ domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
	return nil, "", nil
}

func (m *mapEntityStore) LoadLifecycle(_ context.Context, _ domain.EntityKind, _ string) (string, error) {
	return "", redisstore.ErrNotFound
}

func TestReconcilePreemptedVictimRequeuesJobAtFrontOfTierAndWakesPool(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()
	base := &mapEntityStore{items: map[string]struct {
		raw json.RawMessage
		rev int64
	}{}}
	store := &preemptionTestEntityStore{
		EntityStore: base,
		preempts:    map[string]redisstore.PreemptionRecord{},
		completed:   map[string]redisstore.JobBacklogState{},
		frontFlags:  map[string]bool{},
	}
	outbox := &noopOutbox{}
	var wokenPools []string

	svc := &Service{
		cfg: Config{EventShardCount: 4},
		deps: Dependencies{
			Entities: store,
			Outbox:   outbox,
			Clock:    fixedNodeClock{now: now},
			OnPoolCapacityWake: func(_ context.Context, poolID string) {
				wokenPools = append(wokenPools, poolID)
			},
		},
	}
	svc.reconciliationService = reconciliationService{svc: svc}

	jobID := domain.DeterministicEntityID(domain.KindJob, "test-victim-job")
	attID := domain.DeterministicEntityID(domain.KindAttempt, "test-victim-att")
	poolID := domain.DeterministicEntityID(domain.KindPool, "test-pool")
	sysID := domain.DeterministicEntityID(domain.KindSystem, "test-sys")
	srcID := domain.DeterministicEntityID(domain.KindSource, "test-src")
	prfID := domain.DeterministicEntityID(domain.KindExecutionProfile, "test-prf")

	job := domain.Job{
		ID:             jobID,
		SchemaVersion:  domain.SchemaV1,
		Revision:       1,
		CreatedAt:      now,
		UpdatedAt:      now,
		TenantID:       "tenant-low",
		PoolID:         poolID,
		SourceID:       srcID,
		ProfileID:      prfID,
		Priority:       10,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "victim-idem",
		State:          domain.JobRunning,
	}
	jobRaw, _ := json.Marshal(job)
	if err := base.Create(ctx, domain.KindJob, jobRaw); err != nil {
		t.Fatalf("create job: %v", err)
	}

	preemptorID := domain.DeterministicEntityID(domain.KindJob, "test-high-job")
	store.preempts[poolID+":"+attID] = redisstore.PreemptionRecord{
		AttemptID:      attID,
		JobID:          jobID,
		PreemptorJobID: preemptorID,
		NextGeneration: 1,
		PreemptCount:   1,
		RequestedAtMs:  now.UnixMilli(),
	}

	outcome := domain.OutcomeClassCancelled
	measured := int64(0)
	att := Attempt{
		ID:            attID,
		PoolID:        poolID,
		JobID:         jobID,
		SystemID:      sysID,
		State:         domain.AttemptCancelled,
		OutcomeClass:  &outcome,
		MeasuredUsage: &measured,
	}

	if err := svc.reconcileTerminalAttempt(ctx, att); err != nil {
		t.Fatalf("reconcileTerminalAttempt: %v", err)
	}

	rawAfter, _, err := base.Load(ctx, domain.KindJob, jobID)
	if err != nil {
		t.Fatalf("load job after reconcile: %v", err)
	}
	var after domain.Job
	if err := json.Unmarshal(rawAfter, &after); err != nil {
		t.Fatalf("decode job after reconcile: %v", err)
	}
	if after.State != domain.JobQueued {
		t.Fatalf("victim job state after preemption reconcile = %q, want queued", after.State)
	}
	if len(store.enqueued) != 1 || store.enqueued[0] != jobID || !store.frontFlags[jobID] {
		t.Fatalf("victim not re-enqueued at front of tier: enqueued=%v front=%v", store.enqueued, store.frontFlags)
	}
	st := store.completed[poolID+":"+jobID]
	if st.AttemptGeneration != 1 || st.PreemptionCount != 1 {
		t.Fatalf("completed preemption state = %+v, want gen=1 count=1", st)
	}
	if len(wokenPools) != 1 || wokenPools[0] != poolID {
		t.Fatalf("OnPoolCapacityWake = %v, want [%s]", wokenPools, poolID)
	}
	foundRequeuedEvent := false
	for _, ev := range outbox.events {
		if ev.Type == "job.preemption.requeued" {
			foundRequeuedEvent = true
		}
	}
	if !foundRequeuedEvent {
		t.Fatalf("expected job.preemption.requeued event in outbox, got %+v", outbox.events)
	}
}

func TestReconcilePreemptedVictimFailedRequeuePreservesPreemptionForRetry(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1_700_000_000, 0).UTC()
	base := &mapEntityStore{items: map[string]struct {
		raw json.RawMessage
		rev int64
	}{}}
	store := &preemptionTestEntityStore{
		EntityStore: base,
		preempts:    map[string]redisstore.PreemptionRecord{},
		completed:   map[string]redisstore.JobBacklogState{},
		frontFlags:  map[string]bool{},
		enqueueErr:  errors.New("valkey backlog write failed"),
	}
	outbox := &noopOutbox{}
	svc := &Service{
		cfg: Config{EventShardCount: 4},
		deps: Dependencies{
			Entities: store,
			Outbox:   outbox,
			Clock:    fixedNodeClock{now: now},
		},
	}
	svc.reconciliationService = reconciliationService{svc: svc}

	jobID := domain.DeterministicEntityID(domain.KindJob, "test-victim-retry-job")
	attID := domain.DeterministicEntityID(domain.KindAttempt, "test-victim-retry-att")
	poolID := domain.DeterministicEntityID(domain.KindPool, "test-pool")
	sysID := domain.DeterministicEntityID(domain.KindSystem, "test-sys")
	srcID := domain.DeterministicEntityID(domain.KindSource, "test-src")
	prfID := domain.DeterministicEntityID(domain.KindExecutionProfile, "test-prf")

	job := domain.Job{
		ID:             jobID,
		SchemaVersion:  domain.SchemaV1,
		Revision:       1,
		CreatedAt:      now,
		UpdatedAt:      now,
		TenantID:       "tenant-low",
		PoolID:         poolID,
		SourceID:       srcID,
		ProfileID:      prfID,
		Priority:       10,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "victim-retry-idem",
		State:          domain.JobRunning,
	}
	jobRaw, _ := json.Marshal(job)
	if err := base.Create(ctx, domain.KindJob, jobRaw); err != nil {
		t.Fatalf("create job: %v", err)
	}
	store.preempts[poolID+":"+attID] = redisstore.PreemptionRecord{
		AttemptID:      attID,
		JobID:          jobID,
		PreemptorJobID: domain.DeterministicEntityID(domain.KindJob, "test-high-retry-job"),
		NextGeneration: 1,
		PreemptCount:   1,
		RequestedAtMs:  now.UnixMilli(),
	}

	outcome := domain.OutcomeClassCancelled
	measured := int64(0)
	att := Attempt{
		ID:            attID,
		PoolID:        poolID,
		JobID:         jobID,
		SystemID:      sysID,
		State:         domain.AttemptCancelled,
		OutcomeClass:  &outcome,
		MeasuredUsage: &measured,
	}

	// First reconciliation fails on EnqueuePoolBacklog -> preemption marker must remain intact.
	if err := svc.reconcileTerminalAttempt(ctx, att); err == nil {
		t.Fatal("expected reconcileTerminalAttempt error when EnqueuePoolBacklog fails")
	}
	if _, ok := store.preempts[poolID+":"+attID]; !ok {
		t.Fatal("preemption record was cleared before EnqueuePoolBacklog succeeded")
	}

	// Storage recovers -> retry re-enqueues victim and completes preemption without cancelling job.
	store.enqueueErr = nil
	if err := svc.reconcileTerminalAttempt(ctx, att); err != nil {
		t.Fatalf("retry reconcileTerminalAttempt: %v", err)
	}
	if _, ok := store.preempts[poolID+":"+attID]; ok {
		t.Fatal("preemption record should be cleared after successful retry")
	}
	if len(store.enqueued) != 1 || store.enqueued[0] != jobID {
		t.Fatalf("enqueued = %v, want [%s]", store.enqueued, jobID)
	}
	rawAfter, _, _ := base.Load(ctx, domain.KindJob, jobID)
	var after domain.Job
	_ = json.Unmarshal(rawAfter, &after)
	if after.State != domain.JobQueued {
		t.Fatalf("job state after retry = %q, want queued", after.State)
	}
}
