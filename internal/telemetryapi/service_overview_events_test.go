package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type indexedMemEntities struct {
	*memEntities
	failJobScan       bool
	recordScanLimits  bool
	scanCalls         map[domain.EntityKind]int
	scanLimits        map[domain.EntityKind][]int
	cardinalityCalls  int
	cardinalityResult []int64
	cardinalityErr    error
}

func newIndexedMemEntities(base *memEntities) *indexedMemEntities {
	return &indexedMemEntities{
		memEntities: base,
		scanCalls:   map[domain.EntityKind]int{},
		scanLimits:  map[domain.EntityKind][]int{},
	}
}

func (m *indexedMemEntities) Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	m.scanCalls[kind]++
	if m.recordScanLimits {
		m.scanLimits[kind] = append(m.scanLimits[kind], limit)
	}
	if m.failJobScan && kind == domain.KindJob {
		return nil, "", errors.New("unexpected full scan of domain.KindJob when JobFilterIndexCardinalities is available")
	}
	return m.memEntities.Scan(ctx, kind, cursor, limit)
}

func (m *indexedMemEntities) JobFilterIndexCardinalities(_ context.Context, indexes []redisstore.JobFilterIndex) ([]int64, error) {
	m.cardinalityCalls++
	if m.cardinalityErr != nil {
		return nil, m.cardinalityErr
	}
	if m.cardinalityResult != nil {
		return m.cardinalityResult, nil
	}
	counts := make([]int64, len(indexes))
	for i, idx := range indexes {
		if idx.Kind != redisstore.JobFilterState {
			continue
		}
		var n int64
		for _, raw := range m.items[domain.KindJob] {
			var job domain.Job
			if json.Unmarshal(raw, &job) == nil && job.State == idx.State {
				n++
			}
		}
		counts[i] = n
	}
	return counts, nil
}

func newOverviewTestService(tb testing.TB, entities domain.EntityStore, pageLimit int) *Service {
	tb.Helper()
	svc, err := NewService(
		Config{
			PageLimit:                   pageLimit,
			MaxFilteredEventScanBatches: 16,
			TicketTTL:                   time.Minute,
			TicketTenant:                "telemetry",
			StreamPollInterval:          time.Millisecond,
			MutationIdempotencyTTL:      time.Minute,
			MaxBodyBytes:                1 << 20,
		},
		Dependencies{
			Entities:    entities,
			Logs:        memLogs{},
			Ledger:      memLedger{},
			Tickets:     &memTickets{},
			Idempotency: &memIdem{},
			Clock:       fixedClock{},
		},
	)
	if err != nil {
		tb.Fatal(err)
	}
	return svc
}

func assertOverviewExtendedCounts(t *testing.T, got telemetryhttp.Overview) {
	t.Helper()
	if got.RunnerStatusCounts == nil ||
		got.RunnerStatusCounts.Online != 2 ||
		got.RunnerStatusCounts.Draining != 1 ||
		got.RunnerStatusCounts.Paused != 1 ||
		got.RunnerStatusCounts.Offline != 3 ||
		got.RunnerStatusCounts.Degraded != 1 {
		t.Fatalf("RunnerStatusCounts = %+v, want online=2 draining=1 paused=1 offline=3 degraded=1", got.RunnerStatusCounts)
	}
	if got.JobStateCounts == nil ||
		got.JobStateCounts.Queued != 2 ||
		got.JobStateCounts.Running != 1 ||
		got.JobStateCounts.FailedRecent != 1 {
		t.Fatalf("JobStateCounts = %+v, want queued=2 running=1 failed_recent=1", got.JobStateCounts)
	}
	if got.ActiveLeases == nil || *got.ActiveLeases != 1 {
		t.Fatalf("ActiveLeases = %v, want 1", got.ActiveLeases)
	}
	if got.PendingApprovals == nil || *got.PendingApprovals != 1 {
		t.Fatalf("PendingApprovals = %v, want 1", got.PendingApprovals)
	}
}

func TestOverviewQueuedJobsIndexParityAndFallback(t *testing.T) {
	ctx := context.Background()
	fallbackEntities := newMemEntities()
	for i, status := range []domain.SystemStatus{
		domain.SystemOnline,
		domain.SystemPaused,
		domain.SystemOnline,
		domain.SystemDraining,
		domain.SystemUnhealthy,
		domain.SystemPending,
		domain.SystemRejected,
		domain.SystemDecommissioned,
	} {
		fallbackEntities.put(t, domain.KindSystem, domain.System{
			Envelope: envelope("sys_" + strconv.Itoa(i+1)),
			PoolID:   "pool_1",
			Status:   status,
		})
	}
	for i, state := range []domain.JobState{
		domain.JobQueued,
		domain.JobSucceeded,
		domain.JobQueued,
		domain.JobAwaitingApproval,
		domain.JobRunning,
		domain.JobFailed,
	} {
		fallbackEntities.put(t, domain.KindJob, domain.Job{
			Envelope: envelope("job_" + strconv.Itoa(i+1)),
			State:    state,
		})
	}
	now := fixedClock{}.Now()
	fallbackEntities.put(t, domain.KindExclusiveLease, domain.ExclusiveLease{
		Envelope:   envelope("exl_active"),
		Key:        "deploy:prod:api",
		HolderID:   "worker_1",
		FenceToken: 1,
		ExpiresAt:  now.Add(time.Minute),
	})
	fallbackEntities.put(t, domain.KindExclusiveLease, domain.ExclusiveLease{
		Envelope:   envelope("exl_expired"),
		Key:        "deploy:prod:web",
		HolderID:   "worker_2",
		FenceToken: 1,
		ExpiresAt:  now.Add(-time.Minute),
	})
	fallbackEntities.put(t, domain.KindApproval, domain.Approval{
		Envelope:   envelope("apr_pending"),
		Action:     domain.ApprovalDeployProd,
		ResourceID: "job_1",
		Status:     domain.ApprovalPending,
	})
	fallbackEntities.put(t, domain.KindApproval, domain.Approval{
		Envelope:   envelope("apr_approved"),
		Action:     domain.ApprovalDeployProd,
		ResourceID: "job_2",
		Status:     domain.ApprovalApproved,
	})

	indexedEntities := newIndexedMemEntities(fallbackEntities)
	indexedEntities.failJobScan = true
	indexedEntities.recordScanLimits = true

	fallbackSvc := newOverviewTestService(t, fallbackEntities, 20)
	indexedSvc := newOverviewTestService(t, indexedEntities, 20)

	want, err := fallbackSvc.Overview(ctx)
	if err != nil {
		t.Fatalf("fallback Overview: %v", err)
	}
	got, err := indexedSvc.Overview(ctx)
	if err != nil {
		t.Fatalf("indexed Overview: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("indexed Overview = %+v, want parity with fallback %+v", got, want)
	}
	if got.Systems != 2 || got.QueuedJobs != 2 || got.AwaitingApprovalJobs != 1 {
		t.Fatalf("Overview = %+v, want Systems=2 QueuedJobs=2 AwaitingApprovalJobs=1", got)
	}
	assertOverviewExtendedCounts(t, got)
	if indexedEntities.scanCalls[domain.KindJob] != 0 {
		t.Fatalf("indexed Overview scanned KindJob %d times, want 0", indexedEntities.scanCalls[domain.KindJob])
	}
	if indexedEntities.cardinalityCalls != 1 {
		t.Fatalf("cardinalityCalls = %d, want 1", indexedEntities.cardinalityCalls)
	}
	if len(indexedEntities.scanLimits[domain.KindSystem]) != 1 || indexedEntities.scanLimits[domain.KindSystem][0] < 256 {
		t.Fatalf("KindSystem scan limits = %v, want single scan with limit >= 256", indexedEntities.scanLimits[domain.KindSystem])
	}

	errBoom := errors.New("cardinality failed")
	cases := []struct {
		name   string
		result []int64
		err    error
	}{
		{name: "store error", err: errBoom},
		{name: "empty slice", result: []int64{}},
		{name: "too few elements", result: []int64{1, 2, 3}},
		{name: "too many elements", result: []int64{1, 2, 3, 4, 5}},
		{name: "negative queued count", result: []int64{-1, 0, 0, 0}},
		{name: "negative awaiting count", result: []int64{0, -1, 0, 0}},
		{name: "negative running count", result: []int64{0, 0, -1, 0}},
		{name: "negative failed count", result: []int64{0, 0, 0, -1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bad := newIndexedMemEntities(fallbackEntities)
			bad.failJobScan = true
			bad.cardinalityResult = tc.result
			bad.cardinalityErr = tc.err
			svc := newOverviewTestService(t, bad, 20)
			if _, err := svc.Overview(ctx); err == nil {
				t.Fatalf("Overview(%s) succeeded, want error", tc.name)
			} else if tc.err != nil && !errors.Is(err, tc.err) {
				t.Fatalf("Overview(%s) err = %v, want %v", tc.name, err, tc.err)
			}
		})
	}
}

func seedOverviewBenchmarkEntities(tb testing.TB, totalJobs, queuedJobs, onlineSystems int) *memEntities {
	tb.Helper()
	entities := newMemEntities()
	for i := range onlineSystems + 2 {
		status := domain.SystemOnline
		if i >= onlineSystems {
			status = domain.SystemPaused
		}
		raw, err := json.Marshal(domain.System{
			Envelope: envelope("sys_" + strconv.Itoa(1000+i)),
			PoolID:   "pool_1",
			Status:   status,
		})
		if err != nil {
			tb.Fatal(err)
		}
		if err := entities.Create(context.Background(), domain.KindSystem, raw); err != nil {
			tb.Fatal(err)
		}
	}
	for i := range totalJobs {
		state := domain.JobSucceeded
		if i < queuedJobs {
			state = domain.JobQueued
		}
		raw, err := json.Marshal(domain.Job{
			Envelope: envelope("job_" + strconv.Itoa(10000+i)),
			State:    state,
		})
		if err != nil {
			tb.Fatal(err)
		}
		if err := entities.Create(context.Background(), domain.KindJob, raw); err != nil {
			tb.Fatal(err)
		}
	}
	return entities
}

func BenchmarkOverview_1000HistoricalJobs(b *testing.B) {
	const (
		totalJobs     = 1000
		queuedJobs    = 7
		onlineSystems = 10
	)
	ctx := context.Background()
	base := seedOverviewBenchmarkEntities(b, totalJobs, queuedJobs, onlineSystems)

	b.Run("IndexedZCard", func(b *testing.B) {
		indexed := newIndexedMemEntities(base)
		indexed.failJobScan = true
		indexed.cardinalityResult = []int64{queuedJobs, 0, 0, 0}
		svc := newOverviewTestService(b, indexed, 20)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			ov, err := svc.Overview(ctx)
			if err != nil {
				b.Fatal(err)
			}
			if ov.Systems != onlineSystems || ov.QueuedJobs != queuedJobs {
				b.Fatalf("unexpected overview %+v", ov)
			}
		}
		b.ReportMetric(float64(indexed.scanCalls[domain.KindSystem]+indexed.scanCalls[domain.KindJob])/float64(b.N), "scans/op")
		b.ReportMetric(float64(indexed.cardinalityCalls)/float64(b.N), "zcard/op")
	})

	b.Run("FallbackScan", func(b *testing.B) {
		svc := newOverviewTestService(b, base, 20)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			ov, err := svc.Overview(ctx)
			if err != nil {
				b.Fatal(err)
			}
			if ov.Systems != onlineSystems || ov.QueuedJobs != queuedJobs {
				b.Fatalf("unexpected overview %+v", ov)
			}
		}
	})
}

func TestListEventsFilteringPaginationAndValidation(t *testing.T) {
	svc, entities := env(t) // PageLimit = 2
	ctx := context.Background()

	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_01"), Type: "system.heartbeat", Shard: 0, Data: map[string]any{}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_02"), Type: "job.queued", Shard: 1, Data: map[string]any{"job_id": "job_A"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_03"), Type: "attempt.started", Shard: 1, Data: map[string]any{"job_id": "job_A"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_04"), Type: "job.queued", Shard: 2, Data: map[string]any{"job_id": "job_B"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_05"), Type: "job.queued", Shard: 1, Data: map[string]any{"job_id": "job_A"}})
	entities.put(t, domain.KindEvent, domain.Event{Envelope: envelope("evt_06"), Type: "job.queued", Shard: 1, Data: map[string]any{"job_id": "job_A"}})

	// Filter by type only; limit > PageLimit is clamped to PageLimit (2).
	p1, err := svc.ListEvents(ctx, nil, EventFilter{Type: new("job.queued"), Limit: new(10)})
	if err != nil {
		t.Fatalf("filter by type: %v", err)
	}
	if len(p1.Items) != 2 || p1.Items[0].Id != "evt_02" || p1.Items[1].Id != "evt_04" {
		t.Fatalf("p1 items = %+v; want [evt_02, evt_04]", p1.Items)
	}
	if p1.Next == nil || *p1.Next != "evt_04" {
		t.Fatalf("p1.Next = %v; want evt_04", p1.Next)
	}

	// Next page with type filter continues from evt_04.
	p2, err := svc.ListEvents(ctx, p1.Next, EventFilter{Type: new("job.queued")})
	if err != nil {
		t.Fatalf("filter by type page 2: %v", err)
	}
	if len(p2.Items) != 2 || p2.Items[0].Id != "evt_05" || p2.Items[1].Id != "evt_06" || p2.Next != nil {
		t.Fatalf("p2 = %+v; want [evt_05, evt_06] with nil Next", p2)
	}

	// Filter by job_id only with limit=1 (mid-batch cutoff sets Next to evt_02).
	j1, err := svc.ListEvents(ctx, nil, EventFilter{JobID: new("job_A"), Limit: new(1)})
	if err != nil {
		t.Fatalf("filter by job_id: %v", err)
	}
	if len(j1.Items) != 1 || j1.Items[0].Id != "evt_02" || j1.Next == nil || *j1.Next != "evt_02" {
		t.Fatalf("j1 = %+v; want [evt_02] with Next=evt_02", j1)
	}

	// Combined type + job_id filter across non-matching batches.
	c1, err := svc.ListEvents(ctx, nil, EventFilter{Type: new("job.queued"), JobID: new("job_A")})
	if err != nil {
		t.Fatalf("combined filter: %v", err)
	}
	if len(c1.Items) != 2 || c1.Items[0].Id != "evt_02" || c1.Items[1].Id != "evt_05" {
		t.Fatalf("c1 items = %+v; want [evt_02, evt_05]", c1.Items)
	}
	if c1.Next == nil || *c1.Next != "evt_05" {
		t.Fatalf("c1.Next = %v; want evt_05", c1.Next)
	}
	c2, err := svc.ListEvents(ctx, c1.Next, EventFilter{Type: new("job.queued"), JobID: new("job_A")})
	if err != nil {
		t.Fatalf("combined filter page 2: %v", err)
	}
	if len(c2.Items) != 1 || c2.Items[0].Id != "evt_06" || c2.Next != nil {
		t.Fatalf("c2 = %+v; want [evt_06] with nil Next", c2)
	}

	// Unfiltered limit=1 respects limit and sets Next.
	u1, err := svc.ListEvents(ctx, nil, EventFilter{Limit: new(1)})
	if err != nil {
		t.Fatalf("unfiltered limit=1: %v", err)
	}
	if len(u1.Items) != 1 || u1.Items[0].Id != "evt_01" || u1.Next == nil || *u1.Next != "evt_01" {
		t.Fatalf("u1 = %+v; want [evt_01] with Next=evt_01", u1)
	}

	// Invalid filters return ErrBadRequest.
	for _, bad := range []EventFilter{
		{Limit: new(0)},
		{Limit: new(-5)},
		{Type: new("")},
		{JobID: new("")},
	} {
		if _, err := svc.ListEvents(ctx, nil, bad); !errors.Is(err, ErrBadRequest) {
			t.Fatalf("ListEvents(%+v) err = %v; want ErrBadRequest", bad, err)
		}
		if err := svc.ValidateEventFilter(bad); !errors.Is(err, ErrBadRequest) {
			t.Fatalf("ValidateEventFilter(%+v) err = %v; want ErrBadRequest", bad, err)
		}
	}
}

func TestListEventsSparseFilterAdvancesWatermarkAcrossScanBudget(t *testing.T) {
	svc, entities := env(t) // PageLimit = 2, MaxFilteredEventScanBatches = 16 -> 32 events per request
	ctx := context.Background()

	// Seed 40 non-matching events followed by 1 matching event.
	for i := range 40 {
		id := "evt_" + strconv.Itoa(100+i)
		entities.put(t, domain.KindEvent, domain.Event{
			Envelope: envelope(id),
			Type:     "system.heartbeat",
			Shard:    0,
			Data:     map[string]any{"job_id": "job_other"},
		})
	}
	entities.put(t, domain.KindEvent, domain.Event{
		Envelope: envelope("evt_140"),
		Type:     "job.completed",
		Shard:    1,
		Data:     map[string]any{"job_id": "job_target"},
	})

	// First call hits scan batch budget and returns empty items with a non-empty watermark cursor.
	p1, err := svc.ListEvents(ctx, nil, EventFilter{Type: new("job.completed"), JobID: new("job_target")})
	if err != nil {
		t.Fatalf("sparse filter page 1: %v", err)
	}
	if len(p1.Items) != 0 {
		t.Fatalf("p1.Items = %+v; want empty on first bounded scan", p1.Items)
	}
	if p1.Next == nil || *p1.Next != "evt_131" {
		t.Fatalf("p1.Next = %v; want evt_131 watermark", p1.Next)
	}

	// Second call resumes from watermark and finds evt_140.
	p2, err := svc.ListEvents(ctx, p1.Next, EventFilter{Type: new("job.completed"), JobID: new("job_target")})
	if err != nil {
		t.Fatalf("sparse filter page 2: %v", err)
	}
	if len(p2.Items) != 1 || p2.Items[0].Id != "evt_140" || p2.Next != nil {
		t.Fatalf("p2 = %+v; want [evt_140] with nil Next", p2)
	}

	// Custom scan batch budget (3 batches * PageLimit 2 = 6 events) stops at evt_105.
	smallSvc, err := NewService(Config{
		PageLimit:                   2,
		MaxFilteredEventScanBatches: 3,
		TicketTTL:                   time.Minute,
		TicketTenant:                "telemetry",
		StreamPollInterval:          time.Millisecond,
		MutationIdempotencyTTL:      time.Minute,
		MaxBodyBytes:                1 << 20,
	}, Dependencies{
		Entities:    entities,
		Logs:        memLogs{},
		Ledger:      memLedger{},
		Tickets:     &memTickets{},
		Idempotency: &memIdem{},
		Clock:       fixedClock{},
	})
	if err != nil {
		t.Fatal(err)
	}
	smallPage, err := smallSvc.ListEvents(ctx, nil, EventFilter{Type: new("job.completed"), JobID: new("job_target")})
	if err != nil {
		t.Fatalf("small scan budget page 1: %v", err)
	}
	if len(smallPage.Items) != 0 || smallPage.Next == nil || *smallPage.Next != "evt_105" {
		t.Fatalf("smallPage = %+v; want empty items with Next=evt_105", smallPage)
	}
}

type failingLoadEntities struct {
	*memEntities
	failKind domain.EntityKind
	failErr  error
	loads    map[domain.EntityKind]int
}

func (f *failingLoadEntities) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	if f.loads != nil {
		f.loads[kind]++
	}
	if f.failErr != nil && kind == f.failKind {
		return nil, 0, f.failErr
	}
	return f.memEntities.Load(ctx, kind, id)
}

func TestAttemptReadsSurviveSystemPoolReassignmentAndDeletion(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		mutate func(t *testing.T, entities *memEntities)
	}{
		{
			name: "system moved to new pool",
			mutate: func(t *testing.T, entities *memEntities) {
				entities.put(t, domain.KindSystem, domain.System{
					Envelope: envelope("sys_1"),
					PoolID:   "pool_2",
					Status:   domain.SystemOnline,
				})
			},
		},
		{
			name: "system deleted",
			mutate: func(_ *testing.T, entities *memEntities) {
				delete(entities.items[domain.KindSystem], "sys_1")
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entities := newMemEntities()
			seed(t, entities)
			tc.mutate(t, entities)

			logs := memLogs{
				"pool_1/runtime/att_1": runtimeAttemptFields(),
				"pool_1/att_1":         {"0": "line-0", "1": "line-1"},
			}
			svc, err := NewService(Config{
				PageLimit:                   10,
				MaxFilteredEventScanBatches: 16,
				TicketTTL:                   time.Minute,
				TicketTenant:                "telemetry",
				StreamPollInterval:          time.Millisecond,
				MutationIdempotencyTTL:      time.Minute,
				MaxBodyBytes:                1 << 20,
			}, Dependencies{
				Entities:    entities,
				Logs:        logs,
				Ledger:      memLedger{},
				Tickets:     &memTickets{},
				Idempotency: &memIdem{},
				Clock:       fixedClock{},
			})
			if err != nil {
				t.Fatal(err)
			}

			att, err := svc.GetAttempt(ctx, "att_1")
			if err != nil {
				t.Fatalf("GetAttempt err=%v", err)
			}
			if att.Id != "att_1" || att.JobId != "job_1" || att.SystemId != "sys_1" || att.State != "succeeded" {
				t.Fatalf("unexpected attempt=%+v", att)
			}

			logPage, err := svc.GetAttemptLogs(ctx, "att_1", nil)
			if err != nil {
				t.Fatalf("GetAttemptLogs err=%v", err)
			}
			if len(logPage.Items) != 2 || logPage.Items[0].Message != "line-0" || logPage.Items[1].Message != "line-1" {
				t.Fatalf("unexpected logs=%+v", logPage.Items)
			}
		})
	}
}

func TestAttemptReadsClassifyValkeyLoadErrorsAndRejectEmptyJobPool(t *testing.T) {
	connErr := errors.New("dial tcp 127.0.0.1:6379: connection refused")
	cases := []struct {
		name       string
		kind       domain.EntityKind
		err        error
		wantStatus int
		wantCode   string
	}{
		{"attempt not found", domain.KindAttempt, redisstore.ErrNotFound, http.StatusNotFound, "ERR_NOT_FOUND"},
		{"job not found", domain.KindJob, redisstore.ErrNotFound, http.StatusNotFound, "ERR_NOT_FOUND"},
		{"attempt bad input", domain.KindAttempt, redisstore.ErrBadInput, http.StatusBadRequest, "ERR_BAD_REQUEST"},
		{"job bad key", domain.KindJob, redisstore.ErrKey, http.StatusBadRequest, "ERR_BAD_REQUEST"},
		{"attempt timeout", domain.KindAttempt, context.DeadlineExceeded, http.StatusInternalServerError, "ERR_INTERNAL"},
		{"job timeout", domain.KindJob, context.DeadlineExceeded, http.StatusInternalServerError, "ERR_INTERNAL"},
		{"attempt conn error", domain.KindAttempt, connErr, http.StatusInternalServerError, "ERR_INTERNAL"},
		{"job conn error", domain.KindJob, connErr, http.StatusInternalServerError, "ERR_INTERNAL"},
		{"attempt canceled", domain.KindAttempt, context.Canceled, http.StatusInternalServerError, "ERR_INTERNAL"},
		{"job canceled", domain.KindJob, context.Canceled, http.StatusInternalServerError, "ERR_INTERNAL"},
	}

	paths := []string{
		"/v1/telemetry/attempts/att_1",
		"/v1/telemetry/attempts/att_1/logs",
	}

	for _, tc := range cases {
		for _, path := range paths {
			t.Run(tc.name+" "+path, func(t *testing.T) {
				base := newMemEntities()
				seed(t, base)
				entities := &failingLoadEntities{
					memEntities: base,
					failKind:    tc.kind,
					failErr:     tc.err,
				}
				logs := memLogs{
					"pool_1/runtime/att_1": runtimeAttemptFields(),
					"pool_1/att_1":         {"0": "line-0"},
				}
				svc, err := NewService(Config{
					PageLimit:                   10,
					MaxFilteredEventScanBatches: 16,
					TicketTTL:                   time.Minute,
					TicketTenant:                "telemetry",
					StreamPollInterval:          time.Millisecond,
					MutationIdempotencyTTL:      time.Minute,
					MaxBodyBytes:                1 << 20,
				}, Dependencies{
					Entities:    entities,
					Logs:        logs,
					Ledger:      memLedger{},
					Tickets:     &memTickets{},
					Idempotency: &memIdem{},
					Clock:       fixedClock{},
				})
				if err != nil {
					t.Fatal(err)
				}
				h := authedHandler(t, svc)
				rec := get(t, h, path)
				if rec.Code != tc.wantStatus || !strings.Contains(rec.Body.String(), tc.wantCode) {
					t.Fatalf("GET %s status=%d body=%s, want %d %s", path, rec.Code, rec.Body.String(), tc.wantStatus, tc.wantCode)
				}
				if tc.wantStatus == http.StatusInternalServerError && strings.Contains(rec.Body.String(), "connection refused") {
					t.Fatalf("internal error detail leaked: %s", rec.Body.String())
				}
			})
		}
	}

	t.Run("empty job pool rejected without querying Valkey", func(t *testing.T) {
		entities := newMemEntities()
		seed(t, entities)
		entities.put(t, domain.KindJob, domain.Job{
			Envelope: envelope("job_1"),
			PoolID:   "",
			State:    domain.JobRunning,
		})
		counts := &fakeRedisCounts{}
		logs, ledger, err := NewRedisReadModel(fakeSlots{counts: counts})
		if err != nil {
			t.Fatal(err)
		}
		svc, err := NewService(Config{
			PageLimit:                   10,
			MaxFilteredEventScanBatches: 16,
			TicketTTL:                   time.Minute,
			TicketTenant:                "telemetry",
			StreamPollInterval:          time.Millisecond,
			MutationIdempotencyTTL:      time.Minute,
			MaxBodyBytes:                1 << 20,
		}, Dependencies{
			Entities:    entities,
			Logs:        logs,
			Ledger:      ledger,
			Tickets:     &memTickets{},
			Idempotency: &memIdem{},
			Clock:       fixedClock{},
		})
		if err != nil {
			t.Fatal(err)
		}
		h := authedHandler(t, svc)
		for _, path := range paths {
			rec := get(t, h, path)
			if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "ERR_INTERNAL") {
				t.Fatalf("GET %s status=%d body=%s, want 500 ERR_INTERNAL", path, rec.Code, rec.Body.String())
			}
		}
		if counts.total() != 0 {
			t.Fatalf("expected zero Valkey queries when job.PoolID is empty, got %+v", counts)
		}
	})
}
