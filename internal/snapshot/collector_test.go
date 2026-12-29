package snapshot_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/snapshot"
)

type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time { return c.now }

type scanPage struct {
	raws []json.RawMessage
	next string
}

type fakeEntityReader struct {
	pages          map[domain.EntityKind]map[string]scanPage
	scanErr        map[domain.EntityKind]error
	maxLimit       int
	activePages    map[string]scanPage
	activeErr      error
	queuedCount    *int64
	cardinalityErr error
}

func (f *fakeEntityReader) Scan(_ context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	if f.maxLimit > 0 && (limit < 1 || limit > f.maxLimit) {
		return nil, "", fmt.Errorf("limit %d exceeds max %d", limit, f.maxLimit)
	}
	if err := f.scanErr[kind]; err != nil {
		return nil, "", err
	}
	p := f.pages[kind][cursor]
	return p.raws, p.next, nil
}

type fakeIndexedEntityReader struct {
	*fakeEntityReader
}

func (f *fakeIndexedEntityReader) ListActiveAttempts(_ context.Context, cursor string, limit int) ([]json.RawMessage, string, error) {
	if f.maxLimit > 0 && (limit < 1 || limit > f.maxLimit) {
		return nil, "", fmt.Errorf("limit %d exceeds max %d", limit, f.maxLimit)
	}
	if f.activeErr != nil {
		return nil, "", f.activeErr
	}
	p := f.activePages[cursor]
	return p.raws, p.next, nil
}

func (f *fakeIndexedEntityReader) JobFilterIndexCardinalities(_ context.Context, indexes []redisstore.JobFilterIndex) ([]int64, error) {
	if f.cardinalityErr != nil {
		return nil, f.cardinalityErr
	}
	if f.queuedCount == nil {
		return nil, nil
	}
	out := make([]int64, len(indexes))
	for i := range indexes {
		out[i] = *f.queuedCount
	}
	return out, nil
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return b
}

func TestCollectorPayloadShapePaginationAndTruncation(t *testing.T) {
	now := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
	queued := int64(3)
	reader := &fakeIndexedEntityReader{
		fakeEntityReader: &fakeEntityReader{
			maxLimit: 10,
			pages: map[domain.EntityKind]map[string]scanPage{
				domain.KindSystem: {
					"": {
						raws: []json.RawMessage{
							mustJSON(t, domain.System{ID: "sys_01", Status: domain.SystemOnline}),
						},
						next: "sys_01",
					},
					"sys_01": {
						raws: []json.RawMessage{
							mustJSON(t, domain.System{ID: "sys_02", Status: domain.SystemOnline}),
							mustJSON(t, domain.System{ID: "sys_03", Status: domain.SystemUnhealthy}),
						},
					},
				},
				domain.KindPool: {
					"": {raws: []json.RawMessage{mustJSON(t, domain.Pool{ID: "pool_01"})}},
				},
				domain.KindJob: {
					"": {raws: []json.RawMessage{mustJSON(t, domain.Job{ID: "job_01", State: domain.JobQueued})}},
				},
				domain.KindDecisionTrace: {
					"": {
						raws: []json.RawMessage{mustJSON(t, telemetryhttp.DecisionTrace{Id: "trc_01", CreatedAt: now})},
						next: "trc_01",
					},
					"trc_01": {
						raws: []json.RawMessage{mustJSON(t, telemetryhttp.DecisionTrace{Id: "trc_02", CreatedAt: now.Add(time.Minute)})},
					},
				},
			},
			activePages: map[string]scanPage{
				"": {
					raws: []json.RawMessage{
						mustJSON(t, domain.Attempt{ID: "att_01", JobID: "job_01", SystemID: "sys_01", State: domain.AttemptRunning}),
						mustJSON(t, domain.Attempt{ID: "att_02", JobID: "job_02", SystemID: "sys_01", State: domain.AttemptSucceeded}),
					},
				},
			},
			queuedCount: &queued,
		},
	}

	collector := snapshot.NewCollector(snapshot.CollectorConfig{
		Entities:  reader,
		Clock:     fixedClock{now: now},
		MaxItems:  10,
		PageLimit: 10,
	})
	got, err := collector.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() = %v; want nil", err)
	}
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	overview, ok := decoded["overview"].(map[string]any)
	if !ok {
		t.Fatalf("overview missing or wrong type: %T", decoded["overview"])
	}
	if overview["systems"] != float64(2) || overview["queued_jobs"] != float64(3) || overview["snapshot_cursor"] == "" {
		t.Fatalf("unexpected overview: %+v", overview)
	}
	snap := got.(snapshot.FleetSnapshot)
	if len(snap.Systems) != 3 || len(snap.Pools) != 1 || len(snap.Jobs) != 1 || len(snap.Insights) != 2 || len(snap.Attempts) != 1 {
		t.Fatalf("unexpected counts: systems=%d pools=%d jobs=%d insights=%d attempts=%d",
			len(snap.Systems), len(snap.Pools), len(snap.Jobs), len(snap.Insights), len(snap.Attempts))
	}
	if snap.Truncated || snap.Total != 8 {
		t.Fatalf("unexpected total=%d truncated=%v", snap.Total, snap.Truncated)
	}

	// Verify maxItems bounding marks snapshot as truncated while still counting all online systems.
	reader.maxLimit = 0
	bounded := snapshot.NewCollector(snapshot.CollectorConfig{
		Entities:  reader,
		Clock:     fixedClock{now: now},
		MaxItems:  1,
		PageLimit: 10,
	})
	gotBounded, err := bounded.Collect(context.Background())
	if err != nil {
		t.Fatalf("bounded Collect() = %v", err)
	}
	snapBounded := gotBounded.(snapshot.FleetSnapshot)
	if !snapBounded.Truncated || len(snapBounded.Systems) != 1 || len(snapBounded.Insights) != 1 {
		t.Fatalf("expected truncated snapshot with cap=1, got %+v", snapBounded)
	}
	if snapBounded.Overview.Systems != 2 {
		t.Fatalf("expected full online system count=2 even when truncated, got %d", snapBounded.Overview.Systems)
	}
}

func TestCollectorFallbackWithoutIndexReaders(t *testing.T) {
	now := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
	reader := &fakeEntityReader{
		pages: map[domain.EntityKind]map[string]scanPage{
			domain.KindSystem: {
				"": {raws: []json.RawMessage{mustJSON(t, domain.System{ID: "sys_01", Status: domain.SystemOnline})}},
			},
			domain.KindJob: {
				"": {
					raws: []json.RawMessage{
						mustJSON(t, domain.Job{ID: "job_01", State: domain.JobQueued}),
						mustJSON(t, domain.Job{ID: "job_02", State: domain.JobRunning}),
					},
					next: "job_02",
				},
				"job_02": {
					raws: []json.RawMessage{mustJSON(t, domain.Job{ID: "job_03", State: domain.JobQueued})},
				},
			},
			domain.KindAttempt: {
				"": {
					raws: []json.RawMessage{
						mustJSON(t, domain.Attempt{ID: "att_01", JobID: "job_02", SystemID: "sys_01", State: domain.AttemptClaimed}),
						mustJSON(t, domain.Attempt{ID: "att_02", JobID: "job_01", SystemID: "sys_01", State: domain.AttemptFailed}),
					},
				},
			},
		},
	}

	collector := snapshot.NewCollector(snapshot.CollectorConfig{
		Entities:  reader,
		Clock:     fixedClock{now: now},
		MaxItems:  1,
		PageLimit: 2,
	})
	got, err := collector.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect() = %v", err)
	}
	snap := got.(snapshot.FleetSnapshot)
	if snap.Overview.Systems != 1 || snap.Overview.QueuedJobs != 2 || len(snap.Attempts) != 1 {
		t.Fatalf("unexpected fallback snapshot: overview=%+v attempts=%d", snap.Overview, len(snap.Attempts))
	}
}

func TestCollectorFailsClosedOnErrorsAndMigrationAndCycles(t *testing.T) {
	now := time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC)
	errBoom := errors.New("valkey unavailable")

	cases := []struct {
		name      string
		collector *snapshot.Collector
		wantSub   string
	}{
		{
			name:      "nil entities",
			collector: snapshot.NewCollector(snapshot.CollectorConfig{Clock: fixedClock{now: now}}),
			wantSub:   snapshot.ErrCollectorUnavailable.Error(),
		},
		{
			name: "incomplete migration",
			collector: snapshot.NewCollector(snapshot.CollectorConfig{
				Entities:       &fakeEntityReader{},
				Clock:          fixedClock{now: now},
				ReadinessCheck: func() error { return errors.New("migration pending") },
			}),
			wantSub: "deferred during migration",
		},
		{
			name: "non-positive clock cursor",
			collector: snapshot.NewCollector(snapshot.CollectorConfig{
				Entities: &fakeEntityReader{},
				Clock:    fixedClock{now: time.UnixMilli(0).UTC()},
			}),
			wantSub: snapshot.ErrOverviewMissing.Error(),
		},
		{
			name: "systems scan error",
			collector: snapshot.NewCollector(snapshot.CollectorConfig{
				Entities: &fakeEntityReader{scanErr: map[domain.EntityKind]error{domain.KindSystem: errBoom}},
				Clock:    fixedClock{now: now},
			}),
			wantSub: "collect systems",
		},
		{
			name: "pools scan error",
			collector: snapshot.NewCollector(snapshot.CollectorConfig{
				Entities: &fakeEntityReader{scanErr: map[domain.EntityKind]error{domain.KindPool: errBoom}},
				Clock:    fixedClock{now: now},
			}),
			wantSub: "collect pools",
		},
		{
			name: "jobs scan error",
			collector: snapshot.NewCollector(snapshot.CollectorConfig{
				Entities: &fakeEntityReader{scanErr: map[domain.EntityKind]error{domain.KindJob: errBoom}},
				Clock:    fixedClock{now: now},
			}),
			wantSub: "collect jobs",
		},
		{
			name: "insights scan error",
			collector: snapshot.NewCollector(snapshot.CollectorConfig{
				Entities: &fakeEntityReader{scanErr: map[domain.EntityKind]error{domain.KindDecisionTrace: errBoom}},
				Clock:    fixedClock{now: now},
			}),
			wantSub: "collect insights",
		},
		{
			name: "attempts scan error",
			collector: snapshot.NewCollector(snapshot.CollectorConfig{
				Entities: &fakeEntityReader{scanErr: map[domain.EntityKind]error{domain.KindAttempt: errBoom}},
				Clock:    fixedClock{now: now},
			}),
			wantSub: "collect attempts",
		},
		{
			name: "cursor cycle rejected",
			collector: snapshot.NewCollector(snapshot.CollectorConfig{
				Entities: &fakeEntityReader{
					pages: map[domain.EntityKind]map[string]scanPage{
						domain.KindSystem: {
							"":  {next: "a"},
							"a": {next: "b"},
							"b": {next: "a"},
						},
					},
				},
				Clock:     fixedClock{now: now},
				MaxItems:  10,
				PageLimit: 10,
			}),
			wantSub: "pagination cursor did not advance",
		},
		{
			name: "unbounded distinct empty pages rejected",
			collector: snapshot.NewCollector(snapshot.CollectorConfig{
				Entities: &fakeEntityReader{
					pages: map[domain.EntityKind]map[string]scanPage{
						domain.KindPool: {
							"":   {next: "p1"},
							"p1": {next: "p2"},
							"p2": {next: "p3"},
						},
					},
				},
				Clock:     fixedClock{now: now},
				MaxItems:  2,
				PageLimit: 2,
			}),
			wantSub: "pagination exceeded page limit",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.collector.Collect(context.Background())
			if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("Collect() got=%v err=%v; want substring %q", got, err, tc.wantSub)
			}
			if got != nil {
				t.Fatalf("expected nil snapshot on error, got %+v", got)
			}
		})
	}
}
