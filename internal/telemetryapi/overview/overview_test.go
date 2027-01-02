package overview

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type stubEntities struct {
	domain.EntityStore
	items     map[domain.EntityKind][]json.RawMessage
	scanErr   map[domain.EntityKind]error
	cardErr   error
	cardReply []int64
}

func (s *stubEntities) Scan(_ context.Context, kind domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
	if err := s.scanErr[kind]; err != nil {
		return nil, "", err
	}
	return s.items[kind], "", nil
}

func (s *stubEntities) Load(_ context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	for _, raw := range s.items[kind] {
		var env struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(raw, &env) == nil && env.ID == id {
			return raw, 1, nil
		}
	}
	return nil, 0, redisstore.ErrNotFound
}

type indexedStubEntities struct {
	*stubEntities
}

func (s *indexedStubEntities) JobFilterIndexCardinalities(_ context.Context, _ []redisstore.JobFilterIndex) ([]int64, error) {
	if s.cardErr != nil {
		return nil, s.cardErr
	}
	return s.cardReply, nil
}

func mustRaw(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestBuildFallbackAndIndexed(t *testing.T) {
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	base := &stubEntities{
		items: map[domain.EntityKind][]json.RawMessage{
			domain.KindSystem: {
				mustRaw(t, domain.System{Status: domain.SystemOnline}),
				mustRaw(t, domain.System{Status: domain.SystemDraining}),
				mustRaw(t, domain.System{Status: domain.SystemPaused}),
				mustRaw(t, domain.System{Status: domain.SystemUnhealthy}),
				mustRaw(t, domain.System{Status: domain.SystemPending}),
				mustRaw(t, domain.System{Status: domain.SystemRejected}),
				mustRaw(t, domain.System{Status: domain.SystemDecommissioned}),
				json.RawMessage(`{invalid`),
			},
			domain.KindJob: {
				mustRaw(t, domain.Job{State: domain.JobQueued}),
				mustRaw(t, domain.Job{State: domain.JobAwaitingApproval}),
				mustRaw(t, domain.Job{State: domain.JobRunning}),
				mustRaw(t, domain.Job{State: domain.JobFailed}),
				mustRaw(t, domain.Job{State: domain.JobSucceeded}),
			},
			domain.KindExclusiveLease: {
				mustRaw(t, domain.ExclusiveLease{ExpiresAt: now.Add(time.Second)}),
				mustRaw(t, domain.ExclusiveLease{ExpiresAt: now}),
			},
			domain.KindApproval: {
				mustRaw(t, domain.Approval{Status: domain.ApprovalPending}),
				mustRaw(t, domain.Approval{Status: domain.ApprovalRejected}),
			},
		},
	}

	ov, err := Build(context.Background(), base, 10, now)
	if err != nil {
		t.Fatalf("Build fallback: %v", err)
	}
	if ov.Systems != 1 || ov.QueuedJobs != 1 || ov.AwaitingApprovalJobs != 1 {
		t.Fatalf("legacy fields = %+v", ov)
	}
	if ov.RunnerStatusCounts == nil || ov.RunnerStatusCounts.Online != 1 || ov.RunnerStatusCounts.Draining != 1 ||
		ov.RunnerStatusCounts.Paused != 1 || ov.RunnerStatusCounts.Degraded != 1 || ov.RunnerStatusCounts.Offline != 3 {
		t.Fatalf("RunnerStatusCounts = %+v", ov.RunnerStatusCounts)
	}
	if ov.JobStateCounts == nil || ov.JobStateCounts.Queued != 1 || ov.JobStateCounts.Running != 1 || ov.JobStateCounts.FailedRecent != 1 {
		t.Fatalf("JobStateCounts = %+v", ov.JobStateCounts)
	}
	if ov.ActiveLeases == nil || *ov.ActiveLeases != 1 || ov.PendingApprovals == nil || *ov.PendingApprovals != 1 {
		t.Fatalf("leases=%v approvals=%v", ov.ActiveLeases, ov.PendingApprovals)
	}

	idx := &indexedStubEntities{stubEntities: base}
	idx.cardReply = []int64{5, 2, 3, 4}
	ovIdx, err := Build(context.Background(), idx, 10, now)
	if err != nil {
		t.Fatalf("Build indexed: %v", err)
	}
	if ovIdx.QueuedJobs != 5 || ovIdx.AwaitingApprovalJobs != 2 || ovIdx.JobStateCounts.Running != 3 || ovIdx.JobStateCounts.FailedRecent != 4 {
		t.Fatalf("indexed overview = %+v", ovIdx)
	}

	idx.cardReply = []int64{1, -1, 0, 0}
	if _, err := Build(context.Background(), idx, 10, now); err == nil {
		t.Fatal("expected error for negative cardinality")
	}
	idx.cardErr = errors.New("boom")
	if _, err := Build(context.Background(), idx, 10, now); err == nil {
		t.Fatal("expected error for cardinality failure")
	}
}

func TestBuildPropagatesScanErrors(t *testing.T) {
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, kind := range []domain.EntityKind{domain.KindSystem, domain.KindJob, domain.KindExclusiveLease, domain.KindApproval, domain.KindAttempt} {
		store := &stubEntities{scanErr: map[domain.EntityKind]error{kind: errors.New("scan failed")}}
		if _, err := Build(context.Background(), store, 10, now); err == nil {
			t.Fatalf("expected error when scanning %s fails", kind)
		}
	}
}

func TestBuildAggregatesCacheTelemetryAndActiveSidecars(t *testing.T) {
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	store := &stubEntities{
		items: map[domain.EntityKind][]json.RawMessage{
			domain.KindJob: {
				mustRaw(t, domain.Job{
					Envelope:    domain.Envelope{ID: "job_1"},
					State:       domain.JobRunning,
					ServiceRefs: []string{"postgres"},
					Services: []domain.ServiceContainer{
						{Name: "postgres", Image: "postgres@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
						{Name: "redis", Image: "redis@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"},
					},
				}),
				mustRaw(t, domain.Job{
					Envelope:    domain.Envelope{ID: "job_2"},
					State:       domain.JobDispatching,
					ServiceRefs: []string{"valkey"},
				}),
				mustRaw(t, domain.Job{
					Envelope:    domain.Envelope{ID: "job_3"},
					State:       domain.JobSucceeded,
					ServiceRefs: []string{"ignored-completed"},
				}),
			},
			domain.KindAttempt: {
				mustRaw(t, domain.Attempt{
					JobID: "job_1",
					State: domain.AttemptRunning,
					CacheTelemetry: &domain.AttemptCacheTelemetry{
						Hits:                6,
						Misses:              2,
						RemoteHits:          2,
						RemoteMisses:        0,
						RemoteDownloadBytes: 4096,
						RemoteUploadBytes:   1024,
						RemoteLatencyMS:     45,
					},
				}),
				mustRaw(t, domain.Attempt{
					JobID: "job_2",
					State: domain.AttemptOffered,
					CacheTelemetry: &domain.AttemptCacheTelemetry{
						Hits:                0,
						Misses:              0,
						RemoteHits:          0,
						RemoteMisses:        0,
						RemoteDownloadBytes: 512,
						RemoteUploadBytes:   256,
					},
				}),
				mustRaw(t, domain.Attempt{
					JobID: "job_3",
					State: domain.AttemptSucceeded,
				}),
			},
		},
	}

	ov, err := Build(context.Background(), store, 10, now)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if ov.ActiveSidecars == nil || *ov.ActiveSidecars != 3 {
		t.Fatalf("ActiveSidecars = %v, want 3", ov.ActiveSidecars)
	}
	if ov.CacheTelemetry == nil {
		t.Fatal("expected CacheTelemetry to be populated")
	}
	ct := ov.CacheTelemetry
	if ct.SampleAttempts != 2 || ct.Hits != 6 || ct.Misses != 2 || ct.RemoteHits != 2 || ct.RemoteMisses != 0 {
		t.Fatalf("unexpected CacheTelemetry counters: %+v", ct)
	}
	if ct.RemoteDownloadBytes != 4608 || ct.RemoteUploadBytes != 1280 {
		t.Fatalf("unexpected CacheTelemetry transfer bytes: %+v", ct)
	}
	if ct.HitRate < 0.79 || ct.HitRate > 0.81 {
		t.Fatalf("HitRate = %v, want 0.8", ct.HitRate)
	}
}
