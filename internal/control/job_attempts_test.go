package control

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type indexedAttemptStore struct {
	domain.EntityStore
	latest map[string]string
}

func (s *indexedAttemptStore) LatestJobAttemptID(_ context.Context, jobID string) (string, bool, error) {
	id, ok := s.latest[jobID]
	return id, ok, nil
}

func TestGetJobPopulatesLatestAttemptIDAndOmitsBeforeDispatch(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := newJobFixtureDeps(t, h)

	// Queued job with no attempts omits latest_attempt_id.
	job := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "queued-no-att", "t-latest", domain.JobQueued)
	got, _, err := h.svc.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetJob queued: %v", err)
	}
	if got.LatestAttemptID != nil {
		t.Fatalf("queued job latest_attempt_id=%v, want nil", *got.LatestAttemptID)
	}
	raw, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal queued job: %v", err)
	}
	if strings.Contains(string(raw), "latest_attempt_id") {
		t.Fatalf("queued job JSON must omit latest_attempt_id, got %s", string(raw))
	}

	// Persist the deterministic dispatch attempt and verify GetJob populates latest_attempt_id.
	attID := dispatchAttemptID(job.ID)
	now := h.clock.Now().UTC()
	att := domain.Attempt{
		Envelope:         domain.Envelope{ID: attID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		JobID:            job.ID,
		SystemID:         "sys_01ARZ3NDEKTSV4RRFFQ69G5FA1",
		FenceToken:       1,
		LeaseExpiresAtMs: now.UnixMilli() + 60_000,
		HandoffMode:      domain.HandoffJITEphemeral,
		IsolationClass:   "moby-rootless",
		EstimatedUnits:   1,
		State:            domain.AttemptOffered,
	}
	attRaw, err := json.Marshal(att)
	if err != nil {
		t.Fatalf("marshal attempt: %v", err)
	}
	if err := h.store.Create(ctx, domain.KindAttempt, attRaw); err != nil {
		t.Fatalf("create attempt: %v", err)
	}

	got, _, err = h.svc.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetJob dispatched: %v", err)
	}
	if got.LatestAttemptID == nil || *got.LatestAttemptID != attID {
		t.Fatalf("dispatched job latest_attempt_id=%v, want %q", got.LatestAttemptID, attID)
	}

	// Verify indexed reader takes precedence when multiple attempts exist.
	newerAttID := "att_01ARZ3NDEKTSV4RRFFQ69G5FZZ"
	h.svc.deps.Entities = &indexedAttemptStore{
		EntityStore: h.store,
		latest:      map[string]string{job.ID: newerAttID},
	}
	got, _, err = h.svc.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetJob indexed: %v", err)
	}
	if got.LatestAttemptID == nil || *got.LatestAttemptID != newerAttID {
		t.Fatalf("indexed job latest_attempt_id=%v, want %q", got.LatestAttemptID, newerAttID)
	}
}
