package control

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type cancellationOrderStore struct {
	AttemptOfferStore
	entities              domain.EntityStore
	jobID                 string
	attemptID             string
	sawPendingWhileActive bool
	sawCancelled          bool
	actionKey             string
}

func (s *cancellationOrderStore) RequestAttemptCancellation(ctx context.Context, poolID, attemptID, jobID string, pin redisstore.Pin) (string, error) {
	if attemptID == s.attemptID {
		raw, _, err := s.entities.Load(ctx, domain.KindJob, s.jobID)
		if err != nil {
			return "", err
		}
		var job domain.Job
		if err := json.Unmarshal(raw, &job); err != nil {
			return "", err
		}
		s.sawPendingWhileActive = job.State == domain.JobQueued || job.State == domain.JobDispatching || job.State == domain.JobRunning || job.State == domain.JobReconciling
		s.actionKey = poolID + ":" + attemptID
	}
	return s.AttemptOfferStore.RequestAttemptCancellation(ctx, poolID, attemptID, jobID, pin)
}

func (s *cancellationOrderStore) ActivateAttemptCancellation(ctx context.Context, poolID, attemptID, jobID string, pin redisstore.Pin) (string, error) {
	if attemptID == s.attemptID {
		raw, _, err := s.entities.Load(ctx, domain.KindJob, s.jobID)
		if err != nil {
			return "", err
		}
		var job domain.Job
		if err := json.Unmarshal(raw, &job); err != nil {
			return "", err
		}
		s.sawCancelled = job.State == domain.JobCancelled
	}
	return s.AttemptOfferStore.ActivateAttemptCancellation(ctx, poolID, attemptID, jobID, pin)
}

func TestPutJobCancellationPreenqueuesPendingAndActivatesAfterCommit(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, err := h.ids.NewEntityID(domain.KindPool)
	if err != nil {
		t.Fatal(err)
	}
	sourceID, err := h.ids.NewEntityID(domain.KindSource)
	if err != nil {
		t.Fatal(err)
	}
	profileID, err := h.ids.NewEntityID(domain.KindExecutionProfile)
	if err != nil {
		t.Fatal(err)
	}
	job := persistJobFixtureForTenant(t, h, poolID, sourceID, profileID, "cancel-active", "t-cancel", domain.JobDispatching)
	attemptID := dispatchAttemptID(job.ID)
	probe := &cancellationOrderStore{
		AttemptOfferStore: h.store,
		entities:          h.store,
		jobID:             job.ID,
		attemptID:         attemptID,
	}
	h.svc.deps.Attempts = probe

	cancelled := job
	cancelled.State = domain.JobCancelled
	updated, revision, err := h.svc.PutJob(ctx, job.ID, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, cancelled)
	if err != nil {
		t.Fatal(err)
	}
	if revision != 2 || updated.State != domain.JobCancelled {
		t.Fatalf("put revision=%d state=%s, want cancelled revision 2", revision, updated.State)
	}
	if !probe.sawPendingWhileActive {
		t.Fatal("pending cancellation obligation was not enqueued while the canonical job was still active")
	}
	if probe.actionKey == "" {
		t.Fatal("cancellation propagation was not enqueued")
	}
	if !probe.sawCancelled {
		t.Fatal("runner-visible cancellation was not activated after the canonical cancellation committed")
	}
	if !h.store.poolCancelActive[probe.actionKey] {
		t.Fatalf("pool cancellation %q is not active after commit", probe.actionKey)
	}
}
