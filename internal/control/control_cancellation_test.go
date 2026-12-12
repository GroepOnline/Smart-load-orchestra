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
	entities  domain.EntityStore
	jobID     string
	attemptID string
	sawActive bool
	actionKey string
}

func (s *cancellationOrderStore) EnqueueBudgetAction(ctx context.Context, poolID, attemptID string, dueAtMs int64, pin redisstore.Pin) error {
	if attemptID == s.attemptID {
		raw, _, err := s.entities.Load(ctx, domain.KindJob, s.jobID)
		if err != nil {
			return err
		}
		var job domain.Job
		if err := json.Unmarshal(raw, &job); err != nil {
			return err
		}
		s.sawActive = job.State == domain.JobDispatching || job.State == domain.JobRunning || job.State == domain.JobReconciling
		s.actionKey = poolID + ":" + attemptID
	}
	return s.AttemptOfferStore.EnqueueBudgetAction(ctx, poolID, attemptID, dueAtMs, pin)
}

func TestPutJobCancellationPreenqueuesActivePropagationBeforeMutation(t *testing.T) {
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
	if !probe.sawActive {
		t.Fatal("cancellation obligation was not enqueued while the canonical job was still active")
	}
	if probe.actionKey == "" {
		t.Fatal("cancellation propagation was not enqueued")
	}
	if due, ok := h.store.poolActions[probe.actionKey]; !ok || due != h.clock.Now().UnixMilli() {
		t.Fatalf("pool action %q due=%d ok=%v, want exact enqueue evidence", probe.actionKey, due, ok)
	}
}
