package control

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func TestEvaluateWebhookOutboxEventsIdempotentAndTenantIsolated(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)
	_, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "trg-wh-1"}, domain.EventTrigger{
		Name:        "spoor-remediate",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceWebhook,
		EventTypes:  []string{"spoor.alert.fired"},
		Filter: &domain.EventTriggerFilter{
			Subject: "prod-api",
			Labels:  map[string]string{"env": "prod"},
		},
		JobTemplate: domain.ScheduleJobTemplate{
			TenantID:       "tenant-a",
			PoolID:         poolID,
			SourceID:       sourceID,
			ProfileID:      profileID,
			Priority:       10,
			TrustTier:      "trusted",
			HandoffMode:    domain.HandoffJITEphemeral,
			EstimatedUnits: 1,
		},
	})
	if err != nil {
		t.Fatalf("CreateEventTrigger: %v", err)
	}

	// Simulate Valkey JSON round-trip of a verified webhook outbox event.
	verifiedEv := domain.Event{
		ID:            "evt_01J00000000000000000000001",
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     h.clock.Now(),
		UpdatedAt:     h.clock.Now(),
		Type:          "spoor.alert.fired",
		Provenance:    domain.EventProvenanceWebhook,
		Shard:         0,
		Data: map[string]any{
			"source":  "spoor",
			"type":    "alert.fired",
			"subject": "prod-api",
			"detail":  map[string]any{"env": "prod"},
			webhook.OutboxTriggerMetaKey: webhook.OutboxTriggerMetadata{
				AuthorizedTenantID: "tenant-a",
				RawSource:          "spoor",
				RawType:            "alert.fired",
				Subject:            "prod-api",
			},
		},
	}
	rawVerified, _ := json.Marshal(verifiedEv)
	var decodedVerified domain.Event
	if err := json.Unmarshal(rawVerified, &decodedVerified); err != nil {
		t.Fatalf("unmarshal verified event: %v", err)
	}

	// Unverified webhook event (no OutboxTriggerMetaKey) must never trigger jobs.
	unverifiedEv := domain.Event{
		ID:            "evt_01J00000000000000000000002",
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     h.clock.Now(),
		UpdatedAt:     h.clock.Now(),
		Type:          "spoor.alert.fired",
		Shard:         0,
		Data: map[string]any{
			"tenant_id": "tenant-a",
			"source":    "spoor",
			"type":      "alert.fired",
			"subject":   "prod-api",
			"detail":    map[string]any{"env": "prod"},
		},
	}

	outcomes, err := h.svc.EvaluateInternalEventsBatch(ctx, []domain.Event{unverifiedEv, decodedVerified})
	if err != nil {
		t.Fatalf("EvaluateInternalEventsBatch: %v", err)
	}
	if len(outcomes) != 2 {
		t.Fatalf("outcomes len = %d, want 2", len(outcomes))
	}
	if outcomes[0].Err != nil || len(outcomes[0].Result.AdmittedJobIDs) != 0 {
		t.Fatalf("unverified event must not admit jobs: %+v", outcomes[0])
	}
	if outcomes[1].Err != nil || len(outcomes[1].Result.AdmittedJobIDs) != 1 {
		t.Fatalf("verified event should admit 1 job: %+v", outcomes[1])
	}
	firstJobID := outcomes[1].Result.AdmittedJobIDs[0]

	// Replaying the same webhook outbox event must be idempotent (same job ID, no duplicate).
	replayOutcomes, err := h.svc.EvaluateInternalEventsBatch(ctx, []domain.Event{decodedVerified})
	if err != nil {
		t.Fatalf("replay EvaluateInternalEventsBatch: %v", err)
	}
	if len(replayOutcomes) != 1 || replayOutcomes[0].Err != nil || len(replayOutcomes[0].Result.AdmittedJobIDs) != 1 {
		t.Fatalf("unexpected replay outcome: %+v", replayOutcomes)
	}
	if replayOutcomes[0].Result.AdmittedJobIDs[0] != firstJobID {
		t.Fatalf("replay admitted different job %q, want idempotent %q", replayOutcomes[0].Result.AdmittedJobIDs[0], firstJobID)
	}
}

type fakeWakeSubAux struct {
	*memStore
	ch chan string
}

func (f *fakeWakeSubAux) SubscribePoolCapacityWakes(ctx context.Context) (<-chan string, func() error, error) {
	out := make(chan string, 4)
	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case msg, ok := <-f.ch:
				if !ok {
					return
				}
				out <- msg
			}
		}
	}()
	return out, func() error { return nil }, nil
}

func TestRunBacklogWakeSyncSignalsBacklogWakeChan(t *testing.T) {
	h := newTestControlHarness(t)
	pubCh := make(chan string, 2)
	h.svc.deps.Aux = &fakeWakeSubAux{memStore: h.store, ch: pubCh}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.svc.RunBacklogWakeSync(ctx)
	}()

	pubCh <- "pool-1"
	select {
	case <-h.svc.BacklogWakeChan():
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("timed out waiting for BacklogWakeChan signal from Pub/Sub")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunBacklogWakeSync did not exit after cancel")
	}
}
