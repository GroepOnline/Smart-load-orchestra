package control

import (
	"bytes"
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook"
)

func TestEvaluateInternalEventFailsClosedOnProvenanceAndTenantMismatch(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	for _, tenantID := range []string{"tenant-a", "tenant-b"} {
		_, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "prov-trg-" + tenantID}, domain.EventTrigger{
			Name:        "on-job-failed-" + tenantID,
			TenantID:    tenantID,
			Enabled:     true,
			EventSource: domain.EventTriggerSourceInternalEvent,
			EventTypes:  []string{"job.failed", "attempt.completed"},
			JobTemplate: domain.ScheduleJobTemplate{
				TenantID:       tenantID,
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
			t.Fatalf("CreateEventTrigger(%s): %v", tenantID, err)
		}
	}

	victimJob, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "victim-job", TenantID: "tenant-b"}, domain.Job{
		TenantID:       "tenant-b",
		PoolID:         poolID,
		SourceID:       sourceID,
		ProfileID:      profileID,
		Priority:       10,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "victim-job",
		State:          domain.JobQueued,
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	transitionJobState(t, h, victimJob.ID, domain.JobFailed)

	blocked := []struct {
		name string
		ev   domain.Event
	}{
		{
			name: "missing provenance",
			ev: domain.Event{
				ID: "evt_01J00000000000000000000101", Type: "job.failed", Shard: 0,
				Data: map[string]any{"job_id": victimJob.ID, "tenant_id": "tenant-b"},
			},
		},
		{
			name: "webhook provenance spoofing internal event",
			ev: domain.Event{
				ID: "evt_01J00000000000000000000102", Type: "job.failed", Provenance: domain.EventProvenanceWebhook, Shard: 0,
				Data: map[string]any{"job_id": victimJob.ID, "tenant_id": "tenant-b"},
			},
		},
		{
			name: "unknown provenance",
			ev: domain.Event{
				ID: "evt_01J00000000000000000000103", Type: "attempt.completed", Provenance: domain.EventProvenance("forged"), Shard: 0,
				Data: map[string]any{"job_id": victimJob.ID, "tenant_id": "tenant-b"},
			},
		},
		{
			name: "tenant mismatch between event data and job",
			ev: domain.Event{
				ID: "evt_01J00000000000000000000104", Type: "attempt.completed", Provenance: domain.EventProvenanceInternal, Shard: 0,
				Data: map[string]any{"job_id": victimJob.ID, "tenant_id": "tenant-a"},
			},
		},
	}

	for _, tc := range blocked {
		t.Run(tc.name, func(t *testing.T) {
			res, evalErr := h.svc.EvaluateInternalEvent(ctx, tc.ev)
			if evalErr != nil {
				t.Fatalf("EvaluateInternalEvent(%s): %v", tc.name, evalErr)
			}
			if len(res.AdmittedJobIDs) != 0 {
				t.Fatalf("%s must admit 0 jobs, got %v", tc.name, res.AdmittedJobIDs)
			}
			outcomes, batchErr := h.svc.EvaluateInternalEventsBatch(ctx, []domain.Event{tc.ev})
			if batchErr != nil || len(outcomes) != 1 || outcomes[0].Err != nil || len(outcomes[0].Result.AdmittedJobIDs) != 0 {
				t.Fatalf("EvaluateInternalEventsBatch(%s) must admit 0 jobs, got outcomes=%+v err=%v", tc.name, outcomes, batchErr)
			}
		})
	}

	// Internal attempt.completed without tenant_id in data still derives tenant from job.TenantID.
	validInternal := domain.Event{
		ID:         "evt_01J00000000000000000000105",
		Type:       "attempt.completed",
		Provenance: domain.EventProvenanceInternal,
		Shard:      0,
		Data:       map[string]any{"job_id": victimJob.ID},
	}
	res, err := h.svc.EvaluateInternalEvent(ctx, validInternal)
	if err != nil {
		t.Fatalf("EvaluateInternalEvent(valid): %v", err)
	}
	if len(res.AdmittedJobIDs) != 1 {
		t.Fatalf("valid internal event should admit 1 job, got %+v", res)
	}
}

func TestIngestedWebhookWithNilTriggerEvaluatorAdmitsZeroJobsOnDispatch(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	poolID, sourceID, profileID := seedSchedulePrereqs(t, h, 50)

	_, _, err := h.svc.CreateEventTrigger(ctx, MutateOptions{IdempotencyKey: "wh-trg-disabled"}, domain.EventTrigger{
		Name:        "spoor-alert-trigger",
		TenantID:    "tenant-a",
		Enabled:     true,
		EventSource: domain.EventTriggerSourceWebhook,
		EventTypes:  []string{"spoor.alert.fired"},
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

	ingestSecret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("test-secret-32-bytes-long-123456"))
	fixedNow := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	signer, err := webhook.NewSigner([]string{ingestSecret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	handler, err := webhook.NewIngestHandler(webhook.IngestConfig{
		Outbox:          h.store,
		EventShardCount: 16,
		Verifier:        signer,
		MaxBodyBytes:    64 << 10,
		Now:             func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewIngestHandler: %v", err)
	}

	body := []byte(`{"schema_version":"1","source":"spoor","type":"alert.fired","subject":"edge-gw"}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/telemetry/events/ingest", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if err := signer.ApplyHeaders(req.Header, "msg_nil_eval_001", fixedNow, body); err != nil {
		t.Fatalf("ApplyHeaders: %v", err)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("ingest status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}

	var appended []domain.Event
	var webhookEvents []domain.Event
	for shard := range int64(16) {
		evs, pendErr := h.store.Pending(ctx, shard, "", 10)
		if pendErr != nil {
			t.Fatalf("Pending(%d): %v", shard, pendErr)
		}
		appended = append(appended, evs...)
		for _, ev := range evs {
			if ev.Type == "spoor.alert.fired" {
				webhookEvents = append(webhookEvents, ev)
			}
		}
	}
	if len(webhookEvents) != 1 {
		t.Fatalf("expected 1 appended webhook event, got %d", len(webhookEvents))
	}
	if webhookEvents[0].Provenance != domain.EventProvenanceWebhook {
		t.Fatalf("appended provenance = %q, want %q", webhookEvents[0].Provenance, domain.EventProvenanceWebhook)
	}

	outcomes, err := h.svc.EvaluateInternalEventsBatch(ctx, appended)
	if err != nil {
		t.Fatalf("EvaluateInternalEventsBatch: %v", err)
	}
	for _, out := range outcomes {
		if out.Err != nil || len(out.Result.AdmittedJobIDs) != 0 {
			t.Fatalf("unbound webhook event must admit 0 jobs, got %+v", out)
		}
	}
}
