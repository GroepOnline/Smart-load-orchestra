package control

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type stubEventTriggerEvalService struct {
	lastReq controlsvc.TriggerDryRunRequest
	result  controlsvc.TriggerDryRunResult
	err     error
}

func (s *stubEventTriggerEvalService) DryRunEvaluateEventTriggers(_ context.Context, req controlsvc.TriggerDryRunRequest) (controlsvc.TriggerDryRunResult, error) {
	s.lastReq = req
	return s.result, s.err
}

func TestEventTriggerEvalTransportHTTP(t *testing.T) {
	t.Parallel()
	prio := 20
	svc := &stubEventTriggerEvalService{
		result: controlsvc.TriggerDryRunResult{
			EventID:        "evt_1",
			Provenance:     domain.EventProvenanceWebhook,
			TenantID:       "tenant-a",
			EventType:      "spoor.alert",
			EvaluatedCount: 2,
			MatchedCount:   1,
			SkippedCount:   1,
			Decisions: []controlsvc.TriggerDryRunDecision{
				{
					TriggerID:   "trg_1",
					TriggerName: "alert-handler",
					EventSource: domain.EventTriggerSourceWebhook,
					Enabled:     true,
					Matched:     true,
					Candidate: &controlsvc.TriggerDryRunCandidate{
						Kind:           "job",
						IdempotencyKey: "trg:trg_1:evt_1",
						PoolID:         "pool_1",
						SourceID:       "src_1",
						ProfileID:      "prf_1",
						Priority:       &prio,
					},
				},
				{
					TriggerID:   "trg_2",
					EventSource: domain.EventTriggerSourceInternalEvent,
					Enabled:     true,
					Matched:     false,
					SkipReason:  controlsvc.TriggerSkipProvenance,
					SkipDetail:  "provenance mismatch",
				},
			},
		},
	}
	strict := NewStrictHTTPHandler(&Transport{EventTriggerEvalTransport: NewEventTriggerEvalTransport(svc)})
	body := `{"event_id":"evt_1","provenance":"webhook","tenant_id":"tenant-a","event_type":"spoor.alert","subject":"prod"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/control/event-triggers/evaluate", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	strict.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if svc.lastReq.TenantID != "tenant-a" || svc.lastReq.Provenance != domain.EventProvenanceWebhook || svc.lastReq.Subject != "prod" {
		t.Fatalf("unexpected service request: %+v", svc.lastReq)
	}
	var got EventTriggerEvaluateResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if got.MatchedCount != 1 || got.SkippedCount != 1 || len(got.Decisions) != 2 {
		t.Fatalf("unexpected response: %+v", got)
	}
	if got.Decisions[0].Candidate == nil || got.Decisions[0].Candidate.Kind != "job" {
		t.Fatalf("missing candidate summary: %+v", got.Decisions[0])
	}
	if got.Decisions[1].SkipReason == nil || string(*got.Decisions[1].SkipReason) != "provenance" {
		t.Fatalf("expected provenance skip reason: %+v", got.Decisions[1])
	}
}
