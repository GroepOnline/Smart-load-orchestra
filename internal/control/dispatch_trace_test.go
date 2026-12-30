package control

import (
	"context"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

func TestDispatchPropagatesW3CTraceContext(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	const wantTraceparent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	const wantTracestate = "dd=s:1,vendor=ok"

	sc, ok := observability.ParseTraceparent(wantTraceparent)
	if !ok {
		t.Fatalf("ParseTraceparent(%q) failed", wantTraceparent)
	}
	sc.Tracestate = wantTracestate
	ctx := observability.WithSpanContext(context.Background(), sc)

	job, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "trace-job-1", TenantID: "t-trace"}, domain.Job{
		TenantID:       "t-trace",
		PoolID:         pool.ID,
		SourceID:       src.ID,
		ProfileID:      prf.ID,
		Priority:       1,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "logical-trace-job-1",
	})
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	wantTraceID := dispatchTraceID(job.ID)
	trace, _, err := getEntity[domain.DecisionTrace](ctx, h.svc, domain.KindDecisionTrace, wantTraceID)
	if err != nil {
		t.Fatalf("load DecisionTrace: %v", err)
	}
	if trace.ID != wantTraceID {
		t.Errorf("DecisionTrace.ID = %q; want deterministic %q", trace.ID, wantTraceID)
	}
	if trace.Traceparent != wantTraceparent {
		t.Errorf("DecisionTrace.Traceparent = %q; want %q", trace.Traceparent, wantTraceparent)
	}
	if trace.Tracestate != wantTracestate {
		t.Errorf("DecisionTrace.Tracestate = %q; want %q", trace.Tracestate, wantTracestate)
	}

	attemptID := dispatchAttemptID(job.ID)
	attempt, _, err := getEntity[domain.Attempt](ctx, h.svc, domain.KindAttempt, attemptID)
	if err != nil {
		t.Fatalf("load Attempt: %v", err)
	}
	if attempt.Traceparent != wantTraceparent {
		t.Errorf("Attempt.Traceparent = %q; want %q", attempt.Traceparent, wantTraceparent)
	}
	if attempt.Tracestate != wantTracestate {
		t.Errorf("Attempt.Tracestate = %q; want %q", attempt.Tracestate, wantTracestate)
	}

	offered := h.store.outboxEvents("attempt.offered")
	if len(offered) != 1 {
		t.Fatalf("attempt.offered events = %d; want 1", len(offered))
	}
	if offered[0].Data["trace_id"] != wantTraceID {
		t.Errorf("attempt.offered trace_id = %v; want %q", offered[0].Data["trace_id"], wantTraceID)
	}
	if offered[0].Data["traceparent"] != wantTraceparent {
		t.Errorf("attempt.offered traceparent = %v; want %q", offered[0].Data["traceparent"], wantTraceparent)
	}
	if offered[0].Data["tracestate"] != wantTracestate {
		t.Errorf("attempt.offered tracestate = %v; want %q", offered[0].Data["tracestate"], wantTracestate)
	}
}
