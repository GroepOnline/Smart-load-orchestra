package approvalgate

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestLoadContextPreviewConfirmAndTruncatedDownstream(t *testing.T) {
	const (
		gateID = "job_01J00000000000000000000080"
		upID   = "job_01J00000000000000000000079"
		downID = "job_01J00000000000000000000081"
		aprID  = "apr_01J00000000000000000000080"
	)
	pageCalls := 0
	get := func(_ context.Context, path string) (int, []byte, error) {
		switch {
		case path == "/v1/control/jobs/"+gateID:
			return http.StatusOK, []byte(`{
				"id":"` + gateID + `",
				"tenant_id":"prod",
				"kind":"approval_gate",
				"state":"awaiting_approval",
				"depends_on":[{"job_id":"` + upID + `","allow_failure":true}],
				"trigger_context":{"source":"schedule","schedule_id":"sch_01J00000000000000000000001","event_type":"cron","raw_source":"timer","subject":"nightly","label":"release","labels":{"b":"2","a":"1"}}
			}`), nil
		case path == "/v1/control/jobs/"+upID:
			return http.StatusNotFound, []byte(`{}`), nil
		case strings.HasPrefix(path, "/v1/control/jobs?"):
			pageCalls++
			next := "cur_" + string(rune('a'+pageCalls))
			return http.StatusOK, []byte(`{"items":[{"id":"` + downID + `","state":"queued","depends_on":[{"job_id":"` + gateID + `","allow_failure":false}]}],"next_cursor":"` + next + `"}`), nil
		default:
			return http.StatusNotFound, []byte(`{}`), nil
		}
	}

	gctx := LoadContext(context.Background(), get, gateID, nil)
	if gctx.Job == nil || gctx.Job.TenantID != "prod" {
		t.Fatalf("unexpected gate job: %+v", gctx.Job)
	}
	if len(gctx.Upstream) != 1 || gctx.Upstream[0].Status != "satisfied (allow_failure)" {
		t.Fatalf("unexpected upstream: %+v", gctx.Upstream)
	}
	if !gctx.DownstreamTruncated || len(gctx.Warnings) == 0 {
		t.Fatalf("expected truncated downstream warning, got %+v", gctx)
	}
	if pageCalls != maxDownstreamPages {
		t.Fatalf("pageCalls = %d, want %d", pageCalls, maxDownstreamPages)
	}

	var buf bytes.Buffer
	apr := domain.Approval{
		ID:          aprID,
		Action:      domain.ApprovalJobGate,
		ResourceID:  gateID,
		Status:      domain.ApprovalPending,
		Revision:    2,
		Consumption: &domain.ApprovalConsumption{Token: "tok"},
	}
	if err := PrintPreview(&buf, apr, gctx); err != nil {
		t.Fatalf("PrintPreview: %v", err)
	}
	for _, want := range []string{"consumed:    yes", "schedule_id=sch_", "labels=[a=1, b=2]", "... (truncated)", "warnings:"} {
		if !strings.Contains(buf.String(), want) {
			t.Errorf("preview missing %q:\n%s", want, buf.String())
		}
	}

	var errBuf bytes.Buffer
	if err := ConfirmDecision(strings.NewReader("yes\n"), &errBuf, "approve", apr, gctx); err != nil {
		t.Fatalf("ConfirmDecision yes: %v", err)
	}
	if err := ConfirmDecision(strings.NewReader("n\n"), &errBuf, "reject", apr, gctx); err == nil {
		t.Fatal("expected abort on 'n'")
	}
}

func TestResolveApprovalIDFallbackAndErrors(t *testing.T) {
	const (
		gateID = "job_01J00000000000000000000090"
		aprID  = "apr_01J00000000000000000000090"
	)
	direct := aprID
	directJob := domain.Job{ID: gateID, ApprovalID: &direct}
	got, err := ResolveApprovalID(context.Background(), nil, directJob)
	if err != nil || got != aprID {
		t.Fatalf("direct ResolveApprovalID = %q, %v", got, err)
	}

	// Fallback across two pages.
	get := func(_ context.Context, path string) (int, []byte, error) {
		if strings.Contains(path, "cursor=p2") {
			return http.StatusOK, []byte(`{"items":[{"id":"` + aprID + `","action":"job:approval_gate","resource_id":"` + gateID + `","status":"pending","revision":1}]}`), nil
		}
		return http.StatusOK, []byte(`{"items":[],"next_cursor":"p2"}`), nil
	}
	legacyJob := domain.Job{ID: gateID}
	got, err = ResolveApprovalID(context.Background(), get, legacyJob)
	if err != nil || got != aprID {
		t.Fatalf("fallback ResolveApprovalID = %q, %v", got, err)
	}

	// Missing approval returns error.
	emptyGet := func(_ context.Context, _ string) (int, []byte, error) {
		return http.StatusOK, []byte(`{"items":[]}`), nil
	}
	if _, err := ResolveApprovalID(context.Background(), emptyGet, legacyJob); err == nil {
		t.Fatal("expected error when no pending approval found")
	}

	// Transport error propagates.
	errGet := func(_ context.Context, _ string) (int, []byte, error) {
		return 0, nil, errors.New("network down")
	}
	if _, err := ResolveApprovalID(context.Background(), errGet, legacyJob); err == nil {
		t.Fatal("expected transport error")
	}
}

func TestResolveGateJobApprovalAndErrorBranches(t *testing.T) {
	const (
		gateID = "job_01J00000000000000000000091"
		aprID  = "apr_01J00000000000000000000091"
	)
	notFoundGet := func(_ context.Context, _ string) (int, []byte, error) {
		return http.StatusNotFound, []byte(`{}`), nil
	}
	if _, _, err := ResolveGateJobApproval(context.Background(), notFoundGet, gateID); err == nil {
		t.Fatal("expected not found error")
	}
	if gctx := LoadContext(context.Background(), notFoundGet, gateID, nil); len(gctx.Warnings) == 0 {
		t.Fatal("expected warning when gate job not found")
	}
	httpErrGet := func(_ context.Context, _ string) (int, []byte, error) {
		return http.StatusInternalServerError, []byte(`{}`), nil
	}
	if _, _, err := ResolveGateJobApproval(context.Background(), httpErrGet, gateID); err == nil {
		t.Fatal("expected HTTP 500 error")
	}
	if gctx := LoadContext(context.Background(), httpErrGet, gateID, nil); len(gctx.Warnings) == 0 {
		t.Fatal("expected warning on HTTP 500")
	}

	okGet := func(_ context.Context, path string) (int, []byte, error) {
		if path == "/v1/control/jobs/"+gateID {
			return http.StatusOK, []byte(`{"id":"` + gateID + `","tenant_id":"t1","kind":"approval_gate","state":"awaiting_approval","approval_id":"` + aprID + `"}`), nil
		}
		return http.StatusOK, []byte(`{"items":[]}`), nil
	}
	job, gotApr, err := ResolveGateJobApproval(context.Background(), okGet, gateID)
	if err != nil || gotApr != aprID || job.ID != gateID {
		t.Fatalf("ResolveGateJobApproval = %+v, %q, %v", job, gotApr, err)
	}
	if got := formatTriggerContext(nil); got != "(none)" {
		t.Fatalf("formatTriggerContext(nil) = %q", got)
	}
	if got := formatTriggerContext(&domain.TriggerContext{TriggerID: "trg_1"}); got != "trigger_id=trg_1" {
		t.Fatalf("formatTriggerContext(trigger_id) = %q", got)
	}
	if classifyUpstreamStatus(string(domain.JobSucceeded), false) != "satisfied" ||
		classifyUpstreamStatus(string(domain.JobFailed), false) != "blocking" ||
		classifyUpstreamStatus(string(domain.JobRunning), false) != "waiting" {
		t.Fatal("unexpected classifyUpstreamStatus results")
	}
	var buf bytes.Buffer
	if err := PrintPreview(&buf, domain.Approval{ID: aprID, Action: domain.ApprovalJobGate, ResourceID: gateID, Status: domain.ApprovalPending, Revision: 1}, &GateContext{Job: &job}); err != nil {
		t.Fatalf("PrintPreview empty edges: %v", err)
	}
	if !strings.Contains(buf.String(), "(none)") {
		t.Fatalf("expected (none) in preview:\n%s", buf.String())
	}
}
