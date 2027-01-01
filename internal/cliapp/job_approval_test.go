package cliapp

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

const (
	testGateJobID  = "job_01J00000000000000000000050"
	testUpJobID    = "job_01J00000000000000000000049"
	testDownJobID  = "job_01J00000000000000000000051"
	testGateAprID  = "apr_01J00000000000000000000050"
	testGateJobDoc = `{
		"id":"job_01J00000000000000000000050",
		"tenant_id":"prod-eu",
		"kind":"approval_gate",
		"state":"awaiting_approval",
		"approval_id":"apr_01J00000000000000000000050",
		"depends_on":[{"job_id":"job_01J00000000000000000000049","allow_failure":false}],
		"trigger_context":{"source":"webhook","event_type":"push","raw_source":"github","subject":"refs/heads/main","labels":{"env":"prod"}}
	}`
	testLegacyGateJobDoc = `{
		"id":"job_01J00000000000000000000050",
		"tenant_id":"prod-eu",
		"kind":"approval_gate",
		"state":"awaiting_approval",
		"depends_on":[{"job_id":"job_01J00000000000000000000049","allow_failure":false}]
	}`
	testUpJobDoc   = `{"id":"job_01J00000000000000000000049","tenant_id":"prod-eu","state":"succeeded"}`
	testDownList   = `{"items":[{"id":"job_01J00000000000000000000051","tenant_id":"prod-eu","state":"queued","depends_on":[{"job_id":"job_01J00000000000000000000050","allow_failure":false}]}]}`
	testGateAprDoc = `{"id":"apr_01J00000000000000000000050","action":"job:approval_gate","resource_id":"job_01J00000000000000000000050","status":"pending","revision":2}`
)

type capturedDecisionCall struct {
	method  string
	path    string
	query   string
	ifMatch string
	idemKey string
}

func newApprovalGateCLITestServer(t *testing.T, jobBody string, failDownstream bool) (*httptest.Server, *sync.Mutex, *capturedDecisionCall) {
	t.Helper()
	var (
		mu   sync.Mutex
		last capturedDecisionCall
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/jobs/"+testGateJobID:
			_, _ = io.WriteString(w, jobBody)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/jobs/"+testUpJobID:
			_, _ = io.WriteString(w, testUpJobDoc)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/jobs":
			if failDownstream {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = io.WriteString(w, `{"title":"backend error"}`)
				return
			}
			_, _ = io.WriteString(w, testDownList)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/approvals":
			_, _ = io.WriteString(w, `{"items":[`+testGateAprDoc+`]}`)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/approvals/"+testGateAprID:
			_, _ = io.WriteString(w, testGateAprDoc)
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v1/control/approvals/"+testGateAprID+"/"):
			mu.Lock()
			last = capturedDecisionCall{
				method:  r.Method,
				path:    r.URL.Path,
				query:   r.URL.RawQuery,
				ifMatch: r.Header.Get("If-Match"),
				idemKey: r.Header.Get("Idempotency-Key"),
			}
			mu.Unlock()
			status := "approved"
			if strings.HasSuffix(r.URL.Path, "/reject") {
				status = "rejected"
			}
			_, _ = io.WriteString(w, `{"id":"`+testGateAprID+`","status":"`+status+`","revision":3}`)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"title":"not found"}`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &mu, &last
}

func TestApprovalApprovePrintsEnrichedGateContext(t *testing.T) {
	isolateEnv(t)
	srv, mu, last := newApprovalGateCLITestServer(t, testGateJobDoc, false)

	out, errOut, err := runCLI(t, []string{"approval", "approve", testGateAprID, "--endpoint", srv.URL}, "y\n")
	if err != nil {
		t.Fatalf("approval approve: %v\nstderr:\n%s", err, errOut)
	}
	if !strings.Contains(out, `"status":"approved"`) {
		t.Fatalf("stdout = %q", out)
	}
	for _, want := range []string{
		"tenant_id:   prod-eu",
		"source=webhook",
		"event_type=push",
		"env=prod",
		testUpJobID,
		"state=succeeded",
		testDownJobID,
		"tenant=prod-eu",
		"[y/N]:",
	} {
		if !strings.Contains(errOut, want) {
			t.Errorf("stderr missing %q:\n%s", want, errOut)
		}
	}
	mu.Lock()
	got := *last
	mu.Unlock()
	if got.path != "/v1/control/approvals/"+testGateAprID+"/approve" || got.ifMatch != `"rev-2"` {
		t.Fatalf("unexpected POST call: %+v", got)
	}
}

func TestJobApproveAndRejectFlows(t *testing.T) {
	isolateEnv(t)
	srv, mu, last := newApprovalGateCLITestServer(t, testGateJobDoc, false)

	out, errOut, err := runCLI(t, []string{"job", "approve", testGateJobID, "--endpoint", srv.URL}, "y\n")
	if err != nil {
		t.Fatalf("job approve: %v\nstderr:\n%s", err, errOut)
	}
	if !strings.Contains(out, `"status":"approved"`) {
		t.Fatalf("job approve stdout = %q", out)
	}
	for _, want := range []string{"tenant_id:   prod-eu", "source=webhook", testUpJobID, testDownJobID} {
		if !strings.Contains(errOut, want) {
			t.Errorf("job approve stderr missing %q:\n%s", want, errOut)
		}
	}

	out, errOut, err = runCLI(t, []string{
		"job", "reject", testGateJobID,
		"--if-match", "rev-2",
		"--idempotency-key", "rej-key-1",
		"--yes",
		"--dry-run",
		"--endpoint", srv.URL,
	}, "")
	if err != nil {
		t.Fatalf("job reject dry-run: %v\nstderr:\n%s", err, errOut)
	}
	if !strings.Contains(out, `"status":"rejected"`) {
		t.Fatalf("job reject stdout = %q", out)
	}
	mu.Lock()
	got := *last
	mu.Unlock()
	if got.path != "/v1/control/approvals/"+testGateAprID+"/reject" || got.query != "dry_run=true" || got.ifMatch != `"rev-2"` || got.idemKey != "rej-key-1" {
		t.Fatalf("unexpected reject call: %+v", got)
	}
}

func TestJobApproveLegacyFallbackAndStateValidation(t *testing.T) {
	isolateEnv(t)
	srv, mu, last := newApprovalGateCLITestServer(t, testLegacyGateJobDoc, false)

	out, errOut, err := runCLI(t, []string{"job", "approve", testGateJobID, "--yes", "--endpoint", srv.URL}, "")
	if err != nil {
		t.Fatalf("legacy job approve: %v\nstderr:\n%s", err, errOut)
	}
	if !strings.Contains(out, `"status":"approved"`) {
		t.Fatalf("legacy stdout = %q", out)
	}
	mu.Lock()
	got := *last
	mu.Unlock()
	if got.path != "/v1/control/approvals/"+testGateAprID+"/approve" {
		t.Fatalf("unexpected legacy POST path: %+v", got)
	}

	// Non-awaiting gate job must be rejected before fetching approvals.
	queuedSrv, _, _ := newApprovalGateCLITestServer(t, `{"id":"`+testGateJobID+`","tenant_id":"prod-eu","kind":"approval_gate","state":"queued"}`, false)
	if _, _, err := runCLI(t, []string{"job", "approve", testGateJobID, "--yes", "--endpoint", queuedSrv.URL}, ""); err == nil || !strings.Contains(err.Error(), "awaiting_approval") {
		t.Fatalf("expected awaiting_approval state error, got %v", err)
	}
}

func TestApprovalGatePartialContextFailureRequiresConfirmation(t *testing.T) {
	isolateEnv(t)
	srv, _, _ := newApprovalGateCLITestServer(t, testGateJobDoc, true)

	// Even with --yes, partial lookup failure prints a warning and requires explicit confirmation.
	_, errOut, err := runCLI(t, []string{"job", "approve", testGateJobID, "--yes", "--endpoint", srv.URL}, "")
	if err == nil || !strings.Contains(err.Error(), "aborted by operator") {
		t.Fatalf("expected abort on partial context warning without confirmation, got err=%v stderr=%s", err, errOut)
	}
	if !strings.Contains(errOut, "warnings:") || !strings.Contains(errOut, "WARNING: approval gate context is incomplete") {
		t.Fatalf("expected warning in stderr, got:\n%s", errOut)
	}

	// Explicit "y\n" proceeds after warning.
	out, _, err := runCLI(t, []string{"job", "approve", testGateJobID, "--yes", "--endpoint", srv.URL}, "y\n")
	if err != nil {
		t.Fatalf("expected confirmation to succeed after warning, got %v", err)
	}
	if !strings.Contains(out, `"status":"approved"`) {
		t.Fatalf("stdout = %q", out)
	}
}
