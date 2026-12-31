package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
)

type dispatchRecorder struct {
	requests       []recordedRequest
	policyRequests int
	status         int
	body           string
	controlMode    string
}

type recordedRequest struct {
	Method string
	Path   string
	Query  string
	Header http.Header
	Body   []byte
}

func newDispatchServer(t *testing.T, rec *dispatchRecorder) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/v1/control/policy") {
			rec.policyRequests++
			mode := rec.controlMode
			if mode == "" {
				mode = "shadow"
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"dispatch_mode":"` + mode + `"}`))
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}
		rec.requests = append(rec.requests, recordedRequest{
			Method: r.Method,
			Path:   r.URL.Path,
			Query:  r.URL.RawQuery,
			Header: r.Header.Clone(),
			Body:   body,
		})
		w.WriteHeader(rec.status)
		_, _ = w.Write([]byte(rec.body))
	}))
}

func TestDispatchDryRunSelected(t *testing.T) {
	policy := canaryPolicyPath(t, "live", 100)
	rec := &dispatchRecorder{status: http.StatusOK, body: `{"ok":true}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	t.Setenv(bridgecontrol.EnvAuthToken, "sekret-token-123")

	inID := deliveryWithBucket(t, 100, true)
	code, out, _ := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy, "--endpoint", server.URL,
		"--repo", testRepo, "--labels", "ci", "--delivery-id", inID,
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
		"--workflow", "ChefStatus CI", "--job", "test-build",
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d out=%q", code, out)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("expected 1 request, got %d", len(rec.requests))
	}
	req := rec.requests[0]
	if req.Method != http.MethodPost {
		t.Fatalf("method = %s", req.Method)
	}
	if !strings.Contains(req.Query, "dry_run=true") {
		t.Fatalf("query = %q missing dry_run=true", req.Query)
	}
	if got := req.Header.Get("User-Agent"); !strings.HasPrefix(got, "chefgroep-exec-bridge/") {
		t.Fatalf("User-Agent = %q", got)
	}
	if got := req.Header.Get("Idempotency-Key"); got != inID {
		t.Fatalf("Idempotency-Key = %q; want %q", got, inID)
	}
	if got := req.Header.Get("Authorization"); got != "Bearer sekret-token-123" {
		t.Fatalf("Authorization = %q", got)
	}
	if got := req.Header.Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q", got)
	}
	var body bridgecontrol.DispatchBody
	if err := json.Unmarshal(req.Body, &body); err != nil {
		t.Fatalf("request body not JSON: %v", err)
	}
	if body.Kind != bridgecontrol.DispatchKind || body.Repo != testRepo || body.DeliveryID != inID || body.Decision.Mode != "live" {
		t.Fatalf("dispatch body = %+v", body)
	}
	if body.HeadSHA != testHeadSHA || body.CurrentHeadSHA != testHeadSHA {
		t.Fatalf("dispatch body missing freshness evidence: %+v", body)
	}
	if body.Workflow != "ChefStatus CI" || body.JobName != "test-build" {
		t.Fatalf("dispatch body missing job identity evidence: %+v", body)
	}

	var report bridgecontrol.DispatchReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("report not JSON: %v\n%s", err, out)
	}
	if !report.Dispatched || report.HTTPStatus != 200 || report.DryRun != true || report.IdempotencyKey != inID {
		t.Fatalf("report = %+v", report)
	}
}

func TestDispatchDryRunUsesStableWorkflowIdentityWithoutDeliveryID(t *testing.T) {
	policy := canaryPolicyPath(t, "live", 100)
	rec := &dispatchRecorder{status: http.StatusOK, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", `,"current_head_sha":"`+testHeadSHA+`"`))

	code, out, _ := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy, "--endpoint", server.URL, "--payload", payload,
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d out=%q", code, out)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("expected 1 request, got %d", len(rec.requests))
	}
	want := "github-workflow-job:org/repo:123:456:2"
	if got := rec.requests[0].Header.Get("Idempotency-Key"); got != want {
		t.Fatalf("Idempotency-Key=%q want %q", got, want)
	}
	var report bridgecontrol.DispatchReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.IdempotencyKey != want {
		t.Fatalf("report idempotency=%q want %q", report.IdempotencyKey, want)
	}
}

func TestDispatchDryRunEndpointQueryMerge(t *testing.T) {
	t.Setenv(bridgecontrol.EnvAuthToken, "")
	policy := canaryPolicyPath(t, "live", 100)
	rec := &dispatchRecorder{status: http.StatusAccepted, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()

	code, _, _ := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy,
		"--endpoint", server.URL + "/v1/control/jobs?existing=1",
		"--repo", testRepo, "--labels", "ci", "--delivery-id", "q-1",
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("requests = %d", len(rec.requests))
	}
	q := rec.requests[0].Query
	if !strings.Contains(q, "dry_run=true") || !strings.Contains(q, "existing=1") {
		t.Fatalf("query = %q", q)
	}
	if got := rec.requests[0].Header.Get("Authorization"); got != "" {
		t.Fatalf("unexpected Authorization header %q", got)
	}
}

func TestDispatchDryRunEnvEndpoint(t *testing.T) {
	policy := canaryPolicyPath(t, "live", 100)
	rec := &dispatchRecorder{status: http.StatusOK, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	t.Setenv(bridgecontrol.EnvControlEndpoint, server.URL)
	t.Setenv(bridgecontrol.EnvAuthToken, "")

	code, _, _ := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy,
		"--repo", testRepo, "--labels", "ci", "--delivery-id", "env-1",
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("requests = %d", len(rec.requests))
	}
}

func TestDispatchDryRunGating(t *testing.T) {
	for _, tt := range []struct {
		name    string
		mode    string
		percent int
		inSlice bool
		wantReq bool
	}{
		{"live matched", "live", 0, true, true},
		{"canary in slice", "canary", 50, true, true},
		{"canary out slice", "canary", 50, false, false},
		{"canary zero percent", "canary", 0, true, false},
		{"canary full percent", "canary", 100, false, true},
		{"shadow in slice", "shadow", 50, true, false},
		{"shadow out slice", "shadow", 50, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			policy := canaryPolicyPath(t, tt.mode, tt.percent)
			rec := &dispatchRecorder{status: http.StatusOK, body: `{}`}
			server := newDispatchServer(t, rec)
			defer server.Close()
			delivery := "gate-delivery"
			if tt.percent > 0 && tt.percent < 100 {
				delivery = deliveryWithBucket(t, tt.percent, tt.inSlice)
			}
			code, out, _ := invoke(t, []string{
				"dispatch-dryrun", "--policy", policy, "--endpoint", server.URL,
				"--repo", testRepo, "--labels", "ci", "--delivery-id", delivery,
				"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
			}, nil)
			if code != 0 {
				t.Fatalf("code=%d out=%q", code, out)
			}
			if got := len(rec.requests) > 0; got != tt.wantReq {
				t.Fatalf("requests sent = %v; want %v", got, tt.wantReq)
			}
			var report bridgecontrol.DispatchReport
			if err := json.Unmarshal([]byte(out), &report); err != nil {
				t.Fatalf("report not JSON: %v", err)
			}
			if report.Dispatched != tt.wantReq || !report.DryRun {
				t.Fatalf("report = %+v", report)
			}
			if !tt.wantReq && report.DispatchReason == "" {
				t.Fatalf("missing dispatch_reason in %+v", report)
			}
		})
	}
}

func TestDispatchDryRunUnmatched(t *testing.T) {
	policy := canaryPolicyPath(t, "live", 100)
	rec := &dispatchRecorder{status: http.StatusOK, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()

	code, out, _ := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy, "--endpoint", server.URL,
		"--repo", "other/repo", "--delivery-id", "u-1",
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	if len(rec.requests) != 0 {
		t.Fatal("unmatched delivery must not dispatch")
	}
	var report bridgecontrol.DispatchReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.Dispatched || report.DispatchReason != "no_selector_match" {
		t.Fatalf("report = %+v", report)
	}
}

func TestDispatchDryRunHTTPError(t *testing.T) {
	policy := canaryPolicyPath(t, "live", 100)
	token := "super-secret-token"
	rec := &dispatchRecorder{status: http.StatusInternalServerError, body: `{"error":"upstream echoed ` + token + `"}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	t.Setenv(bridgecontrol.EnvAuthToken, token)

	code, out, errb := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy, "--endpoint", server.URL,
		"--repo", testRepo, "--labels", "ci", "--delivery-id", "err-1",
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, nil)
	if code == 0 {
		t.Fatal("expected non-zero exit on HTTP 500")
	}
	if strings.Contains(out, token) || strings.Contains(errb, token) {
		t.Fatalf("token leaked: stdout=%q stderr=%q", out, errb)
	}
	var report bridgecontrol.DispatchReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("report not JSON: %v", err)
	}
	if report.HTTPStatus != 500 || !strings.Contains(report.ResponseBody, "[redacted]") {
		t.Fatalf("report = %+v", report)
	}
}

func TestDispatchDryRunTruncatedResponse(t *testing.T) {
	policy := canaryPolicyPath(t, "live", 100)
	big := strings.Repeat("x", bridgecontrol.MaxResponseBodyBytes+100)
	rec := &dispatchRecorder{status: http.StatusOK, body: big}
	server := newDispatchServer(t, rec)
	defer server.Close()

	code, out, _ := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy, "--endpoint", server.URL,
		"--repo", testRepo, "--labels", "ci", "--delivery-id", "big-1",
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	var report bridgecontrol.DispatchReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if !report.ResponseTruncated || len(report.ResponseBody) != bridgecontrol.MaxResponseBodyBytes {
		t.Fatalf("truncation flags wrong: truncated=%v len=%d", report.ResponseTruncated, len(report.ResponseBody))
	}
}

func TestDispatchDryRunTransportError(t *testing.T) {
	policy := canaryPolicyPath(t, "live", 100)
	token := "leak-check-token"
	t.Setenv(bridgecontrol.EnvAuthToken, token)

	// Port 1 is reserved and refuses connections.
	code, _, errb := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy, "--endpoint", "http://127.0.0.1:1",
		"--repo", testRepo, "--labels", "ci", "--delivery-id", "net-1", "--timeout", "2s",
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, nil)
	if code == 0 {
		t.Fatal("expected transport failure")
	}
	if strings.Contains(errb, token) {
		t.Fatalf("token leaked into stderr: %q", errb)
	}
}

func TestDispatchDryRunBadInputs(t *testing.T) {
	t.Setenv(bridgecontrol.EnvControlEndpoint, "")
	t.Setenv(bridgecontrol.EnvAuthToken, "")
	policy := canaryPolicyPath(t, "live", 100)
	for _, tt := range []struct {
		name string
		args []string
	}{
		{"no policy", []string{"dispatch-dryrun", "--endpoint", "http://x", "--repo", testRepo, "--delivery-id", "d"}},
		{"no endpoint", []string{"dispatch-dryrun", "--policy", policy, "--repo", testRepo, "--delivery-id", "d"}},
		{"bad scheme", []string{"dispatch-dryrun", "--policy", policy, "--endpoint", "ftp://x", "--repo", testRepo, "--delivery-id", "d"}},
		{"no host", []string{"dispatch-dryrun", "--policy", policy, "--endpoint", "http://", "--repo", testRepo, "--delivery-id", "d"}},
		{"unparseable url", []string{"dispatch-dryrun", "--policy", policy, "--endpoint", "http://[::1", "--repo", testRepo, "--delivery-id", "d"}},
		{"missing delivery", []string{"dispatch-dryrun", "--policy", policy, "--endpoint", "http://x", "--repo", testRepo}},
		{"extra arg", []string{"dispatch-dryrun", "--policy", policy, "--endpoint", "http://x", "--repo", testRepo, "--delivery-id", "d", "zzz"}},
		{"bad flag", []string{"dispatch-dryrun", "--bogus"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			code, _, _ := invoke(t, tt.args, nil)
			if code == 0 {
				t.Fatal("expected failure")
			}
		})
	}
}

func TestDispatchSkipReason(t *testing.T) {
	if got := bridgecontrol.DispatchSkipReason(bridgepolicy.RouteDecision{Reason: "canary_bucket_skipped"}, bridgepolicy.ModeCanary); got != "canary_bucket_skipped" {
		t.Fatalf("got %q", got)
	}
	if got := bridgecontrol.DispatchSkipReason(bridgepolicy.RouteDecision{Selected: true, Reason: "shadow_observe_selected"}, bridgepolicy.ModeShadow); got != "shadow_mode" {
		t.Fatalf("got %q", got)
	}
}

func TestRedact(t *testing.T) {
	if bridgecontrol.Redact("a b c", "") != "a b c" {
		t.Fatal("empty token must not alter text")
	}
	if got := bridgecontrol.Redact("token=abc123 end", "abc123"); got != "token=[redacted] end" {
		t.Fatalf("got %q", got)
	}
	for _, tt := range []struct {
		name string
		in   string
		want string
	}{
		{"http error form", `Post "https://user:secret@endpoint.example/v1/dispatch": dial tcp`, `Post "https://[redacted]@endpoint.example/v1/dispatch": dial tcp`},
		{"bare userinfo", "https://user:secret@host/path", "https://[redacted]@host/path"},
		{"no userinfo untouched", "https://endpoint.example/v1/dispatch", "https://endpoint.example/v1/dispatch"},
		{"token-only userinfo", "https://token@endpoint.example", "https://[redacted]@endpoint.example"},
		{"userinfo without password", "http://user@host/x", "http://[redacted]@host/x"},
		{"empty token still scrubs", "https://u:p@host", "https://[redacted]@host"},
	} {
		if got := bridgecontrol.Redact(tt.in, ""); got != tt.want {
			t.Errorf("%s: got %q want %q", tt.name, got, tt.want)
		}
		if got := bridgecontrol.RedactUserInfo(tt.in); got != tt.want {
			t.Errorf("%s (redactUserInfo): got %q want %q", tt.name, got, tt.want)
		}
	}
}

func TestSplitLabels(t *testing.T) {
	got := bridgepolicy.SplitLabels(" ci, build ,,test ")
	if len(got) != 3 || got[0] != "ci" || got[1] != "build" || got[2] != "test" {
		t.Fatalf("got %v", got)
	}
	if bridgepolicy.SplitLabels("") != nil {
		t.Fatal("empty input should yield nil")
	}
}

func TestDispatchURL(t *testing.T) {
	for _, tt := range []struct {
		in   string
		want string
	}{
		{"http://h:1/jobs", "http://h:1/jobs?dry_run=true"},
		{"http://h:1/jobs?a=1", "http://h:1/jobs?a=1&dry_run=true"},
		{"https://h:1/jobs?dry_run=false", "https://h:1/jobs?dry_run=true"},
	} {
		got, err := bridgecontrol.ControlEndpointURL(tt.in, true)
		if err != nil || got != tt.want {
			t.Fatalf("ControlEndpointURL(%q, true) = %q, %v; want %q", tt.in, got, err, tt.want)
		}
	}
	for _, bad := range []string{"", "ftp://x", "http://", "://nope", "not a url"} {
		if _, err := bridgecontrol.ControlEndpointURL(bad, true); err == nil {
			t.Fatalf("ControlEndpointURL(%q, true) unexpectedly succeeded", bad)
		}
	}
}

func TestWebhookJobUnmarshal(t *testing.T) {
	for _, tt := range []struct {
		name string
		json string
		want bridgepolicy.WebhookJob
	}{
		{"canonical", `{"repo":"a/b","labels":["x","y"],"delivery_id":"d","workflow":"CI","job":"test-build"}`, bridgepolicy.WebhookJob{Repo: "a/b", Labels: []string{"x", "y"}, DeliveryID: "d", Workflow: "CI", JobName: "test-build"}},
		{"github shape", `{"repository":{"full_name":"a/b"},"deliveryId":"d2","workflow_job":{"workflow_name":"ChefStatus CI","name":"migration-postgres-18","labels":["x"]}}`, bridgepolicy.WebhookJob{Repo: "a/b", Labels: []string{"x"}, DeliveryID: "d2", Workflow: "ChefStatus CI", JobName: "migration-postgres-18"}},
		{"repo object", `{"repo":{"full_name":"a/b"},"delivery_id":"d3"}`, bridgepolicy.WebhookJob{Repo: "a/b", DeliveryID: "d3"}},
		{"labels string", `{"repo":"a/b","labels":"solo","delivery_id":"d4"}`, bridgepolicy.WebhookJob{Repo: "a/b", Labels: []string{"solo"}, DeliveryID: "d4"}},
		{"labels null", `{"repo":"a/b","labels":null,"delivery_id":"d5"}`, bridgepolicy.WebhookJob{Repo: "a/b", DeliveryID: "d5"}},
		{"empty", `{}`, bridgepolicy.WebhookJob{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var j bridgepolicy.WebhookJob
			if err := json.Unmarshal([]byte(tt.json), &j); err != nil {
				t.Fatal(err)
			}
			if j.Repo != tt.want.Repo || j.DeliveryID != tt.want.DeliveryID || j.Workflow != tt.want.Workflow || j.JobName != tt.want.JobName {
				t.Fatalf("got %+v want %+v", j, tt.want)
			}
			if len(j.Labels) != len(tt.want.Labels) {
				t.Fatalf("labels = %v want %v", j.Labels, tt.want.Labels)
			}
			for i := range j.Labels {
				if j.Labels[i] != tt.want.Labels[i] {
					t.Fatalf("labels = %v want %v", j.Labels, tt.want.Labels)
				}
			}
		})
	}
}
