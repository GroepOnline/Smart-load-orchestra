package controlcmd

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestControlCmdValidationAndErrorPaths(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/control/event-triggers/trg_rev":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"trg_rev","revision":5}`))
		case "/v1/control/webhooks/out/sub_rev":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"sub_rev","revision":6}`))
		case "/v1/control/schedules/sch_rev":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"sch_rev","revision":7}`))
		default:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"title":"Internal Error","status":500}`))
		}
	}))
	defer srv.Close()

	runner := newTestRunner(t, srv)
	var stdout, stderr bytes.Buffer

	// Help and usage paths
	for _, args := range [][]string{{"--help"}, {"list", "--help"}, {"get", "--help"}, {"create", "--help"}, {"update", "--help"}, {"delete", "--help"}} {
		if err := runner.EventTriggerCommand()(context.Background(), args, nil, &stdout, &stderr); err != nil {
			t.Fatalf("event-trigger %v: %v", args, err)
		}
	}
	for _, args := range [][]string{{"--help"}, {"list", "--help"}, {"get", "--help"}, {"create", "--help"}, {"update", "--help"}, {"delete", "--help"}, {"test", "--help"}} {
		if err := runner.WebhookCommand()(context.Background(), args, nil, &stdout, &stderr); err != nil {
			t.Fatalf("webhook %v: %v", args, err)
		}
	}
	if err := runner.ScheduleUpdate(context.Background(), []string{"--help"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("schedule update --help: %v", err)
	}
	if err := runner.JobBatch(context.Background(), []string{"--help"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("job batch --help: %v", err)
	}
	if err := runner.JobRetrySubgraph(context.Background(), []string{"--help"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("job retry-subgraph --help: %v", err)
	}

	// Missing / unknown subcommands & arg validation
	etErrCases := [][]string{
		{},
		{"nope"},
		{"list", "extra"},
		{"list", "--cursor", "  "},
		{"get"},
		{"get", "../bad"},
		{"create", "extra"},
		{"create"},
		{"create", "-f", "-", "--idempotency-key", " "},
		{"update"},
		{"update", "../bad", "-f", "-", "--if-match", "rev-1"},
		{"update", "trg_1"},
		{"update", "trg_1", "-f", "-"},
		{"update", "trg_1", "-f", "-", "--if-match", "   "},
		{"delete"},
		{"delete", "../bad", "--yes"},
		{"delete", "trg_rev", "--dry-run", "--if-match", "rev-99"},
		{"delete", "trg_rev", "--dry-run", "--if-match", "bad-etag"},
	}
	for _, args := range etErrCases {
		if err := runner.EventTriggerCommand()(context.Background(), args, strings.NewReader(`{}`), &stdout, &stderr); err == nil {
			t.Errorf("event-trigger %v: expected error", args)
		}
	}

	whErrCases := [][]string{
		{},
		{"nope"},
		{"--endpoint", srv.URL},
		{"list", "extra"},
		{"list", "--cursor", " "},
		{"get"},
		{"get", "../bad"},
		{"create", "extra"},
		{"create"},
		{"update"},
		{"update", "sub_1"},
		{"update", "sub_1", "-f", "-"},
		{"delete"},
		{"delete", "sub_1"},
		{"delete", "sub_rev", "--dry-run", "--if-match", "rev-99"},
		{"delete", "sub_rev", "--dry-run", "--if-match", "bad"},
		{"test"},
		{"test", "../bad"},
		{"test", "sub_1", "--idempotency-key", " "},
	}
	for _, args := range whErrCases {
		if err := runner.WebhookCommand()(context.Background(), args, strings.NewReader(`{}`), &stdout, &stderr); err == nil {
			t.Errorf("webhook %v: expected error", args)
		}
	}

	// ScheduleUpdate & JobDAG validation errors
	if err := runner.ScheduleUpdate(context.Background(), []string{}, nil, &stdout, &stderr); err == nil {
		t.Error("schedule update missing id: expected error")
	}
	if err := runner.ScheduleUpdate(context.Background(), []string{"sch_1"}, nil, &stdout, &stderr); err == nil {
		t.Error("schedule update missing --file: expected error")
	}
	if err := runner.ScheduleUpdate(context.Background(), []string{"sch_rev", "-f", "-", "--if-match", "bad"}, strings.NewReader(`{}`), &stdout, &stderr); err == nil {
		t.Error("schedule update bad --if-match: expected error")
	}
	if err := runner.JobBatch(context.Background(), []string{"extra"}, nil, &stdout, &stderr); err == nil {
		t.Error("job batch positional arg: expected error")
	}
	if err := runner.JobBatch(context.Background(), []string{"-f", "-", "--expected-dispatch-mode", "bogus"}, strings.NewReader(`{"items":[{}]}`), &stdout, &stderr); err == nil {
		t.Error("job batch invalid dispatch mode: expected error")
	}
	if err := runner.JobRetrySubgraph(context.Background(), []string{}, nil, &stdout, &stderr); err == nil {
		t.Error("job retry-subgraph missing id: expected error")
	}
	if err := runner.JobRetrySubgraph(context.Background(), []string{"job_1", "--expected-dispatch-mode", "bogus"}, nil, &stdout, &stderr); err == nil {
		t.Error("job retry-subgraph invalid dispatch mode: expected error")
	}
}

func TestControlCmdServerErrorsAndHelpers(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"title":"Unavailable","status":503}`))
	}))
	defer srv.Close()

	runner := newTestRunner(t, srv)
	var stdout, stderr bytes.Buffer

	// 503 should include replay hint on generated key
	err := runner.EventTriggerCommand()(context.Background(), []string{"create", "-f", "-"}, strings.NewReader(`{"event_source":"webhook"}`), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "--idempotency-key") {
		t.Fatalf("event-trigger create 503 err = %v, want replay hint", err)
	}
	err = runner.WebhookCommand()(context.Background(), []string{"create", "-f", "-"}, strings.NewReader(`{"endpoint":"https://example.test"}`), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "--idempotency-key") {
		t.Fatalf("webhook create 503 err = %v, want replay hint", err)
	}
	err = runner.JobBatch(context.Background(), []string{"-f", "-"}, strings.NewReader(`{"items":[{}]}`), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "--idempotency-key") {
		t.Fatalf("job batch 503 err = %v, want replay hint", err)
	}
	err = runner.JobRetrySubgraph(context.Background(), []string{"job_1"}, nil, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "--idempotency-key") {
		t.Fatalf("job retry-subgraph 503 err = %v, want replay hint", err)
	}
	if err := runner.EventTriggerCommand()(context.Background(), []string{"list"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("event-trigger list 503: expected error")
	}
	if err := runner.EventTriggerCommand()(context.Background(), []string{"get", "trg_1"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("event-trigger get 503: expected error")
	}
	if err := runner.EventTriggerCommand()(context.Background(), []string{"update", "trg_1", "-f", "-", "--if-match", "rev-1"}, strings.NewReader(`{}`), &stdout, &stderr); err == nil {
		t.Fatal("event-trigger update 503: expected error")
	}
	if err := runner.EventTriggerCommand()(context.Background(), []string{"delete", "trg_1", "--yes", "--if-match", "rev-1"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("event-trigger delete 503: expected error")
	}
	if err := runner.WebhookCommand()(context.Background(), []string{"list"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("webhook list 503: expected error")
	}
	if err := runner.WebhookCommand()(context.Background(), []string{"get", "sub_1"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("webhook get 503: expected error")
	}
	if err := runner.WebhookCommand()(context.Background(), []string{"update", "sub_1", "-f", "-", "--if-match", "rev-1"}, strings.NewReader(`{}`), &stdout, &stderr); err == nil {
		t.Fatal("webhook update 503: expected error")
	}
	if err := runner.WebhookCommand()(context.Background(), []string{"delete", "sub_1", "--yes", "--if-match", "rev-1"}, nil, &stdout, &stderr); err == nil {
		t.Fatal("webhook delete 503: expected error")
	}
	if err := runner.ScheduleUpdate(context.Background(), []string{"sch_1", "-f", "-", "--if-match", "rev-1"}, strings.NewReader(`{}`), &stdout, &stderr); err == nil {
		t.Fatal("schedule update 503: expected error")
	}

	// File reading errors (missing file, invalid JSON)
	badFile := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(badFile, []byte(`{not-json`), 0o600); err != nil {
		t.Fatalf("write bad.json: %v", err)
	}
	if _, err := readJSONPayload(badFile, "test", nil); err == nil || !strings.Contains(err.Error(), "not valid JSON") {
		t.Fatalf("readJSONPayload invalid json = %v", err)
	}
	if _, err := readJSONPayload(filepath.Join(t.TempDir(), "missing.json"), "test", nil); err == nil {
		t.Fatal("readJSONPayload missing file: expected error")
	}
	if err := withCommittedWriteKeyHint(errors.New("write failed"), "k-1", true, false); err == nil || !strings.Contains(err.Error(), "k-1") {
		t.Fatalf("withCommittedWriteKeyHint = %v", err)
	}
}

func TestControlCmdResponseErrorRedactsCredentialsAndTokens(t *testing.T) {
	const (
		envToken    = "env-auth-token-secret-12345"
		customToken = "oauth-cached-token-secret-67890"
		bearerToken = "echoed-bearer-token-54321"
		dpopToken   = "echoed-dpop-proof-11111"
		apiKeyVal   = "echoed-apikey-22222"
		basicAuth   = "Basic dXNlcjpzdXBlcnNlY3JldA=="
		jsonAPIKey  = "json-apikey-99999"
	)
	t.Setenv("CHEF_AUTH_TOKEN", envToken)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(
			`{"detail":"rejected env=` + envToken +
				` oauth=` + customToken +
				` hdr=Bearer ` + bearerToken +
				` proof=DPoP ` + dpopToken +
				` X-Api-Key: ` + apiKeyVal +
				`","authorization":"` + basicAuth +
				`","x-api-key":"` + jsonAPIKey + `"}`,
		))
	}))
	defer srv.Close()

	base := newTestRunner(t, srv)
	runner := NewRunner(base.resolveEndpoint, base.apiDo, WithRedactor(func(s string) string {
		return strings.ReplaceAll(s, customToken, "[REDACTED]")
	}))

	var stdout, stderr bytes.Buffer
	err := runner.EventTriggerCommand()(context.Background(), []string{"list"}, nil, &stdout, &stderr)
	if err == nil {
		t.Fatal("expected error on 401 response")
	}
	msg := err.Error()
	for _, secret := range []string{envToken, customToken, bearerToken, dpopToken, apiKeyVal, basicAuth, jsonAPIKey} {
		if strings.Contains(msg, secret) {
			t.Errorf("error message leaked secret %q: %s", secret, msg)
		}
	}
	if !strings.Contains(msg, "[REDACTED]") {
		t.Errorf("expected [REDACTED] marker in error message, got: %s", msg)
	}
}

func TestControlCmdSuccessBodyRedactsTokensAndJSONHeaders(t *testing.T) {
	const (
		bearerToken = "ok-bearer-token-11111"
		dpopToken   = "ok-dpop-proof-22222"
		basicAuth   = "Basic c2VjcmV0OnBhc3M="
		jsonAPIKey  = "ok-json-apikey-33333"
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(
			`{"note":"Bearer ` + bearerToken + ` DPoP ` + dpopToken +
				`","authorization":"` + basicAuth +
				`","x-api-key":"` + jsonAPIKey + `"}`,
		))
	}))
	defer srv.Close()

	runner := newTestRunner(t, srv)
	var stdout, stderr bytes.Buffer
	if err := runner.EventTriggerCommand()(context.Background(), []string{"list"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("list: %v", err)
	}
	out := stdout.String()
	for _, secret := range []string{bearerToken, dpopToken, basicAuth, jsonAPIKey} {
		if strings.Contains(out, secret) {
			t.Errorf("200 OK output leaked secret %q: %s", secret, out)
		}
	}
	if !strings.Contains(out, "[REDACTED]") {
		t.Errorf("expected [REDACTED] marker in 200 OK output, got: %s", out)
	}
}

func TestRedactSensitiveTokensWithCommasQuotesAndBraces(t *testing.T) {
	t.Parallel()

	jsonBody := `{"x-api-key":"k1,k2,\"q\",{b}","cookie":"session=abc123,def456","detail":"preserve-me"}`
	redactedJSON := redactSensitiveTokens(jsonBody)
	for _, leaked := range []string{"k1", "k2", "abc123", "def456"} {
		if strings.Contains(redactedJSON, leaked) {
			t.Errorf("JSON redaction leaked %q: %s", leaked, redactedJSON)
		}
	}
	if !strings.Contains(redactedJSON, `"detail":"preserve-me"`) {
		t.Errorf("JSON redaction clobbered adjacent field: %s", redactedJSON)
	}

	plainHeaders := "Cookie: session=abc123,def456; path=/\nX-Api-Key: part1,part2\nSafe: keep"
	redactedPlain := redactSensitiveTokens(plainHeaders)
	for _, leaked := range []string{"abc123", "def456", "part1", "part2"} {
		if strings.Contains(redactedPlain, leaked) {
			t.Errorf("plain header redaction leaked %q: %s", leaked, redactedPlain)
		}
	}
	if !strings.Contains(redactedPlain, "Safe: keep") {
		t.Errorf("plain header redaction clobbered next line: %s", redactedPlain)
	}
}

func TestControlCmdResponseErrorTruncatesAtValidUTF8Boundary(t *testing.T) {
	// 511 ASCII bytes + a 4-byte emoji straddling the 512-byte cutoff.
	payload := strings.Repeat("a", 511) + "😀" + strings.Repeat("b", 20)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(payload))
	}))
	defer srv.Close()

	runner := newTestRunner(t, srv)
	var stdout, stderr bytes.Buffer
	err := runner.EventTriggerCommand()(context.Background(), []string{"list"}, nil, &stdout, &stderr)
	if err == nil {
		t.Fatal("expected error on 502 response")
	}
	msg := err.Error()
	if !utf8.ValidString(msg) {
		t.Fatalf("truncated error message is not valid UTF-8: %q", msg)
	}
	if !strings.HasSuffix(msg, "...") {
		t.Fatalf("expected truncated error message to end with ..., got %q", msg)
	}
	if strings.Contains(msg, "😀") {
		t.Fatalf("expected straddling emoji to be excluded from truncated snippet, got %q", msg)
	}
}

func TestResourceIDPathSegmentValidation(t *testing.T) {
	t.Parallel()
	valid := []string{"job..v2", "trg_01", "a.b.c", "..v2", "v2.."}
	for _, id := range valid {
		got, err := resourceID(id, "job id")
		if err != nil {
			t.Errorf("resourceID(%q) unexpected error: %v", id, err)
		}
		if got != id {
			t.Errorf("resourceID(%q) = %q, want %q", id, got, id)
		}
	}
	invalid := []string{"", "   ", ".", "..", "../bad", "a/b", `a\b`, "a?b", "a#b"}
	for _, id := range invalid {
		if _, err := resourceID(id, "job id"); err == nil {
			t.Errorf("resourceID(%q) expected error, got nil", id)
		}
	}
}
