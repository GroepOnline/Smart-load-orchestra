package cliapp

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestWebhookTestCommand(t *testing.T) {
	isolateEnv(t)
	type captured struct {
		method string
		path   string
		key    string
		ua     string
	}
	var (
		mu         sync.Mutex
		got        captured
		statusCode = http.StatusOK
		respBody   = `{"delivery_id":"evt_01PING","event_type":"webhook.ping","ok":true,"status_code":200,"latency_ms":12,"retryable":false}`
	)
	lastReq := func() captured {
		mu.Lock()
		defer mu.Unlock()
		return got
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = captured{
			method: r.Method,
			path:   r.URL.Path,
			key:    r.Header.Get("Idempotency-Key"),
			ua:     r.Header.Get("User-Agent"),
		}
		sc := statusCode
		body := respBody
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(sc)
		_, _ = io.WriteString(w, body)
	}))
	defer server.Close()

	// Generated Idempotency-Key
	out, _, err := runCLI(t, []string{"webhook", "test", "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("webhook test: %v", err)
	}
	if !strings.Contains(out, `"event_type":"webhook.ping"`) || !strings.Contains(out, `"ok":true`) {
		t.Fatalf("unexpected stdout: %q", out)
	}
	req := lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/webhooks/out/sub_01ARZ3NDEKTSV4RRFFQ69G5FAV/test" {
		t.Fatalf("unexpected request: %+v", req)
	}
	if req.key == "" {
		t.Fatal("expected generated Idempotency-Key header")
	}
	if !strings.HasPrefix(req.ua, "chefgroep-exec-cli/") {
		t.Fatalf("User-Agent = %q; want chefgroep-exec-cli/*", req.ua)
	}

	// Explicit --idempotency-key and leading --endpoint
	out, _, err = runCLI(t, []string{"webhook", "--endpoint", server.URL, "test", "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--idempotency-key", "custom-key-42"}, "")
	if err != nil {
		t.Fatalf("webhook test explicit key: %v", err)
	}
	if !strings.Contains(out, `"delivery_id":"evt_01PING"`) {
		t.Fatalf("unexpected stdout: %q", out)
	}
	if req := lastReq(); req.key != "custom-key-42" {
		t.Fatalf("Idempotency-Key = %q; want custom-key-42", req.key)
	}

	// 4xx API error exits non-zero without replay hint
	mu.Lock()
	statusCode = http.StatusNotFound
	respBody = `{"title":"Not Found","status":404,"code":"ERR_NOT_FOUND"}`
	mu.Unlock()
	_, _, err = runCLI(t, []string{"webhook", "test", "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--endpoint", server.URL}, "")
	if err == nil {
		t.Fatal("expected error on 404 response")
	}
	if !strings.Contains(err.Error(), "404") || strings.Contains(err.Error(), "--idempotency-key") {
		t.Fatalf("expected 404 without replay hint in error, got: %v", err)
	}

	// 5xx API error exits non-zero with replay hint for generated key
	mu.Lock()
	statusCode = http.StatusServiceUnavailable
	respBody = `{"title":"Service Unavailable","status":503,"code":"ERR_SERVICE_UNAVAILABLE"}`
	mu.Unlock()
	_, _, err = runCLI(t, []string{"webhook", "test", "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--endpoint", server.URL}, "")
	if err == nil {
		t.Fatal("expected error on 503 response")
	}
	if !strings.Contains(err.Error(), "503") || !strings.Contains(err.Error(), "--idempotency-key") {
		t.Fatalf("expected 503 and replay hint in error, got: %v", err)
	}
}

func TestWebhookCommandValidationAndHelp(t *testing.T) {
	isolateEnv(t)

	for _, helpArgs := range [][]string{
		{"webhook", "--help"},
		{"webhook", "--endpoint", "http://example.invalid", "--help"},
		{"webhook", "--endpoint", "http://example.invalid", "-h"},
		{"webhook", "--endpoint", "http://example.invalid", "help"},
	} {
		out, _, err := runCLI(t, helpArgs, "")
		if err != nil {
			t.Fatalf("%v: %v", helpArgs, err)
		}
		if !strings.Contains(out, "chef-cli webhook test <id>") {
			t.Fatalf("unexpected help output for %v: %q", helpArgs, out)
		}
		if !strings.Contains(out, "\n") || strings.Contains(out, `\n`) {
			t.Fatalf("expected real newlines without literal \\n in help output for %v: %q", helpArgs, out)
		}
	}

	if _, _, err := runCLI(t, []string{"webhook", "test", "--help"}, ""); err != nil {
		t.Fatalf("webhook test --help: %v", err)
	}

	for _, args := range [][]string{
		{"webhook"},
		{"webhook", "create"},
		{"webhook", "test"},
		{"webhook", "test", "sub_1", "sub_2"},
	} {
		if _, _, err := runCLI(t, args, ""); err == nil {
			t.Fatalf("expected error for args %v", args)
		}
	}
}

func TestWebhookListGetPreviewCommands(t *testing.T) {
	isolateEnv(t)
	var lastMethod, lastPath, lastBody string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		lastMethod = r.Method
		lastPath = r.URL.RequestURI()
		lastBody = string(raw)
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/webhooks/out":
			_, _ = io.WriteString(w, `{"items":[{"id":"sub_01ARZ3NDEKTSV4RRFFQ69G5FAV","endpoint":"https://hooks.example.test/linear","event_types":["job.failed"],"connector":{"kind":"linear"},"revision":2}]}`)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/webhooks/out/sub_01ARZ3NDEKTSV4RRFFQ69G5FAV":
			_, _ = io.WriteString(w, `{"id":"sub_01ARZ3NDEKTSV4RRFFQ69G5FAV","endpoint":"https://hooks.example.test/linear","revision":2}`)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/webhooks/out/sub_01ARZ3NDEKTSV4RRFFQ69G5FAV/preview":
			_, _ = io.WriteString(w, `{"webhook_id":"sub_01ARZ3NDEKTSV4RRFFQ69G5FAV","connector_kind":"linear","event_type_matched":true,"rendered_payload":{"connector":"linear"}}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	// list --table
	out, _, err := runCLI(t, []string{"webhook", "list", "--table", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("webhook list --table: %v", err)
	}
	if !strings.Contains(out, "CONNECTOR") || !strings.Contains(out, "linear") || !strings.Contains(out, "rev-2") {
		t.Fatalf("unexpected webhook list table:\n%s", out)
	}

	// get
	out, _, err = runCLI(t, []string{"webhook", "get", "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--endpoint", server.URL}, "")
	if err != nil || !strings.Contains(out, "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV") {
		t.Fatalf("webhook get: err=%v out=%q", err, out)
	}

	// preview with --file -
	out, _, err = runCLI(t, []string{"webhook", "preview", "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--file", "-", "--endpoint", server.URL}, `{"id":"evt_1","type":"job.failed","data":{"job_id":"job_1"}}`)
	if err != nil {
		t.Fatalf("webhook preview: %v", err)
	}
	if lastMethod != http.MethodPost || lastPath != "/v1/control/webhooks/out/sub_01ARZ3NDEKTSV4RRFFQ69G5FAV/preview" || !strings.Contains(lastBody, `"event_type":"job.failed"`) {
		t.Fatalf("unexpected preview request: %s %s body=%s", lastMethod, lastPath, lastBody)
	}
	if !strings.Contains(out, `"connector_kind":"linear"`) {
		t.Fatalf("unexpected preview output: %q", out)
	}
}
