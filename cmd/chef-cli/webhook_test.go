package main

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
		mu       sync.Mutex
		got      captured
		respCode = http.StatusOK
		respBody = `{"delivery_id":"evt_01ARZ3NDEKTSV4RRFFQ69G5FAV","event_type":"webhook.ping","ok":true,"status_code":200,"latency_ms":12,"retryable":false}`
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
		code := respCode
		body := respBody
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = io.WriteString(w, body)
	}))
	defer server.Close()

	// Generated idempotency key
	out, _, err := runCLI(t, []string{"webhook", "test", "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--endpoint", server.URL}, "")
	if err != nil {
		t.Fatalf("webhook test: %v", err)
	}
	if !strings.Contains(out, `"event_type":"webhook.ping"`) {
		t.Fatalf("stdout = %q", out)
	}
	req := lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/webhooks/out/sub_01ARZ3NDEKTSV4RRFFQ69G5FAV/test" || req.key == "" {
		t.Fatalf("unexpected request: %+v", req)
	}
	if !strings.HasPrefix(req.ua, "chefgroep-exec-cli/") {
		t.Fatalf("User-Agent = %q; want chefgroep-exec-cli/*", req.ua)
	}

	// Explicit --idempotency-key and leading --endpoint
	out, _, err = runCLI(t, []string{"webhook", "--endpoint", server.URL, "test", "--idempotency-key", "ping-key-1", "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV"}, "")
	if err != nil {
		t.Fatalf("webhook test explicit key: %v", err)
	}
	if !strings.Contains(out, `"ok":true`) {
		t.Fatalf("stdout = %q", out)
	}
	req = lastReq()
	if req.key != "ping-key-1" {
		t.Fatalf("Idempotency-Key = %q; want ping-key-1", req.key)
	}

	// API error with generated key includes retry hint
	mu.Lock()
	respCode = http.StatusNotFound
	respBody = `{"title":"Not Found","status":404,"detail":"webhook destination not found","code":"ERR_NOT_FOUND"}`
	mu.Unlock()
	_, _, err = runCLI(t, []string{"webhook", "test", "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--endpoint", server.URL}, "")
	if err == nil {
		t.Fatal("expected error on 404")
	}
	if !strings.Contains(err.Error(), "retry safely with --idempotency-key") {
		t.Fatalf("error missing retry hint: %v", err)
	}

	// API error with explicit key omits generated-key retry hint
	_, _, err = runCLI(t, []string{"webhook", "test", "sub_01ARZ3NDEKTSV4RRFFQ69G5FAV", "--endpoint", server.URL, "--idempotency-key", "fixed-key"}, "")
	if err == nil {
		t.Fatal("expected error on 404 with explicit key")
	}
	if strings.Contains(err.Error(), "retry safely with --idempotency-key") {
		t.Fatalf("unexpected retry hint for explicit key: %v", err)
	}
}

func TestWebhookCommandValidationAndHelp(t *testing.T) {
	isolateEnv(t)

	out, _, err := runCLI(t, []string{"webhook", "--help"}, "")
	if err != nil || !strings.Contains(out, "chef-cli webhook test") {
		t.Fatalf("webhook --help: err=%v out=%q", err, out)
	}

	out, _, err = runCLI(t, []string{"webhook", "test", "--help"}, "")
	if err != nil {
		t.Fatalf("webhook test --help: err=%v out=%q", err, out)
	}

	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{name: "missing subcommand", args: []string{"webhook"}, want: `requires subcommand "test"`},
		{name: "unknown subcommand", args: []string{"webhook", "create"}, want: `unknown webhook subcommand "create"`},
		{name: "missing id", args: []string{"webhook", "test"}, want: "requires exactly one webhook destination id"},
		{name: "extra args", args: []string{"webhook", "test", "sub_1", "sub_2"}, want: "requires exactly one webhook destination id"},
		{name: "invalid id", args: []string{"webhook", "test", "sub/bad", "--endpoint", "http://127.0.0.1:8080"}, want: "webhook destination id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := runCLI(t, tc.args, "")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("args=%v: got err=%v; want substring %q", tc.args, err, tc.want)
			}
		})
	}
}
