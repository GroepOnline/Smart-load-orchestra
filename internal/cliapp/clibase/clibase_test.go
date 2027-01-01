package clibase

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("boom") }

type errWriter struct{}

func (errWriter) Write([]byte) (int, error) { return 0, errors.New("write fail") }

func isolateEnv(t *testing.T) {
	t.Helper()
	t.Setenv(EnvControlEndpoint, "")
	t.Setenv(EnvTelemetryEndpoint, "")
	t.Setenv("CHEF_AUTH_TOKEN", "")
	t.Setenv("CHEF_CREDENTIAL_STORE", "file")
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("HOME", t.TempDir())
	t.Setenv("CHEF_CONFIG_FILE", filepath.Join(t.TempDir(), "contexts.json"))
	t.Setenv("CHEF_CONTEXT", "")
}

func TestVersionAndEndpointHelpers(t *testing.T) {
	isolateEnv(t)
	SetVersion("v1.2.3")
	if got := RawVersion(); got != "v1.2.3" {
		t.Fatalf("RawVersion = %q; want v1.2.3", got)
	}
	if got := CLIVersion(); got != "v1.2.3" {
		t.Fatalf("CLIVersion = %q; want v1.2.3", got)
	}
	SetVersion("dev")
	_ = CLIVersion()

	if _, err := ValidateEndpointURL("control", "http://127.0.0.1:8080"); err != nil {
		t.Fatalf("ValidateEndpointURL: %v", err)
	}
	ep, err := ResolveEndpoint("http://127.0.0.1:8080")
	if err != nil || ep != "http://127.0.0.1:8080" {
		t.Fatalf("ResolveEndpoint = (%q, %v)", ep, err)
	}
	urlStr, err := ApplyURL("http://127.0.0.1:8080", "/v1/control/jobs", true)
	if err != nil || urlStr != "http://127.0.0.1:8080/v1/control/jobs?dry_run=true" {
		t.Fatalf("ApplyURL(dryRun) = (%q, %v)", urlStr, err)
	}
	if _, err := ApplyURL("http://127.0.0.1:8080/prefix", "/v1/control/jobs", true); err == nil {
		t.Fatal("ApplyURL with path prefix and dryRun succeeded; want error")
	}
	urlStr, err = ApplyURL("http://127.0.0.1:8080", "/v1/control/jobs", false)
	if err != nil || urlStr != "http://127.0.0.1:8080/v1/control/jobs" {
		t.Fatalf("ApplyURL = (%q, %v)", urlStr, err)
	}
}

func newTestHelperServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		case "/badjson":
			_, _ = w.Write([]byte(`not-json`))
		case "/v1/control/items/abc":
			_, _ = w.Write([]byte(`{"id":"abc"}`))
		case "/v1/telemetry/attempts/att1":
			_, _ = w.Write([]byte(`{"id":"att1"}`))
		case "/big":
			_, _ = w.Write(bytes.Repeat([]byte("a"), MaxResponseBytes+10))
		case "/longerr":
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write(bytes.Repeat([]byte("e"), 600))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("missing"))
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestHTTPClientHelpers(t *testing.T) {
	isolateEnv(t)
	srv := newTestHelperServer(t)

	ctx := context.Background()
	var out bytes.Buffer
	if err := GetPath(ctx, srv.URL, "/ok", &out); err != nil {
		t.Fatalf("GetPath: %v", err)
	}
	if strings.TrimSpace(out.String()) != `{"ok":true}` {
		t.Fatalf("GetPath output = %q", out.String())
	}

	var doc map[string]bool
	if err := GetJSON(ctx, srv.URL, "/ok", &doc); err != nil || !doc["ok"] {
		t.Fatalf("GetJSON = (%v, %v)", doc, err)
	}
	if err := GetJSON(ctx, srv.URL, "/badjson", &doc); err == nil {
		t.Fatal("GetJSON on invalid JSON succeeded; want error")
	}

	// Non-2xx + long error snippet
	if _, err := APIDoRead(ctx, http.MethodPost, srv.URL+"/longerr", "/longerr", []byte(`{}`), http.Header{"X-Test": {"1"}}, true); err == nil || !strings.Contains(err.Error(), "...") {
		t.Fatalf("APIDoRead longerr = %v; want truncated HTTPStatusError", err)
	}

	// Oversized body
	if _, err := GetJSONBody(ctx, srv.URL, "/big"); err == nil {
		t.Fatal("GetJSONBody(/big) succeeded; want ErrResponseTooLarge")
	}

	// ReadBody error
	badRes := &http.Response{Body: io.NopCloser(errReader{})}
	if _, err := ReadBody(badRes); err == nil {
		t.Fatal("ReadBody(errReader) succeeded; want error")
	}

	// Transport error + SanitizedTransportCause
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	_, err := APIDo(cancelCtx, http.MethodGet, srv.URL+"/ok", nil, nil, false)
	if err == nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("APIDo canceled = %v; want context.Canceled", err)
	}
	if got := SanitizedTransportCause(context.DeadlineExceeded); !errors.Is(got, context.DeadlineExceeded) {
		t.Fatalf("SanitizedTransportCause(DeadlineExceeded) = %v", got)
	}
	if got := SanitizedTransportCause(errors.New("other")); got != nil {
		t.Fatalf("SanitizedTransportCause(other) = %v; want nil", got)
	}
}

func TestTelemetryAndIDGetCmdHelpers(t *testing.T) {
	isolateEnv(t)
	srv := newTestHelperServer(t)
	ctx := context.Background()

	// Telemetry 404 annotation
	var out bytes.Buffer
	t.Setenv(EnvControlEndpoint, srv.URL)
	tep, err := ResolveTelemetryEndpoint("")
	if err != nil || !tep.ControlFallback || tep.BaseURL != srv.URL {
		t.Fatalf("ResolveTelemetryEndpoint = (%+v, %v)", tep, err)
	}
	if err := TelemetryGetPath(ctx, tep.BaseURL, tep.ControlFallback, "/missing", &out); err == nil || !strings.Contains(err.Error(), EnvTelemetryEndpoint) {
		t.Fatalf("TelemetryGetPath 404 = %v; want split-plane hint", err)
	}
	if _, err := TelemetryGetJSONBody(ctx, tep.BaseURL, false, "/ok"); err != nil {
		t.Fatalf("TelemetryGetJSONBody: %v", err)
	}

	// IDGetCmd + TelemetryIDGetCmd
	var idOut, idErr bytes.Buffer
	if err := IDGetCmd("item", "/v1/control/items/{id}")(ctx, []string{"abc", "--endpoint", srv.URL}, nil, &idOut, &idErr); err != nil {
		t.Fatalf("IDGetCmd: %v", err)
	}
	if err := IDGetCmd("item", "/v1/control/items/{id}")(ctx, []string{"-h"}, nil, &idOut, &idErr); err != nil {
		t.Fatalf("IDGetCmd -h: %v", err)
	}
	if err := IDGetCmd("item", "/v1/control/items/{id}")(ctx, nil, nil, &idOut, &idErr); err == nil {
		t.Fatal("IDGetCmd missing id succeeded; want error")
	}
	if err := TelemetryIDGetCmd("attempt", "/v1/telemetry/attempts/{id}")(ctx, []string{"att1", "--endpoint", srv.URL}, nil, &idOut, &idErr); err != nil {
		t.Fatalf("TelemetryIDGetCmd: %v", err)
	}
	if err := TelemetryIDGetCmd("attempt", "/v1/telemetry/attempts/{id}")(ctx, []string{"-h"}, nil, &idOut, &idErr); err != nil {
		t.Fatalf("TelemetryIDGetCmd -h: %v", err)
	}
}

func TestArgAndResourceHelpers(t *testing.T) {
	takesVal := func(f string) bool { return f == "--endpoint" }
	if !HasCommandHelpArg([]string{"--endpoint", "http://x", "--help"}, takesVal) {
		t.Fatal("HasCommandHelpArg missed --help")
	}
	if HasCommandHelpArg([]string{"sub", "--help"}, takesVal) {
		t.Fatal("HasCommandHelpArg should stop at positional")
	}
	if !ScanCommandHelpArg([]string{"sub", "--help"}, takesVal, true) {
		t.Fatal("ScanCommandHelpArg(true) missed --help after positional")
	}
	if !HasCommandHelpArg([]string{"help"}, takesVal) {
		t.Fatal("HasCommandHelpArg missed leading help")
	}
	if HasCommandHelpArg([]string{"--", "--help"}, takesVal) {
		t.Fatal("HasCommandHelpArg should stop at --")
	}

	act, rem, ok := ExtractCommandAction([]string{"--endpoint", "http://x", "list", "--json"}, takesVal, func(s string) bool { return s == "list" })
	if !ok || act != "list" || len(rem) != 3 {
		t.Fatalf("ExtractCommandAction = (%q, %v, %v)", act, rem, ok)
	}
	if _, _, ok := ExtractCommandAction([]string{"--", "list"}, takesVal, nil); ok {
		t.Fatal("ExtractCommandAction should stop at --")
	}

	if id, err := ResourceID("abc-1", "id"); err != nil || id != "abc-1" {
		t.Fatalf("ResourceID = (%q, %v)", id, err)
	}
	if _, err := ResourceID("../bad", "id"); err == nil {
		t.Fatal("ResourceID(../bad) succeeded; want error")
	}
	if etag, err := NormalizeIfMatch("rev-42"); err != nil || etag != `"rev-42"` {
		t.Fatalf("NormalizeIfMatch = (%q, %v)", etag, err)
	}
	if _, err := NormalizeIfMatch("bad"); err == nil {
		t.Fatal("NormalizeIfMatch(bad) succeeded; want error")
	}
}

func TestIOAndIdempotencyHelpers(t *testing.T) {
	// ReadInput, WriteBody, WriteJSONLine
	got, err := ReadInput("-", strings.NewReader("hello"))
	if err != nil || string(got) != "hello" {
		t.Fatalf("ReadInput(-) = (%q, %v)", got, err)
	}
	p := filepath.Join(t.TempDir(), "f.txt")
	if err := os.WriteFile(p, []byte("file"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err = ReadInput(p, nil)
	if err != nil || string(got) != "file" {
		t.Fatalf("ReadInput(file) = (%q, %v)", got, err)
	}
	var buf bytes.Buffer
	if err := WriteBody(&buf, nil); err != nil || buf.Len() != 0 {
		t.Fatalf("WriteBody(nil) = %v", err)
	}
	if err := WriteJSONLine(&buf, map[string]int{"a": 1}); err != nil || buf.String() != "{\"a\":1}\n" {
		t.Fatalf("WriteJSONLine = (%q, %v)", buf.String(), err)
	}
	if err := WriteBody(errWriter{}, []byte("x")); err == nil {
		t.Fatal("WriteBody(errWriter) succeeded; want error")
	}

	// Idempotency key + hints
	if k, err := ResolveIdempotencyKey("retry", "j1", false, "my-key", true); err != nil || k != "my-key" {
		t.Fatalf("ResolveIdempotencyKey explicit = (%q, %v)", k, err)
	}
	if _, err := ResolveIdempotencyKey("retry", "j1", false, "bad\nkey", true); err == nil {
		t.Fatal("ResolveIdempotencyKey newline succeeded; want error")
	}
	if k, err := ResolveIdempotencyKey("cancel", "j1", false, "", false); err != nil || !strings.HasPrefix(k, "cli-cancel-") {
		t.Fatalf("ResolveIdempotencyKey cancel = (%q, %v)", k, err)
	}
	if k, err := ResolveIdempotencyKey("approve", "e1", false, "", false); err != nil || !strings.HasPrefix(k, "cli-approve-") {
		t.Fatalf("ResolveIdempotencyKey approve = (%q, %v)", k, err)
	}
	retryErr := WithGeneratedKeyHint(&HTTPStatusError{StatusCode: http.StatusServiceUnavailable, Msg: "503"}, "k1", true, false)
	if !strings.Contains(retryErr.Error(), "k1") {
		t.Fatalf("WithGeneratedKeyHint(503) = %v", retryErr)
	}
	permErr := WithGeneratedKeyHint(&HTTPStatusError{StatusCode: http.StatusBadRequest, Msg: "400"}, "k1", true, false)
	if strings.Contains(permErr.Error(), "k1") {
		t.Fatalf("WithGeneratedKeyHint(400) should not include key: %v", permErr)
	}
	if err := WithCommittedWriteKeyHint(errors.New("write"), "k1", true, false); !strings.Contains(err.Error(), "k1") {
		t.Fatalf("WithCommittedWriteKeyHint = %v", err)
	}
}
