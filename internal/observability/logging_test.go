package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestIsSensitiveKey(t *testing.T) {
	for _, key := range []string{
		"token", "TOKEN", "access_token", "bearerToken", "bearer", "Bearer",
		"secret", "client_secret", "password", "PASSWORD", "passphrase",
		"credential", "authorization", "Authorization", "api_key", "apiKey",
		"api-key", "X.API.Key", "dsn", "sentry_dsn", "private_key", "privateKey",
		"jwt", "jwt_token", "x-jwt", "cookie", "Cookie", "set-cookie",
	} {
		if !IsSensitiveKey(key) {
			t.Errorf("IsSensitiveKey(%q) = false; want true", key)
		}
	}
	for _, key := range []string{
		"method", "path", "status", "trace_id", "duration", "plane",
		"version", "pod", "node", "author", "autonomy", "cook", "jwl",
	} {
		if IsSensitiveKey(key) {
			t.Errorf("IsSensitiveKey(%q) = true; want false", key)
		}
	}
}

func captureLog(t *testing.T, attrs ...slog.Attr) map[string]any {
	t.Helper()
	var buf bytes.Buffer
	logger := NewLogger(slog.LevelDebug, &buf)
	record := slog.NewRecord(time.Now(), slog.LevelInfo, "test", 0)
	record.AddAttrs(attrs...)
	if err := logger.Handler().Handle(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("log output is not JSON: %v\n%s", err, buf.String())
	}
	return entry
}

func TestScrubAttrFlatKeys(t *testing.T) {
	entry := captureLog(t,
		slog.String("access_token", "gho_secret"),
		slog.String("Authorization", "Bearer abc"),
		slog.String("api_key", "key123"),
		slog.String("plain", "visible"),
	)
	for _, key := range []string{"access_token", "Authorization", "api_key"} {
		if got := entry[key]; got != redactedValue {
			t.Errorf("entry[%q] = %v; want %q", key, got, redactedValue)
		}
	}
	if got := entry["plain"]; got != "visible" {
		t.Errorf("entry[plain] = %v; want visible", got)
	}
}

func TestScrubAttrNestedGroups(t *testing.T) {
	entry := captureLog(t, slog.Group("auth",
		slog.String("jwt", "eyJhbGci"),
		slog.Group("inner", slog.String("private-key", "PEM"), slog.Int("port", 8080)),
	))
	auth, ok := entry["auth"].(map[string]any)
	if !ok {
		t.Fatalf("auth group missing: %v", entry)
	}
	if auth["jwt"] != redactedValue {
		t.Errorf("auth.jwt = %v; want %q", auth["jwt"], redactedValue)
	}
	inner, ok := auth["inner"].(map[string]any)
	if !ok {
		t.Fatalf("inner group missing: %v", auth)
	}
	if inner["private-key"] != redactedValue {
		t.Errorf("inner.private-key = %v; want %q", inner["private-key"], redactedValue)
	}
	if inner["port"] != float64(8080) {
		t.Errorf("inner.port = %v; want 8080", inner["port"])
	}
}

func TestScrubAttrSensitiveGroupMembers(t *testing.T) {
	// Any attribute inside a sensitive slog.Group or logger.WithGroup must be
	// redacted even when the leaf attribute's own key is non-sensitive.
	entry := captureLog(t, slog.Group("secret",
		slog.String("value", "raw-secret"),
		slog.Group("inner", slog.String("raw", "nested-secret")),
	))
	group, ok := entry["secret"].(map[string]any)
	if !ok {
		t.Fatalf("group missing: %v", entry)
	}
	if group["value"] != redactedValue {
		t.Errorf("secret.value = %v; want redacted", group["value"])
	}
	inner, ok := group["inner"].(map[string]any)
	if !ok || inner["raw"] != redactedValue {
		t.Errorf("secret.inner.raw = %v; want redacted", group["inner"])
	}

	var buf bytes.Buffer
	logger := NewLogger(slog.LevelInfo, &buf)
	logger.WithGroup("authorization").Info("auth-check", slog.String("header", "Bearer eyJraw"))
	var withGroupEntry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &withGroupEntry); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	authGroup, ok := withGroupEntry["authorization"].(map[string]any)
	if !ok || authGroup["header"] != redactedValue {
		t.Errorf("WithGroup(authorization).header = %v; want redacted", withGroupEntry)
	}
}

type secretStringer struct{ text string }

func (s secretStringer) String() string { return s.text }

type textError struct{ text string }

func (e textError) Error() string { return e.text }

func TestScrubAnyTypedNil(t *testing.T) {
	for _, value := range []any{(*secretStringer)(nil), (*textError)(nil)} {
		if _, changed := scrubAny(value); changed {
			t.Errorf("typed nil %T should not be scrubbed", value)
		}
	}
}

func TestScrubAttrContainersBearerAndImmutability(t *testing.T) {
	headers := http.Header{
		"Authorization": []string{"Bearer eyJheader.secret"},
		"Cookie":        []string{"sid=topsecret"},
		"X-Api-Key":     []string{"sk_live_999"},
		"X-Custom":      []string{"Bearer eyJinline.token", "plain"},
	}
	strSlice := []string{"Bearer eyJslice.tok", "safe"}
	strMap := map[string]string{"bearer": "tok", "note": "Bearer eyJmap.tok"}
	typedSlice := []map[string]any{{"secret": "s1", "ok": "v1"}}
	nestedMap := map[string]any{
		"valuer": logValuer{},
		"err":    errors.New("dial redis://default:s3cr3t@valkey:6379 failed"),
		"str":    secretStringer{text: "Bearer eyJstringer.tok"},
		"safe":   secretStringer{text: "plain-text"},
	}

	entry := captureLog(t,
		slog.Any("headers", headers),
		slog.Any("list", strSlice),
		slog.Any("smap", strMap),
		slog.Any("typed", typedSlice),
		slog.Any("nested", nestedMap),
		slog.Any("nested_hdr_map", map[string]http.Header{"upstream": {"Authorization": {"Bearer eyJnested.hdr"}}}),
		slog.String("bearer", "eyJkeymatch.tok"),
		slog.String("detail", "upstream Bearer eyJvalue.tok rejected"),
		slog.Any("err_top", errors.New("rejected Bearer eyJerr.tok")),
		slog.Any("raw_bytes", []byte("Bearer eyJbytes.tok")),
	)

	// Verify serialized output never contains raw secrets.
	encoded, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{
		"eyJheader.secret", "sid=topsecret", "sk_live_999", "eyJinline.token",
		"eyJslice.tok", "eyJmap.tok", "s1", "s3cr3t", "eyJstringer.tok",
		"eyJnested.hdr", "eyJkeymatch.tok", "eyJvalue.tok", "eyJerr.tok", "eyJbytes.tok",
	} {
		if strings.Contains(string(encoded), secret) {
			t.Errorf("secret %q leaked into scrubbed log:\n%s", secret, string(encoded))
		}
	}

	// Verify caller containers were NOT mutated.
	if headers.Get("Authorization") != "Bearer eyJheader.secret" {
		t.Errorf("caller http.Header mutated: %v", headers)
	}
	if headers["X-Custom"][0] != "Bearer eyJinline.token" {
		t.Errorf("caller http.Header value slice mutated: %v", headers["X-Custom"])
	}
	if strSlice[0] != "Bearer eyJslice.tok" {
		t.Errorf("caller []string mutated: %v", strSlice)
	}
	if strMap["bearer"] != "tok" || strMap["note"] != "Bearer eyJmap.tok" {
		t.Errorf("caller map[string]string mutated: %v", strMap)
	}
	if typedSlice[0]["secret"] != "s1" {
		t.Errorf("caller []map[string]any mutated: %v", typedSlice)
	}

	// Verify key-level and value-level redaction as well as preserved safe fields.
	if got := entry["bearer"]; got != redactedValue {
		t.Errorf("bearer = %v; want %q", got, redactedValue)
	}
	if got := entry["detail"]; got != "upstream Bearer [REDACTED] rejected" {
		t.Errorf("detail = %v", got)
	}
	hdrOut := entry["headers"].(map[string]any)
	customOut := hdrOut["X-Custom"].([]any)
	if customOut[0] != "Bearer [REDACTED]" || customOut[1] != "plain" {
		t.Errorf("headers.X-Custom = %v", customOut)
	}
}

func TestScrubAttrMapValues(t *testing.T) {
	entry := captureLog(t, slog.Any("config", map[string]any{
		"dsn":      "postgres://u:p@h",
		"endpoint": "localhost:4318",
		"nested":   map[string]any{"cookie": "session=1", "ok": 1},
		"list":     []any{map[string]any{"password": "x"}, "y"},
	}))
	cfg, ok := entry["config"].(map[string]any)
	if !ok {
		t.Fatalf("config missing: %v", entry)
	}
	if cfg["dsn"] != redactedValue {
		t.Errorf("config.dsn = %v; want redacted", cfg["dsn"])
	}
	if cfg["endpoint"] != "localhost:4318" {
		t.Errorf("config.endpoint = %v; want untouched", cfg["endpoint"])
	}
	nested := cfg["nested"].(map[string]any)
	if nested["cookie"] != redactedValue || nested["ok"] != float64(1) {
		t.Errorf("nested map = %v", nested)
	}
	list := cfg["list"].([]any)
	if list[0].(map[string]any)["password"] != redactedValue || list[1] != "y" {
		t.Errorf("list = %v", list)
	}
}

func TestScrubAttrStringMap(t *testing.T) {
	entry := captureLog(t, slog.Any("env", map[string]string{
		"CHEF_API_KEY": "k", "HOME": "/home",
	}))
	env := entry["env"].(map[string]any)
	if env["CHEF_API_KEY"] != redactedValue || env["HOME"] != "/home" {
		t.Errorf("string map = %v", env)
	}
}

type logValuer struct{}

func (logValuer) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("refresh_token", "rt"),
		slog.String("scope", "read"),
	)
}

func TestScrubAttrLogValuer(t *testing.T) {
	entry := captureLog(t, slog.Any("oauth", logValuer{}))
	oauth := entry["oauth"].(map[string]any)
	if oauth["refresh_token"] != redactedValue || oauth["scope"] != "read" {
		t.Errorf("log valuer result = %v", oauth)
	}
}

func TestParseLevel(t *testing.T) {
	for raw, want := range map[string]slog.Level{
		"":      slog.LevelInfo,
		"debug": slog.LevelDebug,
		"INFO":  slog.LevelInfo,
		"warn":  slog.LevelWarn,
		"error": slog.LevelError,
	} {
		got, err := ParseLevel(raw)
		if err != nil || got != want {
			t.Errorf("ParseLevel(%q) = %v, %v; want %v, nil", raw, got, err, want)
		}
	}
	if _, err := ParseLevel("bogus"); err == nil {
		t.Error("ParseLevel(bogus) = nil error; want error")
	}
}

func TestLogRequests(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(slog.LevelDebug, &buf)
	handler := LogRequests(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	}))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))
	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("invalid JSON: %v\n%s", err, buf.String())
	}
	if entry["method"] != http.MethodGet || entry["path"] != "/x" || entry["status"] != float64(http.StatusTeapot) {
		t.Errorf("log entry = %v", entry)
	}
	if entry["level"] != "WARN" {
		t.Errorf("level = %v; want WARN for 4xx", entry["level"])
	}
	if _, ok := entry["duration"]; !ok {
		t.Error("duration missing")
	}
}

func TestLogRequestsTraceID(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(slog.LevelDebug, &buf)
	chain := Trace(nil)(LogRequests(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})))
	req := httptest.NewRequest(http.MethodGet, "/boom", nil)
	req.Header.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	chain.ServeHTTP(httptest.NewRecorder(), req)
	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if entry["trace_id"] != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Errorf("trace_id = %v; want propagated trace id", entry["trace_id"])
	}
	if entry["level"] != "ERROR" {
		t.Errorf("level = %v; want ERROR for 5xx", entry["level"])
	}
}

func TestLevelForStatus(t *testing.T) {
	if levelForStatus(http.StatusOK) != slog.LevelInfo ||
		levelForStatus(http.StatusNotFound) != slog.LevelWarn ||
		levelForStatus(http.StatusBadGateway) != slog.LevelError {
		t.Error("levelForStatus boundaries wrong")
	}
}

func TestLogRequestsSanitizesCRLF(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(slog.LevelDebug, &buf)
	handler := LogRequests(logger)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequest(http.MethodGet, "/safe", nil)
	req.Method = "GET\r\nINJECTED"
	req.URL.Path = "/ok\r\nfake=true\n"
	handler.ServeHTTP(httptest.NewRecorder(), req)
	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("invalid JSON: %v\n%s", err, buf.String())
	}
	if entry["method"] != "GETINJECTED" {
		t.Errorf("method = %q; want CR/LF stripped", entry["method"])
	}
	if entry["path"] != "/okfake=true" {
		t.Errorf("path = %q; want CR/LF stripped", entry["path"])
	}
}
