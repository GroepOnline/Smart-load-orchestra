package webhook

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type stubSnapshotTokenSource struct {
	tokens      []string
	idx         atomic.Int32
	invalidated atomic.Int32
	allowRetry  bool
}

func (s *stubSnapshotTokenSource) Token(_ context.Context) (string, error) {
	i := int(s.idx.Load())
	if i >= len(s.tokens) {
		i = len(s.tokens) - 1
	}
	return s.tokens[i], nil
}

func (s *stubSnapshotTokenSource) Invalidate(_ string) bool {
	if !s.allowRetry {
		return false
	}
	s.invalidated.Add(1)
	s.idx.Add(1)
	return true
}

func (s *stubSnapshotTokenSource) Redact(text string) string {
	out := text
	for _, tok := range s.tokens {
		if tok != "" {
			out = strings.ReplaceAll(out, tok, "[redacted]")
		}
	}
	return out
}

type failingSnapshotDoer struct {
	errFn func(req *http.Request) error
}

func (f failingSnapshotDoer) Do(req *http.Request) (*http.Response, error) {
	return nil, f.errFn(req)
}

func TestSnapshotEmitterCustomHeadersAndFileRotation(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	idPath := filepath.Join(dir, "cf-id")
	secretPath := filepath.Join(dir, "cf-secret")
	if err := os.WriteFile(idPath, []byte("cf-id-v1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secretPath, []byte("cf-secret-v1\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	var gotID, gotSecret, gotStatic, gotSig string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotID = r.Header.Get("CF-Access-Client-Id")
		gotSecret = r.Header.Get("CF-Access-Client-Secret")
		gotStatic = r.Header.Get("X-Orchestra-Region")
		gotSig = r.Header.Get("webhook-signature")
		if gotID == "" || gotSecret == "" {
			http.Redirect(w, r, "https://edge.example/login", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(srv.Close)

	emitter, err := NewSnapshotEmitter(SnapshotEmitterConfig{
		Enabled:               true,
		Endpoint:              srv.URL,
		Provider:              "orchestra",
		ScopeKey:              "prod-eu",
		Secrets:               []string{"whsec_dGVzdC1zZWNyZXQtMTIzNDU2Nzg5MDEyMzQ1Njc4OTA="},
		Headers:               map[string]string{"X-Orchestra-Region": "eu-west-1"},
		HeaderFiles:           map[string]string{"CF-Access-Client-Id": idPath, "CF-Access-Client-Secret": secretPath},
		Timeout:               2 * time.Second,
		AllowInsecureLoopback: true,
	})
	if err != nil {
		t.Fatalf("NewSnapshotEmitter: %v", err)
	}

	res, err := emitter.Push(context.Background(), map[string]any{"healthy": true})
	if err != nil || !res.OK || res.StatusCode != http.StatusAccepted {
		t.Fatalf("first Push failed: res=%+v err=%v", res, err)
	}
	if gotID != "cf-id-v1" || gotSecret != "cf-secret-v1" || gotStatic != "eu-west-1" || gotSig == "" {
		t.Fatalf("unexpected headers: id=%q secret=%q static=%q sig=%q", gotID, gotSecret, gotStatic, gotSig)
	}

	// Rotate edge credentials on disk without recreating the emitter.
	if err := os.WriteFile(idPath, []byte("cf-id-v2"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secretPath, []byte("cf-secret-v2"), 0o600); err != nil {
		t.Fatal(err)
	}
	res, err = emitter.Push(context.Background(), map[string]any{"healthy": true})
	if err != nil || !res.OK || res.StatusCode != http.StatusAccepted {
		t.Fatalf("second Push failed: res=%+v err=%v", res, err)
	}
	if gotID != "cf-id-v2" || gotSecret != "cf-secret-v2" {
		t.Fatalf("expected rotated headers, got id=%q secret=%q", gotID, gotSecret)
	}
}

func TestSnapshotEmitterOAuthBearerAnd401Refresh(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		auth := r.Header.Get("Authorization")
		if n == 1 {
			if auth != "Bearer stale-token-1" {
				t.Errorf("attempt 1 Authorization = %q, want Bearer stale-token-1", auth)
			}
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if auth != "Bearer fresh-token-2" {
			t.Errorf("attempt 2 Authorization = %q, want Bearer fresh-token-2", auth)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(srv.Close)

	ts := &stubSnapshotTokenSource{
		tokens:     []string{"stale-token-1", "fresh-token-2"},
		allowRetry: true,
	}
	emitter, err := NewSnapshotEmitter(SnapshotEmitterConfig{
		Enabled:               true,
		Endpoint:              srv.URL,
		Provider:              "orchestra",
		ScopeKey:              "prod-eu",
		Secrets:               []string{"whsec_dGVzdC1zZWNyZXQtMTIzNDU2Nzg5MDEyMzQ1Njc4OTA="},
		TokenSource:           ts,
		Timeout:               2 * time.Second,
		MaxAttempts:           1,
		AllowInsecureLoopback: true,
	})
	if err != nil {
		t.Fatalf("NewSnapshotEmitter: %v", err)
	}

	res, err := emitter.Push(context.Background(), map[string]any{"nodes": 3})
	if err != nil || !res.OK || res.StatusCode != http.StatusAccepted {
		t.Fatalf("Push with 401 refresh failed: res=%+v err=%v", res, err)
	}
	if ts.invalidated.Load() != 1 || calls.Load() != 2 {
		t.Fatalf("expected 1 invalidation and 2 HTTP calls, got invalidated=%d calls=%d", ts.invalidated.Load(), calls.Load())
	}
}

func TestSnapshotEmitterValidationAndSecretRedaction(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name        string
		headers     map[string]string
		headerFiles map[string]string
	}{
		{name: "reserved_authorization", headers: map[string]string{"Authorization": "Bearer x"}},
		{name: "reserved_webhook_signature", headers: map[string]string{"Webhook-Signature": "v1,abc"}},
		{name: "reserved_idempotency_key", headers: map[string]string{"Idempotency-Key": "k1"}},
		{name: "crlf_in_value", headers: map[string]string{"X-Test": "a\r\nb"}},
		{name: "nul_in_value", headers: map[string]string{"X-Test": "a\x00b"}},
		{name: "duplicate_case_insensitive", headers: map[string]string{"X-Foo": "1"}, headerFiles: map[string]string{"x-foo": "/tmp/a"}},
		{name: "path_traversal_header_file", headerFiles: map[string]string{"CF-Access-Client-Secret": "../secret"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := NewSnapshotEmitter(SnapshotEmitterConfig{
				Enabled:               true,
				Endpoint:              "https://status.example/v1/projects/p1/provider-snapshots",
				Provider:              "orchestra",
				ScopeKey:              "prod",
				Secrets:               []string{"whsec_dGVzdC1zZWNyZXQtMTIzNDU2Nzg5MDEyMzQ1Njc4OTA="},
				Headers:               tc.headers,
				HeaderFiles:           tc.headerFiles,
				Timeout:               time.Second,
				AllowInsecureLoopback: false,
			})
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}

	dir := t.TempDir()
	secretPath := filepath.Join(dir, "cf-secret")
	const rawHeaderSecret = "super-secret-cf-token-value"
	const rawBearerToken = "super-secret-oauth-bearer"
	if err := os.WriteFile(secretPath, []byte(rawHeaderSecret), 0o600); err != nil {
		t.Fatal(err)
	}
	ts := &stubSnapshotTokenSource{tokens: []string{rawBearerToken}}
	emitter, err := NewSnapshotEmitter(SnapshotEmitterConfig{
		Enabled:     true,
		Endpoint:    "https://status.example/v1/projects/p1/provider-snapshots",
		Provider:    "orchestra",
		ScopeKey:    "prod",
		Secrets:     []string{"whsec_dGVzdC1zZWNyZXQtMTIzNDU2Nzg5MDEyMzQ1Njc4OTA="},
		HeaderFiles: map[string]string{"CF-Access-Client-Secret": secretPath},
		TokenSource: ts,
		Timeout:     time.Second,
		Client: failingSnapshotDoer{errFn: func(req *http.Request) error {
			return errors.New("transport failed with " + req.Header.Get("CF-Access-Client-Secret") + " and " + req.Header.Get("Authorization"))
		}},
	})
	if err != nil {
		t.Fatalf("NewSnapshotEmitter: %v", err)
	}
	_, err = emitter.Push(context.Background(), map[string]any{"ok": true})
	if err == nil {
		t.Fatal("expected transport error")
	}
	if strings.Contains(err.Error(), rawHeaderSecret) || strings.Contains(err.Error(), rawBearerToken) {
		t.Fatalf("secret leaked in error: %v", err)
	}
	if !strings.Contains(err.Error(), "[redacted]") {
		t.Fatalf("expected [redacted] marker in error: %v", err)
	}
}
