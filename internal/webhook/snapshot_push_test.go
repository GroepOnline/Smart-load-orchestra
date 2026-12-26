package webhook

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"
)

func writeSnapshotSecretFile(t *testing.T, dir, name, seed string) (string, string) {
	t.Helper()
	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte(seed))
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(secret+"\n"), 0o600); err != nil {
		t.Fatalf("write secret file: %v", err)
	}
	return path, secret
}

func instantSleep(_ context.Context, _ time.Duration) error { return nil }

func TestSnapshotPushEmitterDisabledByDefault(t *testing.T) {
	emitter, err := NewSnapshotPushEmitter(nil, SnapshotPushOptions{})
	if err != nil {
		t.Fatalf("NewSnapshotPushEmitter(nil): %v", err)
	}
	if emitter.Enabled() {
		t.Fatal("expected nil config emitter to be disabled")
	}
	res, err := emitter.PushSnapshot(context.Background(), map[string]any{"runners": []any{}})
	if err != nil || res.Attempts != 0 {
		t.Fatalf("expected no-op push, got res=%+v err=%v", res, err)
	}

	emitter2, err := NewSnapshotPushEmitter(&SnapshotPushConfig{Enabled: false}, SnapshotPushOptions{})
	if err != nil {
		t.Fatalf("NewSnapshotPushEmitter(disabled): %v", err)
	}
	if emitter2.Enabled() {
		t.Fatal("expected disabled config emitter to be disabled")
	}
}

func TestSnapshotPushEmitterSignedDeliveryAndMonotonicSequence(t *testing.T) {
	dir := t.TempDir()
	secretFile, secret := writeSnapshotSecretFile(t, dir, "primary.secret", "orchestra-primary-secret-32bytes!")
	fixedNow := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	verifier, err := NewSigner([]string{secret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}

	var received []ProviderSnapshotEnvelope
	var lastUserAgent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/projects/chefgroep-status/provider-snapshots" {
			t.Errorf("unexpected path: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		lastUserAgent = r.Header.Get("User-Agent")
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := verifier.Verify(body, r.Header, fixedNow); err != nil {
			t.Errorf("signature verify failed: %v", err)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var env ProviderSnapshotEnvelope
		if err := json.Unmarshal(body, &env); err != nil {
			t.Errorf("unmarshal envelope: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		received = append(received, env)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":true}`))
	}))
	defer srv.Close()

	emitter, err := NewSnapshotPushEmitter(&SnapshotPushConfig{
		Enabled:          true,
		Endpoint:         srv.URL + "/v1/projects/chefgroep-status/provider-snapshots",
		Provider:         "orchestra",
		ScopeKey:         "cluster-eu",
		SecretFiles:      []string{secretFile},
		FreshnessSeconds: 120,
		Timeout:          2 * time.Second,
		MaxAttempts:      3,
		AllowLoopback:    true,
		Version:          "1.0.0",
	}, SnapshotPushOptions{
		Now:   func() time.Time { return fixedNow },
		Sleep: instantSleep,
	})
	if err != nil {
		t.Fatalf("NewSnapshotPushEmitter: %v", err)
	}

	snapshot := map[string]any{
		"runners": []map[string]any{
			{"id": "sys_01", "registration_state": "online", "busy": false},
		},
	}
	res1, err := emitter.PushSnapshot(context.Background(), snapshot)
	if err != nil || !res1.OK || res1.StatusCode != http.StatusAccepted {
		t.Fatalf("first push failed: res=%+v err=%v", res1, err)
	}
	res2, err := emitter.PushSnapshot(context.Background(), snapshot)
	if err != nil || !res2.OK || res2.StatusCode != http.StatusAccepted {
		t.Fatalf("second push failed: res=%+v err=%v", res2, err)
	}

	if len(received) != 2 {
		t.Fatalf("expected 2 envelopes, got %d", len(received))
	}
	if received[0].Provider != "orchestra" || received[0].ScopeKey != "cluster-eu" {
		t.Fatalf("unexpected envelope metadata: %+v", received[0])
	}
	if received[1].SequenceID <= received[0].SequenceID {
		t.Fatalf("expected strictly monotonic sequence_id, got %d then %d", received[0].SequenceID, received[1].SequenceID)
	}
	if !strings.HasPrefix(lastUserAgent, "chefgroep-exec-snapshot-push/") {
		t.Fatalf("expected ChefGroep User-Agent, got %q", lastUserAgent)
	}
}

func TestSnapshotPushEmitterDualSecretRotation(t *testing.T) {
	dir := t.TempDir()
	f1, _ := writeSnapshotSecretFile(t, dir, "old.secret", "orchestra-old-secret-0123456789!!")
	f2, newSecret := writeSnapshotSecretFile(t, dir, "new.secret", "orchestra-new-secret-9876543210!!")
	fixedNow := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

	newVerifier, err := NewSigner([]string{newSecret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}

	var sigHeader string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sigHeader = r.Header.Get(standardwebhooks.HeaderWebhookSignature)
		if err := newVerifier.Verify(body, r.Header, fixedNow); err != nil {
			t.Errorf("verify with rotated secret failed: %v", err)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	emitter, err := NewSnapshotPushEmitter(&SnapshotPushConfig{
		Enabled:       true,
		Endpoint:      srv.URL + "/v1/projects/chefgroep-status/provider-snapshots",
		SecretFiles:   []string{f1, f2},
		AllowLoopback: true,
	}, SnapshotPushOptions{
		Now:   func() time.Time { return fixedNow },
		Sleep: instantSleep,
	})
	if err != nil {
		t.Fatalf("NewSnapshotPushEmitter: %v", err)
	}

	res, err := emitter.PushSnapshot(context.Background(), map[string]any{"runners": []any{}})
	if err != nil || !res.OK {
		t.Fatalf("dual-secret push failed: res=%+v err=%v", res, err)
	}
	if len(strings.Fields(sigHeader)) != 2 {
		t.Fatalf("expected 2 space-delimited signatures, got %q", sigHeader)
	}
}

func TestSnapshotPushEmitterRetryAndReplayAndNilGuards(t *testing.T) {
	dir := t.TempDir()
	secretFile, _ := writeSnapshotSecretFile(t, dir, "push.secret", "orchestra-retry-secret-012345678!")

	t.Run("retries transient 503 and succeeds", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if attempts.Add(1) < 3 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusAccepted)
		}))
		defer srv.Close()

		emitter, err := NewSnapshotPushEmitter(&SnapshotPushConfig{
			Enabled:       true,
			Endpoint:      srv.URL + "/v1/projects/chefgroep-status/provider-snapshots",
			SecretFiles:   []string{secretFile},
			MaxAttempts:   3,
			AllowLoopback: true,
		}, SnapshotPushOptions{Sleep: instantSleep})
		if err != nil {
			t.Fatalf("NewSnapshotPushEmitter: %v", err)
		}
		res, err := emitter.PushSnapshot(context.Background(), map[string]any{"runners": []any{}})
		if err != nil || !res.OK || res.Attempts != 3 {
			t.Fatalf("expected success on attempt 3, got res=%+v err=%v", res, err)
		}
	})

	t.Run("does not retry HTTP 409 replay rejection", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			attempts.Add(1)
			w.WriteHeader(http.StatusConflict)
		}))
		defer srv.Close()

		emitter, err := NewSnapshotPushEmitter(&SnapshotPushConfig{
			Enabled:       true,
			Endpoint:      srv.URL + "/v1/projects/chefgroep-status/provider-snapshots",
			SecretFiles:   []string{secretFile},
			MaxAttempts:   3,
			AllowLoopback: true,
		}, SnapshotPushOptions{Sleep: instantSleep})
		if err != nil {
			t.Fatalf("NewSnapshotPushEmitter: %v", err)
		}
		res, err := emitter.PushSnapshot(context.Background(), map[string]any{"runners": []any{}})
		if err == nil || res.OK || res.StatusCode != http.StatusConflict || attempts.Load() != 1 {
			t.Fatalf("expected 409 failure with 1 attempt, got res=%+v err=%v attempts=%d", res, err, attempts.Load())
		}
	})

	t.Run("refuses nil snapshot without HTTP call", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusAccepted)
		}))
		defer srv.Close()

		emitter, err := NewSnapshotPushEmitter(&SnapshotPushConfig{
			Enabled:       true,
			Endpoint:      srv.URL + "/v1/projects/chefgroep-status/provider-snapshots",
			SecretFiles:   []string{secretFile},
			AllowLoopback: true,
		}, SnapshotPushOptions{Sleep: instantSleep})
		if err != nil {
			t.Fatalf("NewSnapshotPushEmitter: %v", err)
		}
		if _, err := emitter.PushSnapshot(context.Background(), nil); err == nil {
			t.Fatal("expected error for nil snapshot")
		}
		if hits.Load() != 0 {
			t.Fatalf("expected 0 HTTP requests for nil snapshot, got %d", hits.Load())
		}
	})

	t.Run("validates endpoint, secret files, and freshness bounds", func(t *testing.T) {
		if _, err := NewSnapshotPushEmitter(&SnapshotPushConfig{
			Enabled:     true,
			Endpoint:    "http://status.example.com/v1/projects/p/provider-snapshots",
			SecretFiles: []string{secretFile},
		}, SnapshotPushOptions{}); err == nil {
			t.Fatal("expected non-HTTPS endpoint to be rejected")
		}
		if _, err := NewSnapshotPushEmitter(&SnapshotPushConfig{
			Enabled:  true,
			Endpoint: "https://status.example.com/v1/projects/p/provider-snapshots",
		}, SnapshotPushOptions{}); err == nil {
			t.Fatal("expected missing secret files to be rejected")
		}
		if _, err := NewSnapshotPushEmitter(&SnapshotPushConfig{
			Enabled:          true,
			Endpoint:         "https://status.example.com/v1/projects/p/provider-snapshots",
			SecretFiles:      []string{secretFile},
			FreshnessSeconds: 86401,
		}, SnapshotPushOptions{}); err == nil {
			t.Fatal("expected out-of-range freshness_seconds to be rejected")
		}
	})
}
