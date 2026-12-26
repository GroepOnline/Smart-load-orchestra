package webhook

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testSigningSecret(seed string) string {
	return "whsec_" + base64.StdEncoding.EncodeToString([]byte(seed))
}

func TestSnapshotEmitterDisabledByDefault(t *testing.T) {
	emitter, err := NewSnapshotEmitter(SnapshotEmitterConfig{})
	if err != nil {
		t.Fatalf("unexpected error for disabled emitter: %v", err)
	}
	if emitter.Enabled() {
		t.Fatalf("expected emitter to be disabled by default")
	}

	called := false
	res, err := emitter.PushFromCollector(context.Background(), func(context.Context) (any, error) {
		called = true
		return map[string]any{"runners": []any{}}, nil
	})
	if err != nil {
		t.Fatalf("expected nil error for disabled push, got %v", err)
	}
	if !res.Skipped {
		t.Fatalf("expected Skipped=true for disabled emitter")
	}
	if called {
		t.Fatalf("collector must not be invoked when emitter is disabled")
	}
}

func TestSnapshotEmitterSignedPushRotationAndReplay(t *testing.T) {
	secretCurrent := testSigningSecret("orchestra-current-secret-32bytes")
	secretNext := testSigningSecret("orchestra-rotated-secret-32bytes")

	dir := t.TempDir()
	currentPath := filepath.Join(dir, "current.key")
	nextPath := filepath.Join(dir, "next.key")
	if err := os.WriteFile(currentPath, []byte(secretCurrent+"\n"), 0o600); err != nil {
		t.Fatalf("write current key: %v", err)
	}
	if err := os.WriteFile(nextPath, []byte(secretNext+"\n"), 0o600); err != nil {
		t.Fatalf("write next key: %v", err)
	}

	verifierNextOnly, err := NewSigner([]string{secretNext})
	if err != nil {
		t.Fatalf("new verifier: %v", err)
	}

	fixedNow := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	var lastSeq atomic.Int64
	var receivedCount atomic.Int32
	var forceReplay atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedCount.Add(1)
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.Header.Get("Content-Type") != "application/json" {
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		// Receiver only has the rotated next secret, proving dual-signing rotation works.
		if err := verifierNextOnly.Verify(body, r.Header, fixedNow); err != nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var env SnapshotEnvelope
		if err := json.Unmarshal(body, &env); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if env.Provider != "orchestra" || env.ScopeKey != "cluster-eu" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if forceReplay.Load() || env.SequenceID <= lastSeq.Load() {
			w.WriteHeader(http.StatusConflict)
			return
		}
		lastSeq.Store(env.SequenceID)
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":true}`))
	}))
	defer srv.Close()

	emitter, err := NewSnapshotEmitter(SnapshotEmitterConfig{
		Enabled:               true,
		Endpoint:              srv.URL + "/v1/projects/chefgroep-status/provider-snapshots",
		Provider:              "orchestra",
		ScopeKey:              "cluster-eu",
		SecretFiles:           []string{currentPath, nextPath},
		FreshnessSeconds:      60,
		Timeout:               2 * time.Second,
		MaxAttempts:           3,
		RetryPolicy:           RetryPolicy{InitialBackoff: time.Millisecond, MaxBackoff: 5 * time.Millisecond, MaxRetryAfter: 10 * time.Millisecond},
		AllowInsecureLoopback: true,
		Now:                   func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("new emitter: %v", err)
	}

	snap := map[string]any{
		"runners": []map[string]any{
			{"id": "sys_01", "status": "online", "busy": false, "labels": []string{"linux", "arm64"}},
		},
	}

	res1, err := emitter.Push(context.Background(), snap)
	if err != nil {
		t.Fatalf("first push failed: %v", err)
	}
	if !res1.OK || res1.StatusCode != http.StatusAccepted || res1.Attempts != 1 {
		t.Fatalf("unexpected first push result: %+v", res1)
	}

	// Second push at identical clock instant must still emit strictly higher sequence_id.
	res2, err := emitter.Push(context.Background(), snap)
	if err != nil {
		t.Fatalf("second push failed: %v", err)
	}
	if !res2.OK || res2.SequenceID <= res1.SequenceID {
		t.Fatalf("expected strictly monotonic sequence_id: first=%d second=%d", res1.SequenceID, res2.SequenceID)
	}

	// HTTP 409 replay rejection must NOT be retried.
	forceReplay.Store(true)
	beforeReplay := receivedCount.Load()
	res3, err := emitter.Push(context.Background(), snap)
	if !errors.Is(err, ErrSnapshotPushRejected) {
		t.Fatalf("expected ErrSnapshotPushRejected on 409, got %v", err)
	}
	if res3.StatusCode != http.StatusConflict || res3.Attempts != 1 {
		t.Fatalf("expected single attempt on 409 conflict, got %+v", res3)
	}
	if receivedCount.Load()-beforeReplay != 1 {
		t.Fatalf("expected no retries on 409")
	}
}

func TestSnapshotEmitterRetriesTransient503AndSkipsOnCollectorFailure(t *testing.T) {
	secret := testSigningSecret("orchestra-retry-secret-32bytes!!")
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	emitter, err := NewSnapshotEmitter(SnapshotEmitterConfig{
		Enabled:               true,
		Endpoint:              srv.URL + "/v1/projects/proj-1/provider-snapshots",
		Provider:              "orchestra",
		ScopeKey:              "default",
		Secrets:               []string{secret},
		Timeout:               2 * time.Second,
		MaxAttempts:           3,
		RetryPolicy:           RetryPolicy{InitialBackoff: time.Millisecond, MaxBackoff: 2 * time.Millisecond, MaxRetryAfter: 5 * time.Millisecond},
		AllowInsecureLoopback: true,
	})
	if err != nil {
		t.Fatalf("new emitter: %v", err)
	}

	// Collector error must not push anything.
	errCollect := errors.New("valkey unavailable")
	res, err := emitter.PushFromCollector(context.Background(), func(context.Context) (any, error) {
		return nil, errCollect
	})
	if !errors.Is(err, errCollect) || res.OK || attempts.Load() != 0 {
		t.Fatalf("collector failure must skip push: res=%+v err=%v attempts=%d", res, err, attempts.Load())
	}

	// Transient 503s recover on attempt 3 with HTTP 202.
	res, err = emitter.Push(context.Background(), map[string]any{"runners": []any{}})
	if err != nil || !res.OK || res.StatusCode != http.StatusAccepted || res.Attempts != 3 {
		t.Fatalf("expected 3rd attempt to succeed with 202, got res=%+v err=%v", res, err)
	}
}

func TestSnapshotEmitterValidationRejectsInvalidConfig(t *testing.T) {
	cases := []struct {
		name string
		cfg  SnapshotEmitterConfig
	}{
		{
			name: "insecure non-loopback endpoint",
			cfg: SnapshotEmitterConfig{
				Enabled:  true,
				Endpoint: "http://status.example.com/v1/projects/p/provider-snapshots",
				Provider: "orchestra",
				ScopeKey: "default",
				Secrets:  []string{testSigningSecret("0123456789abcdef0123456789abcdef")},
				Timeout:  time.Second,
			},
		},
		{
			name: "missing secret source",
			cfg: SnapshotEmitterConfig{
				Enabled:  true,
				Endpoint: "https://status.example.com/v1/projects/p/provider-snapshots",
				Provider: "orchestra",
				ScopeKey: "default",
				Timeout:  time.Second,
			},
		},
		{
			name: "non-positive timeout",
			cfg: SnapshotEmitterConfig{
				Enabled:  true,
				Endpoint: "https://status.example.com/v1/projects/p/provider-snapshots",
				Provider: "orchestra",
				ScopeKey: "default",
				Secrets:  []string{testSigningSecret("0123456789abcdef0123456789abcdef")},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewSnapshotEmitter(tc.cfg); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestSnapshotEmitterRejectsTypedNilSnapshots(t *testing.T) {
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	emitter, err := NewSnapshotEmitter(SnapshotEmitterConfig{
		Enabled:               true,
		Endpoint:              srv.URL + "/v1/projects/proj-1/provider-snapshots",
		Provider:              "orchestra",
		ScopeKey:              "default",
		Secrets:               []string{testSigningSecret("typed-nil-secret-32bytes!!!!!!!!")},
		Timeout:               2 * time.Second,
		AllowInsecureLoopback: true,
	})
	if err != nil {
		t.Fatalf("new emitter: %v", err)
	}

	var nilPtr *struct{ Name string }
	var nilSlice []string
	var nilMap map[string]any
	for _, payload := range []any{nilPtr, nilSlice, nilMap} {
		if _, err := emitter.Push(context.Background(), payload); !errors.Is(err, ErrNilSnapshot) {
			t.Fatalf("expected ErrNilSnapshot for %T, got %v", payload, err)
		}
		if _, err := emitter.PushFromCollector(context.Background(), func(context.Context) (any, error) {
			return payload, nil
		}); !errors.Is(err, ErrNilSnapshot) {
			t.Fatalf("expected ErrNilSnapshot from collector for %T, got %v", payload, err)
		}
	}
	if requests.Load() != 0 {
		t.Fatalf("typed-nil snapshots must not trigger HTTP requests, got %d", requests.Load())
	}
}

func TestSnapshotEmitterSerializesConcurrentPushesAndRetries(t *testing.T) {
	var mu sync.Mutex
	var receivedSeqs []int64
	var firstFailed atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var env SnapshotEnvelope
		if err := json.Unmarshal(body, &env); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if !firstFailed.Swap(true) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		mu.Lock()
		receivedSeqs = append(receivedSeqs, env.SequenceID)
		mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	emitter, err := NewSnapshotEmitter(SnapshotEmitterConfig{
		Enabled:               true,
		Endpoint:              srv.URL + "/v1/projects/proj-1/provider-snapshots",
		Provider:              "orchestra",
		ScopeKey:              "default",
		Secrets:               []string{testSigningSecret("concurrent-order-secret-32bytes!")},
		Timeout:               2 * time.Second,
		MaxAttempts:           3,
		RetryPolicy:           RetryPolicy{InitialBackoff: 5 * time.Millisecond, MaxBackoff: 10 * time.Millisecond, MaxRetryAfter: 20 * time.Millisecond},
		AllowInsecureLoopback: true,
	})
	if err != nil {
		t.Fatalf("new emitter: %v", err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, pushErr := emitter.Push(context.Background(), map[string]any{"idx": idx})
			if pushErr != nil {
				errs <- pushErr
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for pushErr := range errs {
		t.Fatalf("concurrent push failed: %v", pushErr)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(receivedSeqs) != 4 {
		t.Fatalf("expected 4 accepted pushes, got %d", len(receivedSeqs))
	}
	for i := 1; i < len(receivedSeqs); i++ {
		if receivedSeqs[i] <= receivedSeqs[i-1] {
			t.Fatalf("expected strictly increasing sequence_ids at server, got %v", receivedSeqs)
		}
	}
}

func TestSnapshotEmitterTrimsEndpointWhitespace(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	emitter, err := NewSnapshotEmitter(SnapshotEmitterConfig{
		Enabled:               true,
		Endpoint:              "  " + srv.URL + "/v1/projects/proj-1/provider-snapshots\n",
		Provider:              "orchestra",
		ScopeKey:              "default",
		Secrets:               []string{testSigningSecret("trim-endpoint-secret-32bytes!!!!")},
		Timeout:               2 * time.Second,
		AllowInsecureLoopback: true,
	})
	if err != nil {
		t.Fatalf("new emitter with padded endpoint: %v", err)
	}

	res, err := emitter.Push(context.Background(), map[string]any{"runners": []any{}})
	if err != nil || !res.OK || res.StatusCode != http.StatusAccepted || hits.Load() != 1 {
		t.Fatalf("expected trimmed endpoint push to succeed with 202, got res=%+v err=%v hits=%d", res, err, hits.Load())
	}
}

func TestSnapshotEmitterPushRespectsContextWhileWaitingForLock(t *testing.T) {
	inFlight := make(chan struct{})
	release := make(chan struct{})
	var requests atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			close(inFlight)
			<-release
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	emitter, err := NewSnapshotEmitter(SnapshotEmitterConfig{
		Enabled:               true,
		Endpoint:              srv.URL + "/v1/projects/proj-1/provider-snapshots",
		Provider:              "orchestra",
		ScopeKey:              "default",
		Secrets:               []string{testSigningSecret("ctx-wait-lock-secret-32bytes!!!!")},
		Timeout:               2 * time.Second,
		AllowInsecureLoopback: true,
	})
	if err != nil {
		t.Fatalf("new emitter: %v", err)
	}

	firstDone := make(chan error, 1)
	go func() {
		_, pushErr := emitter.Push(context.Background(), map[string]any{"idx": 1})
		firstDone <- pushErr
	}()

	<-inFlight

	shortCtx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()

	start := time.Now()
	res, err := emitter.Push(shortCtx, map[string]any{"idx": 2})
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(res.Err, context.DeadlineExceeded) {
		close(release)
		t.Fatalf("expected context.DeadlineExceeded while waiting for push gate, got res=%+v err=%v", res, err)
	}
	if elapsed > 500*time.Millisecond {
		close(release)
		t.Fatalf("expected second push to abort promptly on context deadline, took %v", elapsed)
	}

	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("first push failed: %v", err)
	}
	if requests.Load() != 1 {
		t.Fatalf("canceled waiting push must not send HTTP request, got %d requests", requests.Load())
	}
}
