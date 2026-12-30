package authstore

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestAuthRevocationLuaInvariants(t *testing.T) {
	scripts := []*redisstore.Script{
		scriptRevokeSubject,
		scriptUnrevokeSubject,
		scriptRevokeJTI,
	}
	redisCallRef := regexp.MustCompile(`\bredis\s*(?:\.\s*p?call\b|\[)`)
	redisCallKeyArg := regexp.MustCompile(`\bredis\s*\.\s*p?call\s*\(\s*(?:'[^']*'|"[^"]*")\s*,\s*([^,)]*)`)
	declaredKeyRef := regexp.MustCompile(`^KEYS\[[^\]]+\]$`)

	for _, s := range scripts {
		if strings.Contains(s.Src, "redis.call('TIME'") || strings.Contains(s.Src, `redis.call("TIME"`) || strings.Contains(s.Src, "redis.time") {
			t.Errorf("%s: wall-clock TIME read forbidden", s.Name)
		}
		if strings.Contains(s.Src, "math.random") {
			t.Errorf("%s: math.random forbidden", s.Name)
		}
		if strings.Contains(s.Src, "PUBLISH") || strings.Contains(s.Src, "SUBSCRIBE") {
			t.Errorf("%s: pub/sub commands forbidden", s.Name)
		}
		var code strings.Builder
		for line := range strings.SplitSeq(s.Src, "\n") {
			if !strings.HasPrefix(strings.TrimSpace(line), "--") {
				code.WriteString(line + "\n")
			}
		}
		body := code.String()
		calls := len(redisCallRef.FindAllStringIndex(body, -1))
		matches := redisCallKeyArg.FindAllStringSubmatch(body, -1)
		if len(matches) != calls {
			t.Errorf("%s: unparsed redis.call shape (%d != %d)", s.Name, len(matches), calls)
		}
		for _, m := range matches {
			arg := strings.TrimSpace(m[1])
			if strings.Contains(arg, "..") || !declaredKeyRef.MatchString(arg) {
				t.Errorf("%s: undeclared key arg %q", s.Name, arg)
			}
		}
	}

	if err := redisstore.AssertSameSlot([]string{
		RevocationEpochKey,
		RevocationSubjectsKey,
		RevocationResumedKey,
		RevocationJTIsKey,
		RevocationSubjectsExpKey,
		RevocationResumedExpKey,
		RevocationJTIsExpKey,
		RevocationChangesKey,
		WebhookReplayKey("msg_test_1"),
		WebhookReplayKey("msg_test_2"),
	}); err != nil {
		t.Fatalf("revocation keys not in same slot: %v", err)
	}
}

func TestValkeyRevocationCrossReplicaMirrorSyncAndRestartHydration(t *testing.T) {
	now := time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	fakeValkey := newFakeRevocationValkey(t, nowFn)
	writePin := redisstore.Pin{Local: 1, Replicas: 0, Timeout: time.Second}
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:      fakeValkey,
		WritePin:   writePin,
		MaxEntries: 128,
		Timeout:    time.Second,
		Now:        nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}

	controlDenylist := auth.NewRevocationDenylist(128, nowFn)
	nodeDenylist := auth.NewRevocationDenylist(128, nowFn)
	nodeMetrics := auth.NewRevocationMetrics()
	nodeSyncer, err := auth.NewRevocationSyncer(auth.RevocationSyncConfig{
		Store:          store,
		Denylist:       nodeDenylist,
		SyncInterval:   15 * time.Millisecond,
		StaleThreshold: time.Second,
		Metrics:        nodeMetrics,
		Now:            nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := nodeSyncer.Hydrate(context.Background()); err != nil {
		t.Fatalf("node Hydrate: %v", err)
	}
	nodeSyncer.Start(context.Background())
	t.Cleanup(func() { _ = nodeSyncer.Close() })

	privKey, nodeVerifier := newTestJWTKeyAndVerifier(t, nodeDenylist, nowFn)
	tok := signTestJWT(t, privKey, "acct_cross_replica", "jti_1", "sid_1", now)

	if _, err := nodeVerifier.Verify(context.Background(), tok, "acct_cross_replica"); err != nil {
		t.Fatalf("initial node Verify: %v", err)
	}

	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("cross-replica-secret-32-bytes!!!"))
	wh, err := auth.NewLifecycleWebhookHandler(auth.LifecycleWebhookConfig{
		Secrets:       []string{secret},
		Denylist:      controlDenylist,
		Store:         store,
		RevocationTTL: 10 * time.Minute,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"event_type":"account.suspended","event_id":"ev_1","subject_id":"acct_cross_replica"}`)
	req := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/auth-lifecycle", bytes.NewReader(body))
	req.Header = signSLOStandardWebhook(t, "msg_cross_1", now.Unix(), body, secret)
	rec := httptest.NewRecorder()
	wh.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("webhook status = %d; want 200: %s", rec.Code, rec.Body.String())
	}
	if !fakeValkey.lastPin.Required() || fakeValkey.lastPin.Local != 1 {
		t.Fatalf("expected WAITAOF pin on revocation write, got %+v", fakeValkey.lastPin)
	}

	deadline := time.Now().Add(time.Second)
	for {
		_, verifyErr := nodeVerifier.Verify(context.Background(), tok, "acct_cross_replica")
		if errors.Is(verifyErr, auth.ErrTokenRevoked) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node plane did not reject revoked token within sync window; last err=%v", verifyErr)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Offline JWT verification uses local mirror even during a Valkey outage.
	fakeValkey.mu.Lock()
	fakeValkey.failRead = errors.New("valkey down")
	fakeValkey.mu.Unlock()
	if _, err := nodeVerifier.Verify(context.Background(), tok, "acct_cross_replica"); !errors.Is(err, auth.ErrTokenRevoked) {
		t.Fatalf("expected offline JWT verify to use local mirror during Valkey outage, got %v", err)
	}
	fakeValkey.mu.Lock()
	fakeValkey.failRead = nil
	fakeValkey.mu.Unlock()

	// Pod restart hydrates active revocations before accepting traffic.
	restartedDenylist := auth.NewRevocationDenylist(128, nowFn)
	restartedSyncer, err := auth.NewRevocationSyncer(auth.RevocationSyncConfig{
		Store:          store,
		Denylist:       restartedDenylist,
		SyncInterval:   time.Second,
		StaleThreshold: 5 * time.Second,
		Now:            nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := restartedSyncer.Hydrate(context.Background()); err != nil {
		t.Fatalf("restarted Hydrate: %v", err)
	}
	if !restartedDenylist.IsRevoked("acct_cross_replica", "") {
		t.Fatal("restarted pod did not preserve active subject revocation from Valkey")
	}
}

func TestValkeyWebhookReplayDeduplicationAndOutage503(t *testing.T) {
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	fakeValkey := newFakeRevocationValkey(t, nowFn)
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:    fakeValkey,
		WritePin: redisstore.Pin{Local: 1, Timeout: time.Second},
		Timeout:  time.Second,
		Now:      nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}

	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("replica-replay-secret-32-bytes!!"))
	metricsA := auth.NewRevocationMetrics()
	replicaA, err := auth.NewLifecycleWebhookHandler(auth.LifecycleWebhookConfig{
		Secrets:       []string{secret},
		Denylist:      auth.NewRevocationDenylist(128, nowFn),
		Store:         store,
		Metrics:       metricsA,
		RevocationTTL: 10 * time.Minute,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	replicaB, err := auth.NewLifecycleWebhookHandler(auth.LifecycleWebhookConfig{
		Secrets:       []string{secret},
		Denylist:      auth.NewRevocationDenylist(128, nowFn),
		Store:         store,
		RevocationTTL: 10 * time.Minute,
		Now:           nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}

	body := []byte(`{"event_type":"session.revoked","event_id":"ev_dup","session_id":"sid_dup"}`)
	hdr := signSLOStandardWebhook(t, "msg_shared_replay_1", now.Unix(), body, secret)

	reqA := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/auth-lifecycle", bytes.NewReader(body))
	reqA.Header = hdr.Clone()
	recA := httptest.NewRecorder()
	replicaA.ServeHTTP(recA, reqA)
	if recA.Code != http.StatusOK {
		t.Fatalf("replica A status = %d; want 200", recA.Code)
	}

	reqB := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/auth-lifecycle", bytes.NewReader(body))
	reqB.Header = hdr.Clone()
	recB := httptest.NewRecorder()
	replicaB.ServeHTTP(recB, reqB)
	if recB.Code != http.StatusUnauthorized {
		t.Fatalf("replica B duplicate status = %d; want 401", recB.Code)
	}

	fakeValkey.mu.Lock()
	fakeValkey.failRun = errors.New("valkey write outage")
	fakeValkey.mu.Unlock()

	outageBody := []byte(`{"event_type":"account.suspended","event_id":"ev_outage","subject_id":"acct_outage"}`)
	outageHdr := signSLOStandardWebhook(t, "msg_outage_retry", now.Unix(), outageBody, secret)
	reqFail := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/auth-lifecycle", bytes.NewReader(outageBody))
	reqFail.Header = outageHdr.Clone()
	recFail := httptest.NewRecorder()
	replicaA.ServeHTTP(recFail, reqFail)
	if recFail.Code != http.StatusServiceUnavailable {
		t.Fatalf("outage status = %d; want 503", recFail.Code)
	}

	var prom strings.Builder
	metricsA.WritePrometheus(context.Background(), &prom)
	if !strings.Contains(prom.String(), "chef_orchestrator_revocation_webhook_store_errors_total 1") {
		t.Fatalf("expected webhook store error metric = 1, got:\n%s", prom.String())
	}

	fakeValkey.mu.Lock()
	fakeValkey.failRun = nil
	fakeValkey.mu.Unlock()

	reqRetry := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/auth-lifecycle", bytes.NewReader(outageBody))
	reqRetry.Header = outageHdr.Clone()
	recRetry := httptest.NewRecorder()
	replicaA.ServeHTTP(recRetry, reqRetry)
	if recRetry.Code != http.StatusOK {
		t.Fatalf("retry after recovery status = %d; want 200: %s", recRetry.Code, recRetry.Body.String())
	}
}

func TestValkeyRevocationOutOfOrderOrderingAndTTLExpiry(t *testing.T) {
	now := time.Date(2026, 7, 1, 14, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	fakeValkey := newFakeRevocationValkey(t, nowFn)
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:    fakeValkey,
		WritePin: redisstore.Pin{Local: 1, Timeout: time.Second},
		Timeout:  time.Second,
		Now:      nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	t100 := now.Add(-10 * time.Second)
	t200 := now.Add(-5 * time.Second)
	t300 := now

	if _, ok, _, err := store.UnrevokeSubjectAt(ctx, "acct_order", 5*time.Minute, t200); err != nil || !ok {
		t.Fatalf("UnrevokeSubjectAt(t200): ok=%v err=%v", ok, err)
	}
	revoked, ok, _, err := store.RevokeSubjectAt(ctx, "acct_order", 5*time.Minute, t100)
	if err != nil || !ok || revoked {
		t.Fatalf("stale RevokeSubjectAt(t100): revoked=%v ok=%v err=%v; want revoked=false ok=true", revoked, ok, err)
	}
	revoked, ok, _, err = store.RevokeSubjectAt(ctx, "acct_order", 2*time.Minute, t300)
	if err != nil || !ok || !revoked {
		t.Fatalf("newer RevokeSubjectAt(t300): revoked=%v ok=%v err=%v; want revoked=true ok=true", revoked, ok, err)
	}
	cleared, ok, _, err := store.UnrevokeSubjectAt(ctx, "acct_order", 5*time.Minute, t200)
	if err != nil || !ok || cleared {
		t.Fatalf("stale UnrevokeSubjectAt(t200): cleared=%v ok=%v err=%v; want cleared=false ok=true", cleared, ok, err)
	}

	snap, err := store.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if _, exists := snap.Subjects["acct_order"]; !exists {
		t.Fatal("expected acct_order to remain revoked in snapshot")
	}

	now = now.Add(3 * time.Minute)
	snapExpired, err := store.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after expiry: %v", err)
	}
	if _, exists := snapExpired.Subjects["acct_order"]; exists {
		t.Fatal("expected expired acct_order to be pruned from snapshot")
	}
}

func TestRevocationSyncerStalenessMetricsAndCleanShutdown(t *testing.T) {
	now := time.Date(2026, 7, 1, 16, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}

	fakeValkey := newFakeRevocationValkey(t, nowFn)
	store, err := NewValkeyRevocationStore(ValkeyRevocationConfig{
		Slots:    fakeValkey,
		WritePin: redisstore.Pin{Local: 1, Timeout: time.Second},
		Timeout:  time.Second,
		Now:      nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	metrics := auth.NewRevocationMetrics()
	syncer, err := auth.NewRevocationSyncer(auth.RevocationSyncConfig{
		Store:          store,
		Denylist:       auth.NewRevocationDenylist(64, nowFn),
		SyncInterval:   20 * time.Millisecond,
		StaleThreshold: 5 * time.Second,
		Metrics:        metrics,
		Logger:         logger,
		Now:            nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := syncer.ReadinessErr(); err == nil {
		t.Fatal("expected ReadinessErr before Hydrate")
	}
	if err := syncer.Hydrate(context.Background()); err != nil {
		t.Fatalf("Hydrate: %v", err)
	}
	if err := syncer.ReadinessErr(); err != nil {
		t.Fatalf("unexpected ReadinessErr after Hydrate: %v", err)
	}

	fakeValkey.mu.Lock()
	fakeValkey.failRead = io.ErrUnexpectedEOF
	fakeValkey.mu.Unlock()
	mu.Lock()
	now = now.Add(10 * time.Second)
	mu.Unlock()

	if err := syncer.SyncOnce(context.Background()); err == nil {
		t.Fatal("expected SyncOnce error during Valkey outage")
	}
	if !syncer.IsStale() {
		t.Fatal("expected syncer.IsStale() == true past StaleThreshold")
	}
	if err := syncer.ReadinessErr(); err == nil {
		t.Fatal("expected ReadinessErr when syncer is stale past StaleThreshold")
	}
	var out strings.Builder
	metrics.WritePrometheus(context.Background(), &out)
	if !strings.Contains(out.String(), "chef_orchestrator_revocation_sync_stale 1") {
		t.Fatalf("expected stale gauge 1, got:\n%s", out.String())
	}
	if !strings.Contains(logBuf.String(), "revocation mirror sync stale beyond threshold") {
		t.Fatalf("expected staleness alert log, got: %s", logBuf.String())
	}

	before := runtime.NumGoroutine()
	syncer.Start(context.Background())
	time.Sleep(30 * time.Millisecond)
	if err := syncer.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := syncer.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	time.Sleep(20 * time.Millisecond)
	after := runtime.NumGoroutine()
	if after > before+1 {
		t.Fatalf("possible goroutine leak: before=%d after=%d", before, after)
	}
}

func signSLOStandardWebhook(t *testing.T, id string, ts int64, body []byte, secrets ...string) http.Header {
	t.Helper()
	tsStr := fmt.Sprintf("%d", ts)
	payload := id + "." + tsStr + "." + string(body)
	var sigs []string
	for _, s := range secrets {
		raw := strings.TrimPrefix(strings.TrimSpace(s), "whsec_")
		key, err := base64.StdEncoding.DecodeString(raw)
		if err != nil {
			key = []byte(strings.TrimSpace(s))
		}
		mac := hmac.New(sha256.New, key)
		_, _ = mac.Write([]byte(payload))
		sigs = append(sigs, "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	}
	h := http.Header{}
	h.Set("webhook-id", id)
	h.Set("webhook-timestamp", tsStr)
	h.Set("webhook-signature", strings.Join(sigs, " "))
	return h
}
