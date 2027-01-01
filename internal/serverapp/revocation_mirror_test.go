package serverapp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/authstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/lestrrat-go/jwx/v4/jwt"
	"github.com/redis/go-redis/v9"
)

type fakeServerRevocationPin struct {
	mu       sync.Mutex
	epoch    int64
	subjects map[string]string
	resumed  map[string]string
	jtis     map[string]string
	webhooks map[string]time.Time
	failRun  error
	failRead error
	ln       net.Listener
	client   *redis.Client
}

func newFakeServerRevocationPin(t *testing.T) *fakeServerRevocationPin {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fakeServerRevocationPin{
		subjects: map[string]string{},
		resumed:  map[string]string{},
		jtis:     map[string]string{},
		webhooks: map[string]time.Time{},
		ln:       ln,
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go f.handleConn(conn)
		}
	}()
	f.client = redis.NewClient(&redis.Options{Addr: ln.Addr().String(), MaxRetries: 0})
	t.Cleanup(func() {
		_ = f.client.Close()
		_ = ln.Close()
	})
	return f
}

func (f *fakeServerRevocationPin) handleConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	for {
		cmd, err := readServerTestRESP(r)
		if err != nil || len(cmd) == 0 {
			return
		}
		f.dispatch(conn, cmd)
	}
}

func (f *fakeServerRevocationPin) dispatch(conn net.Conn, cmd []string) {
	switch strings.ToUpper(cmd[0]) {
	case "HELLO", "CLIENT":
		_, _ = conn.Write([]byte("-ERR unknown command\r\n"))
	case "GET":
		f.mu.Lock()
		epoch := f.epoch
		failRead := f.failRead
		f.mu.Unlock()
		if failRead != nil {
			_, _ = fmt.Fprintf(conn, "-ERR %s\r\n", failRead.Error())
			return
		}
		if cmd[1] == authstore.RevocationEpochKey && epoch > 0 {
			s := strconv.FormatInt(epoch, 10)
			_, _ = fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(s), s)
			return
		}
		_, _ = conn.Write([]byte("$-1\r\n"))
	case "HGETALL":
		f.mu.Lock()
		failRead := f.failRead
		if failRead != nil {
			f.mu.Unlock()
			_, _ = fmt.Fprintf(conn, "-ERR %s\r\n", failRead.Error())
			return
		}
		var src map[string]string
		switch cmd[1] {
		case authstore.RevocationSubjectsKey:
			src = f.subjects
		case authstore.RevocationResumedKey:
			src = f.resumed
		case authstore.RevocationJTIsKey:
			src = f.jtis
		}
		pairs := make([]string, 0, len(src)*2)
		for k, v := range src {
			pairs = append(pairs, k, v)
		}
		f.mu.Unlock()
		var b strings.Builder
		fmt.Fprintf(&b, "*%d\r\n", len(pairs))
		for _, item := range pairs {
			fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(item), item)
		}
		_, _ = conn.Write([]byte(b.String()))
	case "SET":
		nx := false
		ttl := 10 * time.Minute
		for i := 3; i < len(cmd); i++ {
			if strings.EqualFold(cmd[i], "NX") {
				nx = true
			}
			if strings.EqualFold(cmd[i], "PX") && i+1 < len(cmd) {
				if ms, err := strconv.ParseInt(cmd[i+1], 10, 64); err == nil && ms > 0 {
					ttl = time.Duration(ms) * time.Millisecond
				}
			}
		}
		now := time.Now().UTC()
		f.mu.Lock()
		if exp, exists := f.webhooks[cmd[1]]; nx && exists && now.Before(exp) {
			f.mu.Unlock()
			_, _ = conn.Write([]byte("$-1\r\n"))
			return
		}
		f.webhooks[cmd[1]] = now.Add(ttl)
		f.mu.Unlock()
		_, _ = conn.Write([]byte("+OK\r\n"))
	case "XREVRANGE", "XRANGE":
		f.mu.Lock()
		failRead := f.failRead
		f.mu.Unlock()
		if failRead != nil {
			_, _ = fmt.Fprintf(conn, "-ERR %s\r\n", failRead.Error())
			return
		}
		_, _ = conn.Write([]byte("*0\r\n"))
	case "DEL":
		f.mu.Lock()
		deleted := 0
		for _, k := range cmd[1:] {
			if _, ok := f.webhooks[k]; ok {
				delete(f.webhooks, k)
				deleted++
			}
		}
		f.mu.Unlock()
		_, _ = fmt.Fprintf(conn, ":%d\r\n", deleted)
	default:
		_, _ = conn.Write([]byte("+OK\r\n"))
	}
}

func (f *fakeServerRevocationPin) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	return f.client, nil
}

func (f *fakeServerRevocationPin) RangeByScore(_ context.Context, _ string, _ int64, _ int) ([]string, error) {
	return nil, nil
}

func (f *fakeServerRevocationPin) ScanSlot(_ context.Context, _, _ string, _ int64) ([]string, error) {
	return nil, nil
}

func (f *fakeServerRevocationPin) Run(_ context.Context, script *redisstore.Script, keys []string, args []any, _ redisstore.Pin) (any, error) {
	if err := redisstore.AssertSameSlot(keys); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failRun != nil {
		return nil, f.failRun
	}
	switch script.Name {
	case "auth_revocation_revoke_subject":
		expMs := args[1].(int64)
		evSec := args[2].(int64)
		evNsec := args[3].(int64)
		sub := args[5].(string)
		f.subjects[sub] = fmt.Sprintf("%d:%d:%d", expMs, evSec, evNsec)
		delete(f.resumed, sub)
		f.epoch++
		return []any{int64(1), int64(1), f.epoch}, nil
	case "auth_revocation_unrevoke_subject":
		nowMs := args[0].(int64)
		ttlMs := args[1].(int64)
		evSec := args[2].(int64)
		evNsec := args[3].(int64)
		sub := args[5].(string)
		_, existed := f.subjects[sub]
		delete(f.subjects, sub)
		if ttlMs > 0 {
			f.resumed[sub] = fmt.Sprintf("%d:%d:%d", nowMs+ttlMs, evSec, evNsec)
		}
		f.epoch++
		cleared := int64(0)
		if existed {
			cleared = 1
		}
		return []any{cleared, int64(1), f.epoch}, nil
	case "auth_revocation_revoke_jti":
		expMs := args[1].(int64)
		jti := args[3].(string)
		f.jtis[jti] = strconv.FormatInt(expMs, 10)
		f.epoch++
		return []any{int64(1), f.epoch}, nil
	default:
		return nil, errors.New("unexpected script " + script.Name)
	}
}

func writeFastSyncControlPlaneConfig(t *testing.T, syncIntervalMS int) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	authMap := doc["auth"].(map[string]any)
	authMap["revocation_sync_interval_ms"] = syncIntervalMS
	authMap["revocation_stale_threshold_ms"] = max(syncIntervalMS*5, 100)
	encoded, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "control-plane.json")
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestServerSplitPlaneRevocationSyncMetricsAndOutage503(t *testing.T) {
	jwksSrv, priv := controlTestJWKS(t)
	secret := "whsec_" + base64.StdEncoding.EncodeToString([]byte("split-plane-webhook-secret-32byt"))

	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://auth.chefgroep.online")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwksSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS", secret)
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRET", "")
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE", "")

	cfgPath := writeFastSyncControlPlaneConfig(t, 20)
	schemaDir := filepath.Join("..", "..", "schemas")
	contract := validTestContract()
	sharedPin := newFakeServerRevocationPin(t)

	// Separate control replica A, control replica B, and split node-plane process.
	controlA, err := buildPlaneHandlersWithBootstrap(context.Background(), []string{"control"}, cfgPath, schemaDir, sharedPin, nil, controlPlaneBootstrapOptions{}, contract)
	if err != nil {
		t.Fatalf("build controlA: %v", err)
	}
	t.Cleanup(controlA.Close)

	controlB, err := buildPlaneHandlersWithBootstrap(context.Background(), []string{"control"}, cfgPath, schemaDir, sharedPin, nil, controlPlaneBootstrapOptions{}, contract)
	if err != nil {
		t.Fatalf("build controlB: %v", err)
	}
	t.Cleanup(controlB.Close)

	nodePlane, err := buildPlaneHandlersWithBootstrap(context.Background(), []string{"node"}, cfgPath, schemaDir, sharedPin, nil, controlPlaneBootstrapOptions{}, contract)
	if err != nil {
		t.Fatalf("build nodePlane: %v", err)
	}
	t.Cleanup(nodePlane.Close)

	cfg, err := loadControlPlaneFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	nodeAuth, err := nodePlaneAuthenticator(cfg, contract, nodePlane.denylist)
	if err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	tok := signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
		return b.Subject("sys_split_1").
			JwtID("jti_split_1").
			Issuer("https://auth.chefgroep.online").
			Audience([]string{"https://orchestra.chefgroep.online"}).
			IssuedAt(now).
			Expiration(now.Add(5 * time.Minute))
	})

	// Before revocation, node plane accepts the token.
	nodeReq := httptest.NewRequest(http.MethodPost, "/v1/node/sys/sys_split_1/heartbeat", nil)
	nodeReq.SetPathValue("sysId", "sys_split_1")
	if _, err := nodeAuth.Authenticate(t.Context(), nodeReq, tok); err != nil {
		t.Fatalf("initial node authenticate: %v", err)
	}

	// Send account.suspended to control replica A.
	body := []byte(`{"event_type":"account.suspended","event_id":"ev_split_1","subject_id":"sys_split_1"}`)
	hdr := signServerWebhook(t, "msg_split_1", now.Unix(), body, secret)
	reqA := httptest.NewRequest(http.MethodPost, lifecycleWebhookRoute, bytes.NewReader(body))
	reqA.Header = hdr.Clone()
	recA := httptest.NewRecorder()
	controlA.lifecycleWebhook.ServeHTTP(recA, reqA)
	if recA.Code != http.StatusOK {
		t.Fatalf("controlA webhook status = %d; want 200: %s", recA.Code, recA.Body.String())
	}

	// Duplicate webhook-id sent to control replica B must be rejected (401).
	reqB := httptest.NewRequest(http.MethodPost, lifecycleWebhookRoute, bytes.NewReader(body))
	reqB.Header = hdr.Clone()
	recB := httptest.NewRecorder()
	controlB.lifecycleWebhook.ServeHTTP(recB, reqB)
	if recB.Code != http.StatusUnauthorized {
		t.Fatalf("controlB duplicate webhook status = %d; want 401", recB.Code)
	}

	// Separate node plane process rejects the revoked token within the sync interval.
	deadline := time.Now().Add(time.Second)
	for {
		_, authErr := nodeAuth.Authenticate(t.Context(), nodeReq, tok)
		if errors.Is(authErr, auth.ErrTokenRevoked) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("node plane did not reject revoked token within sync window; last err=%v", authErr)
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Valkey write outage causes HTTP 503 on webhook ingress.
	sharedPin.mu.Lock()
	sharedPin.failRun = errors.New("valkey unavailable")
	sharedPin.mu.Unlock()
	outageBody := []byte(`{"event_type":"account.suspended","event_id":"ev_split_outage","subject_id":"sys_outage"}`)
	reqOutage := httptest.NewRequest(http.MethodPost, lifecycleWebhookRoute, bytes.NewReader(outageBody))
	reqOutage.Header = signServerWebhook(t, "msg_split_outage", now.Unix(), outageBody, secret)
	recOutage := httptest.NewRecorder()
	controlA.lifecycleWebhook.ServeHTTP(recOutage, reqOutage)
	if recOutage.Code != http.StatusServiceUnavailable {
		t.Fatalf("outage webhook status = %d; want 503", recOutage.Code)
	}

	// Verify Prometheus exposition includes revocation metrics.
	health, err := newServeHealth(serverConfig{
		planes:   []string{"control"},
		contract: contract,
		handlers: controlA,
	})
	if err != nil {
		t.Fatal(err)
	}
	metrics := newServeMetrics(serverConfig{
		planes:   []string{"control"},
		handlers: controlA,
	}, health)
	metricsRec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(metricsRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	metricsBody := metricsRec.Body.String()
	for _, wantMetric := range []string{
		"chef_orchestrator_revocation_sync_epoch",
		"chef_orchestrator_revocation_sync_stale",
		"chef_orchestrator_revocation_webhook_store_errors_total 1",
	} {
		if !strings.Contains(metricsBody, wantMetric) {
			t.Errorf("/metrics missing %q", wantMetric)
		}
	}
}

func TestServerDeferredRevocationHydrationReadinessAndRecovery(t *testing.T) {
	jwksSrv, _ := controlTestJWKS(t)
	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://auth.chefgroep.online")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwksSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS", "")
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRET", "")
	t.Setenv("CHEF_AUTH_LIFECYCLE_WEBHOOK_SECRETS_FILE", "")

	cfgPath := writeFastSyncControlPlaneConfig(t, 20)
	schemaDir := filepath.Join("..", "..", "schemas")
	contract := validTestContract()
	pin := newFakeServerRevocationPin(t)
	pin.mu.Lock()
	pin.failRead = errors.New("valkey startup unavailable")
	pin.mu.Unlock()

	handlers, err := buildPlaneHandlersWithBootstrap(context.Background(), []string{"node"}, cfgPath, schemaDir, pin, nil, controlPlaneBootstrapOptions{}, contract)
	if err != nil {
		t.Fatalf("buildPlaneHandlers with unreachable Valkey: %v", err)
	}
	t.Cleanup(handlers.Close)

	health, err := newServeHealth(serverConfig{
		planes:   []string{"node"},
		contract: contract,
		handlers: handlers,
	})
	if err != nil {
		t.Fatal(err)
	}
	metrics := newServeMetrics(serverConfig{
		planes:   []string{"node"},
		handlers: handlers,
	}, health)

	readyRec := httptest.NewRecorder()
	health.Ready(readyRec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if readyRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("unhydrated /readyz status = %d; want 503: %s", readyRec.Code, readyRec.Body.String())
	}
	if !strings.Contains(readyRec.Body.String(), "revocation_sync") {
		t.Fatalf("unhydrated /readyz body missing revocation_sync check: %s", readyRec.Body.String())
	}

	metricsRec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(metricsRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	metricsBody := metricsRec.Body.String()
	for _, want := range []string{
		`chef_orchestrator_readiness{check="revocation_sync"} 0`,
		"chef_orchestrator_revocation_sync_stale 1",
	} {
		if !strings.Contains(metricsBody, want) {
			t.Fatalf("unhydrated /metrics missing %q:\n%s", want, metricsBody)
		}
	}

	// Recover Valkey and confirm background sync hydrates mirror, clears stale
	// gauge, and transitions /readyz to 200 OK.
	pin.mu.Lock()
	pin.failRead = nil
	pin.mu.Unlock()

	deadline := time.Now().Add(time.Second)
	for {
		rec := httptest.NewRecorder()
		health.Ready(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec.Code == http.StatusOK {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("/readyz did not recover after Valkey became reachable: status=%d body=%s", rec.Code, rec.Body.String())
		}
		time.Sleep(15 * time.Millisecond)
	}

	recoveredMetricsRec := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(recoveredMetricsRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	recoveredBody := recoveredMetricsRec.Body.String()
	for _, want := range []string{
		`chef_orchestrator_readiness{check="revocation_sync"} 1`,
		"chef_orchestrator_revocation_sync_stale 0",
	} {
		if !strings.Contains(recoveredBody, want) {
			t.Fatalf("recovered /metrics missing %q:\n%s", want, recoveredBody)
		}
	}
}
