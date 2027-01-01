package serverapp

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/lestrrat-go/jwx/v4/jwt"
	"github.com/redis/go-redis/v9"
)

type testValkeyReplayServer struct {
	mu       sync.Mutex
	values   map[string]string
	setDelay time.Duration
	ln       net.Listener
}

func startTestValkeyReplayServer(t *testing.T) (*testValkeyReplayServer, *redisstore.StandalonePin) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &testValkeyReplayServer{values: map[string]string{}, ln: ln}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go srv.handle(conn)
		}
	}()
	client := redis.NewClient(&redis.Options{Addr: ln.Addr().String(), MaxRetries: 0})
	pin := redisstore.NewStandalonePin(client)
	t.Cleanup(func() {
		_ = client.Close()
		_ = ln.Close()
	})
	return srv, pin
}

func (s *testValkeyReplayServer) handle(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	for {
		cmd, err := readServerTestRESP(r)
		if err != nil || len(cmd) == 0 {
			return
		}
		switch strings.ToUpper(cmd[0]) {
		case "HELLO", "CLIENT":
			_, _ = conn.Write([]byte("-ERR unknown command\r\n"))
		case "SET":
			s.mu.Lock()
			delay := s.setDelay
			s.mu.Unlock()
			if delay > 0 {
				time.Sleep(delay)
			}
			nx := false
			for _, arg := range cmd[3:] {
				if strings.EqualFold(arg, "NX") {
					nx = true
				}
			}
			s.mu.Lock()
			_, exists := s.values[cmd[1]]
			if nx && exists {
				s.mu.Unlock()
				_, _ = conn.Write([]byte("$-1\r\n"))
				continue
			}
			s.values[cmd[1]] = cmd[2]
			s.mu.Unlock()
			_, _ = conn.Write([]byte("+OK\r\n"))
		default:
			_, _ = conn.Write([]byte("+OK\r\n"))
		}
	}
}

func readServerTestRESP(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	if !strings.HasPrefix(line, "*") {
		return nil, io.ErrUnexpectedEOF
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, n)
	for range n {
		hdr, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimSuffix(strings.TrimSuffix(hdr, "\n"), "\r")
		if !strings.HasPrefix(hdr, "$") {
			return nil, io.ErrUnexpectedEOF
		}
		size, err := strconv.Atoi(hdr[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		out = append(out, string(buf[:size]))
	}
	return out, nil
}

func TestControlPlaneConfigDPoPReplayDefaults(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Auth.DPoPClockSkewMS != 60000 {
		t.Fatalf("dpop_clock_skew_ms = %d; want 60000", cfg.Auth.DPoPClockSkewMS)
	}
	if cfg.Auth.DPoPReplayTTLMS != 130000 {
		t.Fatalf("dpop_replay_ttl_ms = %d; want 130000", cfg.Auth.DPoPReplayTTLMS)
	}
	if cfg.Auth.DPoPReplayTimeoutMS <= 0 {
		t.Fatalf("dpop_replay_timeout_ms = %d; want > 0", cfg.Auth.DPoPReplayTimeoutMS)
	}
}

func TestServerDPoPReplayCrossReplicaAndPerPlaneIsolation(t *testing.T) {
	jwksSrv, priv := controlTestJWKS(t)
	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://issuer.example.test")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwksSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")
	t.Setenv("CHEF_AUTH_DPOP_PUBLIC_BASE_URL", "")
	t.Setenv("CHEF_AUTH_DPOP_TRUST_PROXY_HEADERS", "")

	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	_, pin := startTestValkeyReplayServer(t)
	metrics := auth.NewDPoPReplayMetrics(domain.Control, domain.Node, domain.Telemetry)

	replicaA, err := controlAuthenticator(cfg, nil, dpopReplayOptions{plane: domain.Control, pin: pin, metrics: metrics})
	if err != nil {
		t.Fatalf("replicaA controlAuthenticator: %v", err)
	}
	replicaB, err := controlAuthenticator(cfg, nil, dpopReplayOptions{plane: domain.Control, pin: pin, metrics: metrics})
	if err != nil {
		t.Fatalf("replicaB controlAuthenticator: %v", err)
	}
	nodeAuth, err := nodePlaneAuthenticator(cfg, validTestContract(), nil, dpopReplayOptions{plane: domain.Node, pin: pin, metrics: metrics})
	if err != nil {
		t.Fatalf("nodePlaneAuthenticator: %v", err)
	}

	dpopKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jkt, err := pkgauth.JWKThumbprint(dpopKey.Public())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	boundJWT := signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
		return b.Subject("sys_01JTEST").
			Issuer("https://issuer.example.test").
			Audience([]string{"https://orchestra.chefgroep.online"}).
			IssuedAt(now).
			Expiration(now.Add(5*time.Minute)).
			Claim("cnf", map[string]any{"jkt": jkt})
	})

	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	ctrlA := auth.RequireAuthentication(replicaA, ok)
	ctrlB := auth.RequireAuthentication(replicaB, ok)
	nodeH := auth.RequireAuthentication(nodeAuth, ok)

	const ctrlURL = "https://orchestra.chefgroep.online/v1/control/pools"
	proof, err := pkgauth.SignDPoPProof(dpopKey, http.MethodGet, ctrlURL, boundJWT, "", now, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	reqA := httptest.NewRequest(http.MethodGet, ctrlURL, nil)
	reqA.Header.Set("Authorization", "DPoP "+boundJWT)
	reqA.Header.Set("DPoP", proof)
	recA := httptest.NewRecorder()
	ctrlA.ServeHTTP(recA, reqA)
	if recA.Code != http.StatusOK {
		t.Fatalf("replicaA status = %d; want 200 (%s)", recA.Code, recA.Body.String())
	}

	// Replaying the exact proof against sibling replica B must fail with 401 dpop_proof_replayed.
	reqB := httptest.NewRequest(http.MethodGet, ctrlURL, nil)
	reqB.Header.Set("Authorization", "DPoP "+boundJWT)
	reqB.Header.Set("DPoP", proof)
	recB := httptest.NewRecorder()
	ctrlB.ServeHTTP(recB, reqB)
	if recB.Code != http.StatusUnauthorized {
		t.Fatalf("replicaB replay status = %d; want 401 (%s)", recB.Code, recB.Body.String())
	}
	var prob map[string]any
	if err := json.Unmarshal(recB.Body.Bytes(), &prob); err != nil {
		t.Fatal(err)
	}
	if prob["code"] != "dpop_proof_replayed" {
		t.Fatalf("replicaB replay problem code = %v; want dpop_proof_replayed", prob["code"])
	}

	// Node plane uses an isolated key namespace and is unaffected by control plane state.
	const nodeURL = "https://orchestra.chefgroep.online/v1/node/sys_01JTEST/heartbeat"
	nodeProof, err := pkgauth.SignDPoPProof(dpopKey, http.MethodPost, nodeURL, boundJWT, "", now, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	nodeReq := httptest.NewRequest(http.MethodPost, nodeURL, nil)
	nodeReq.Header.Set("Authorization", "DPoP "+boundJWT)
	nodeReq.Header.Set("DPoP", nodeProof)
	nodeRec := httptest.NewRecorder()
	nodeH.ServeHTTP(nodeRec, nodeReq)
	if nodeRec.Code != http.StatusOK {
		t.Fatalf("node plane status = %d; want 200 (%s)", nodeRec.Code, nodeRec.Body.String())
	}
}

func TestServerDPoPReplayFailClosedAndMetricsExposition(t *testing.T) {
	jwksSrv, priv := controlTestJWKS(t)
	t.Setenv("CHEF_BOOTSTRAP_OIDC_ISSUER", "https://issuer.example.test")
	t.Setenv("CHEF_BOOTSTRAP_OIDC_JWKS_URL", jwksSrv.URL)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", "")
	t.Setenv("CHEF_AUTH_DPOP_PUBLIC_BASE_URL", "")
	t.Setenv("CHEF_AUTH_DPOP_TRUST_PROXY_HEADERS", "")

	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	metrics := auth.NewDPoPReplayMetrics(domain.Control, domain.Node, domain.Telemetry)

	dpopKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jkt, err := pkgauth.JWKThumbprint(dpopKey.Public())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	boundJWT := signedControlJWT(t, priv, func(b *jwt.Builder) *jwt.Builder {
		return b.Subject("sys_01JTEST").
			Issuer("https://issuer.example.test").
			Audience([]string{"https://orchestra.chefgroep.online"}).
			IssuedAt(now).
			Expiration(now.Add(5*time.Minute)).
			Claim("cnf", map[string]any{"jkt": jkt})
	})

	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	const ctrlURL = "https://orchestra.chefgroep.online/v1/control/pools"

	// Unreachable Valkey pin must fail closed with 503 + Retry-After (never fall back to memory).
	unavailAuth, err := controlAuthenticator(cfg, nil, dpopReplayOptions{
		plane:   domain.Control,
		pin:     failingControlSlotPin{},
		metrics: metrics,
	})
	if err != nil {
		t.Fatalf("controlAuthenticator(failing pin): %v", err)
	}
	proof1, err := pkgauth.SignDPoPProof(dpopKey, http.MethodGet, ctrlURL, boundJWT, "", now, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	req1 := httptest.NewRequest(http.MethodGet, ctrlURL, nil)
	req1.Header.Set("Authorization", "DPoP "+boundJWT)
	req1.Header.Set("DPoP", proof1)
	rec1 := httptest.NewRecorder()
	auth.RequireAuthentication(unavailAuth, ok).ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusServiceUnavailable {
		t.Fatalf("unreachable Valkey status = %d; want 503 (%s)", rec1.Code, rec1.Body.String())
	}
	if rec1.Header().Get("Retry-After") == "" {
		t.Fatal("503 dpop_replay_unavailable missing Retry-After header")
	}

	// Local cache saturation must return 429 dpop_replay_capacity_exceeded + Retry-After.
	tightCfg := cfg
	tightCfg.Auth.DPoPReplayMaxEntries = 1
	localAuth, err := controlAuthenticator(tightCfg, nil, dpopReplayOptions{
		plane:   domain.Control,
		metrics: metrics,
	})
	if err != nil {
		t.Fatalf("controlAuthenticator(local): %v", err)
	}
	localHandler := auth.RequireAuthentication(localAuth, ok)
	proof2, err := pkgauth.SignDPoPProof(dpopKey, http.MethodGet, ctrlURL, boundJWT, "", now, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	req2 := httptest.NewRequest(http.MethodGet, ctrlURL, nil)
	req2.Header.Set("Authorization", "DPoP "+boundJWT)
	req2.Header.Set("DPoP", proof2)
	rec2 := httptest.NewRecorder()
	localHandler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("first local DPoP status = %d; want 200", rec2.Code)
	}
	proof3, err := pkgauth.SignDPoPProof(dpopKey, http.MethodGet, ctrlURL, boundJWT, "", now, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	req3 := httptest.NewRequest(http.MethodGet, ctrlURL, nil)
	req3.Header.Set("Authorization", "DPoP "+boundJWT)
	req3.Header.Set("DPoP", proof3)
	rec3 := httptest.NewRecorder()
	localHandler.ServeHTTP(rec3, req3)
	if rec3.Code != http.StatusTooManyRequests {
		t.Fatalf("saturated local DPoP status = %d; want 429 (%s)", rec3.Code, rec3.Body.String())
	}
	if rec3.Header().Get("Retry-After") == "" {
		t.Fatal("429 dpop_replay_capacity_exceeded missing Retry-After header")
	}

	// Verify Prometheus /metrics exposition via newServeMetrics ExtraExposition.
	srvCfg := serverConfig{
		planes:   []string{domain.Control, domain.Node, domain.Telemetry},
		contract: validTestContract(),
		handlers: planeHandlers{dpopMetrics: metrics},
	}
	health, err := newServeHealth(srvCfg)
	if err != nil {
		t.Fatal(err)
	}
	obsMetrics := newServeMetrics(srvCfg, health)
	mRec := httptest.NewRecorder()
	obsMetrics.Handler().ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil).WithContext(context.Background()))
	body := mRec.Body.String()
	for _, want := range []string{
		`chef_orchestrator_dpop_replay_store_errors_total{plane="control"} 1`,
		`chef_orchestrator_dpop_replay_capacity_rejections_total{plane="control"} 1`,
		`chef_orchestrator_dpop_replay_rejections_total{plane="node"} 0`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics missing %q:\n%s", want, body)
		}
	}
}
