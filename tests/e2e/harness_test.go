//go:build e2e

package e2e

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/coder/websocket"
	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
	"github.com/moby/moby/api/types/container"
	mobynetwork "github.com/moby/moby/api/types/network"
	mobyclient "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	tcnetwork "github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	valkeyImage    = "valkey/valkey@sha256:3ab0eca823ebbf0fe352476ebac330ac9e5f14b592b9a954eab296d341e81b0e"
	minioImage     = "minio/minio:RELEASE.2025-04-22T22-12-26Z"
	loopbackHostIP = "127.0.0.1"

	audControl   = "https://exec-control.chefgroep.online"
	audNode      = "https://exec-node.chefgroep.online"
	audTelemetry = "https://exec-telemetry.chefgroep.online"
	e2eIssuer    = "https://issuer.e2e.chefgroep.invalid"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// e2eAuthServer generates ephemeral ECDSA P-256, Ed25519, and RSA keys at runtime
// (never static PEM literals) and serves JWKS + RFC 7662 /introspect.
type e2eAuthServer struct {
	Server         *httptest.Server
	JWKSURL        string
	IntrospectURL  string
	Issuer         string
	ecdsaPriv      *ecdsa.PrivateKey
	edPriv         ed25519.PrivateKey
	rsaPriv        *rsa.PrivateKey
	introspectDown atomic.Bool
	inactiveTokens sync.Map
	tokenMeta      sync.Map // opaque token -> tokenRecord
}

type tokenRecord struct {
	Sub    string
	Aud    []string
	Scopes []string
	Exp    int64
	Iat    int64
}

func newE2EAuthServer(t *testing.T) *e2eAuthServer {
	t.Helper()
	ecPriv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate ECDSA key: %v", err)
	}
	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate Ed25519 key: %v", err)
	}
	rsaPriv, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate RSA key: %v", err)
	}

	set := jwk.NewSet()
	addPub := func(raw any, alg jwa.SignatureAlgorithm, kid string) {
		k, err := jwk.Import[jwk.Key](raw)
		if err != nil {
			t.Fatalf("import jwk %s: %v", kid, err)
		}
		if err := k.Set(jwk.KeyIDKey, kid); err != nil {
			t.Fatalf("set kid: %v", err)
		}
		if err := k.Set(jwk.AlgorithmKey, alg); err != nil {
			t.Fatalf("set alg: %v", err)
		}
		if err := set.AddKey(k); err != nil {
			t.Fatalf("add jwk: %v", err)
		}
	}
	addPub(&ecPriv.PublicKey, jwa.ES256(), "e2e-es256")
	addPub(edPub, jwa.EdDSA(), "e2e-eddsa")
	addPub(&rsaPriv.PublicKey, jwa.RS256(), "e2e-rs256")

	jwksBytes, err := json.Marshal(set)
	if err != nil {
		t.Fatalf("marshal jwks: %v", err)
	}

	a := &e2eAuthServer{
		Issuer:    e2eIssuer,
		ecdsaPriv: ecPriv,
		edPriv:    edPriv,
		rsaPriv:   rsaPriv,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/jwks.json", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(jwksBytes)
	})
	mux.HandleFunc("POST /introspect", a.handleIntrospect)

	a.Server = httptest.NewServer(mux)
	t.Cleanup(a.Server.Close)
	a.JWKSURL = a.Server.URL + "/.well-known/jwks.json"
	a.IntrospectURL = a.Server.URL + "/introspect"
	return a
}

func (a *e2eAuthServer) handleIntrospect(w http.ResponseWriter, r *http.Request) {
	if a.introspectDown.Load() {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if err := r.ParseForm(); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	tok := r.FormValue("token")
	if tok == "" {
		raw, _ := io.ReadAll(io.LimitReader(r.Body, 4096))
		var body struct {
			Token string `json:"token"`
		}
		if json.Unmarshal(raw, &body) == nil {
			tok = body.Token
		}
	}
	w.Header().Set("Content-Type", "application/json")
	if _, inactive := a.inactiveTokens.Load(tok); inactive || tok == "" {
		_, _ = w.Write([]byte(`{"active":false}`))
		return
	}
	if rec, ok := a.tokenMeta.Load(tok); ok {
		tr := rec.(tokenRecord)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"active": true,
			"sub":    tr.Sub,
			"aud":    tr.Aud,
			"scope":  strings.Join(tr.Scopes, " "),
			"exp":    tr.Exp,
			"iat":    tr.Iat,
		})
		return
	}
	// If it's a valid-shaped JWT minted by this auth server, extract claims.
	parsed, err := jwt.ParseString(tok, jwt.WithVerify(false), jwt.WithValidate(false))
	if err != nil {
		_, _ = w.Write([]byte(`{"active":false}`))
		return
	}
	sub, _ := parsed.Subject()
	aud, _ := parsed.Audience()
	exp, _ := parsed.Expiration()
	iat, _ := parsed.IssuedAt()
	scope, _ := parsed.Field("scope")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"active": true,
		"sub":    sub,
		"aud":    aud,
		"scope":  scope,
		"exp":    exp.Unix(),
		"iat":    iat.Unix(),
	})
}

func (a *e2eAuthServer) mintJWT(t *testing.T, alg jwa.SignatureAlgorithm, sub string, aud, scopes []string, iat, exp time.Time) string {
	t.Helper()
	b := jwt.NewBuilder().IssuedAt(iat).Expiration(exp).Issuer(a.Issuer)
	if sub != "" {
		b = b.Subject(sub)
	}
	if len(aud) > 0 {
		b = b.Audience(aud)
	}
	if len(scopes) > 0 {
		b = b.Claim("scope", strings.Join(scopes, " "))
	}
	tok, err := b.Build()
	if err != nil {
		t.Fatalf("build jwt: %v", err)
	}
	var key any
	var kid string
	switch alg {
	case jwa.ES256():
		key, kid = a.ecdsaPriv, "e2e-es256"
	case jwa.EdDSA():
		key, kid = a.edPriv, "e2e-eddsa"
	case jwa.RS256():
		key, kid = a.rsaPriv, "e2e-rs256"
	default:
		t.Fatalf("unsupported alg %s", alg)
	}
	hdr := jws.NewHeaders()
	if err := hdr.Set("kid", kid); err != nil {
		t.Fatalf("set kid: %v", err)
	}
	signed, err := jwt.Sign(tok, jwt.WithKey(alg, key, jws.WithProtectedHeaders(hdr)))
	if err != nil {
		t.Fatalf("sign jwt: %v", err)
	}
	return string(signed)
}

func (a *e2eAuthServer) mintControlToken(t *testing.T) string {
	t.Helper()
	now := time.Now().UTC()
	return a.mintJWT(t, jwa.ES256(), "operator-e2e", []string{audControl}, []string{"control:read", "control:write"}, now.Add(-time.Minute), now.Add(15*time.Minute))
}

func (a *e2eAuthServer) mintTelemetryToken(t *testing.T) string {
	t.Helper()
	now := time.Now().UTC()
	return a.mintJWT(t, jwa.EdDSA(), "telemetry-e2e", []string{audTelemetry}, []string{"telemetry:read", "telemetry:replay"}, now.Add(-time.Minute), now.Add(15*time.Minute))
}

func (a *e2eAuthServer) mintNodeToken(t *testing.T, sysID string, ttl time.Duration) string {
	t.Helper()
	now := time.Now().UTC()
	return a.mintJWT(t, jwa.ES256(), sysID, []string{audNode}, nil, now.Add(-10*time.Second), now.Add(-10*time.Second).Add(ttl))
}

func (a *e2eAuthServer) mintOpaqueToken(sub string, aud, scopes []string) string {
	var raw [16]byte
	_, _ = rand.Read(raw[:])
	tok := "opaque_" + base64.RawURLEncoding.EncodeToString(raw[:])
	now := time.Now().UTC()
	a.tokenMeta.Store(tok, tokenRecord{
		Sub:    sub,
		Aud:    aud,
		Scopes: scopes,
		Iat:    now.Unix(),
		Exp:    now.Add(10 * time.Minute).Unix(),
	})
	return tok
}

func mintHS256Token(sub, iss, aud string) string {
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	now := time.Now().UTC().Unix()
	plBytes, _ := json.Marshal(map[string]any{
		"sub": sub, "iss": iss, "aud": []string{aud}, "iat": now - 10, "exp": now + 300,
	})
	pl := base64.RawURLEncoding.EncodeToString(plBytes)
	mac := hmac.New(sha256.New, []byte("e2e-symmetric-test-key"))
	mac.Write([]byte(hdr + "." + pl))
	return hdr + "." + pl + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func mintAlgNoneToken(sub, iss, aud string) string {
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"none","typ":"JWT"}`))
	now := time.Now().UTC().Unix()
	plBytes, _ := json.Marshal(map[string]any{
		"sub": sub, "iss": iss, "aud": []string{aud}, "iat": now - 10, "exp": now + 300,
	})
	return hdr + "." + base64.RawURLEncoding.EncodeToString(plBytes) + "."
}

func repoRoot(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	return filepath.Clean(filepath.Join(wd, "..", ".."))
}

func buildBinary(t *testing.T, pkg string) string {
	t.Helper()
	binDir := t.TempDir()
	name := filepath.Base(pkg)
	outPath := filepath.Join(binDir, name)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "build", "-o", outPath, pkg)
	cmd.Dir = repoRoot(t)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("go build %s: %v\n%s", pkg, err, out)
	}
	return outPath
}

func runCLI(t *testing.T, bin string, extraEnv []string, stdin string, args ...string) (int, string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Dir = repoRoot(t)
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err == nil {
		return 0, stdout.String(), stderr.String()
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode(), stdout.String(), stderr.String()
	}
	t.Fatalf("exec %s %v: %v", bin, args, err)
	return 1, stdout.String(), stderr.String()
}

func requireCLISubcommand(t *testing.T, bin, sub string) {
	t.Helper()
	_, stdout, stderr := runCLI(t, bin, nil, "", "help")
	if !strings.Contains(stdout+stderr, sub) {
		if os.Getenv("CHEF_E2E_LIVE") == "1" {
			t.Fatalf("chef-cli missing required subcommand %q", sub)
		}
		t.Skipf("chef-cli subcommand %q not yet merged onto main", sub)
	}
}

func requireDocker(t *testing.T) {
	t.Helper()
	cli, err := mobyclient.New(mobyclient.FromEnv)
	if err != nil {
		if os.Getenv("CHEF_E2E_LIVE") == "1" {
			t.Fatalf("docker client unavailable under CHEF_E2E_LIVE=1: %v", err)
		}
		t.Skipf("docker unavailable: %v", err)
	}
	defer func() { _ = cli.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := cli.Ping(ctx, mobyclient.PingOptions{}); err != nil {
		if os.Getenv("CHEF_E2E_LIVE") == "1" {
			t.Fatalf("docker daemon unreachable under CHEF_E2E_LIVE=1: %v", err)
		}
		t.Skipf("docker daemon unreachable: %v", err)
	}
}

func publishOnLoopback(ports ...string) testcontainers.CustomizeRequestOption {
	return testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
		bindings := make(mobynetwork.PortMap, len(ports))
		for _, port := range ports {
			bindings[mobynetwork.MustParsePort(port)] = []mobynetwork.PortBinding{{
				HostIP:   netip.MustParseAddr(loopbackHostIP),
				HostPort: "0",
			}}
		}
		hc.PortBindings = bindings
	})
}

func mappedLoopbackAddr(ctx context.Context, t *testing.T, ctr testcontainers.Container, port string) string {
	t.Helper()
	host, err := ctr.Host(ctx)
	if err != nil {
		t.Fatalf("container host: %v", err)
	}
	ip, ipErr := netip.ParseAddr(host)
	if host != "localhost" && (ipErr != nil || !ip.IsLoopback()) {
		t.Fatalf("unsupported non-loopback Docker host %q", host)
	}
	mapped, err := ctr.MappedPort(ctx, port)
	if err != nil {
		t.Fatalf("mapped port %q: %v", port, err)
	}
	return net.JoinHostPort(host, mapped.Port())
}

func startValkeyContainer(t *testing.T) string {
	t.Helper()
	if addr := os.Getenv("CHEF_E2E_REDIS_ADDR"); addr != "" {
		return addr
	}
	requireDocker(t)
	nw, err := tcnetwork.New(t.Context())
	if err != nil {
		t.Fatalf("create valkey network: %v", err)
	}
	testcontainers.CleanupNetwork(t, nw)
	ctr, err := testcontainers.Run(t.Context(), valkeyImage,
		tcnetwork.WithNetwork([]string{"valkey-e2e"}, nw),
		testcontainers.WithExposedPorts("6379/tcp"),
		publishOnLoopback("6379/tcp"),
		testcontainers.WithEntrypoint("valkey-server"),
		testcontainers.WithCmd("--appendonly", "yes", "--appendfsync", "always", "--save", "", "--protected-mode", "no"),
		testcontainers.WithWaitStrategy(wait.ForLog("Ready to accept connections").WithStartupTimeout(90*time.Second)),
	)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatalf("start valkey container: %v", err)
	}
	return mappedLoopbackAddr(t.Context(), t, ctr, "6379/tcp")
}

func startMinIOContainer(t *testing.T) (endpoint, accessKey, secretKey string) {
	t.Helper()
	requireDocker(t)
	nw, err := tcnetwork.New(t.Context())
	if err != nil {
		t.Fatalf("create minio network: %v", err)
	}
	testcontainers.CleanupNetwork(t, nw)
	accessKey = "minioe2e"
	secretKey = "minioe2esecretkey"
	ctr, err := testcontainers.Run(t.Context(), minioImage,
		tcnetwork.WithNetwork([]string{"minio-e2e"}, nw),
		testcontainers.WithExposedPorts("9000/tcp"),
		publishOnLoopback("9000/tcp"),
		testcontainers.WithEnv(map[string]string{
			"MINIO_ROOT_USER":     accessKey,
			"MINIO_ROOT_PASSWORD": secretKey,
		}),
		testcontainers.WithCmd("server", "/data"),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/minio/health/live").WithPort("9000/tcp").WithStartupTimeout(90*time.Second)),
	)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatalf("start minio container: %v", err)
	}
	return "http://" + mappedLoopbackAddr(t.Context(), t, ctr, "9000/tcp"), accessKey, secretKey
}

func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen loopback: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

type chefServerProc struct {
	BaseURL string
	Addr    string
	Logs    *syncBuffer
	cmd     *exec.Cmd
	done    chan error
	stopped atomic.Bool
}

type serverStartOpts struct {
	Bin        string
	Planes     string
	RedisAddr  string
	Auth       *e2eAuthServer
	ExtraEnv   []string
	LogLevel   string
	ShutdownMS string
}

func startChefServer(t *testing.T, opts serverStartOpts) *chefServerProc {
	t.Helper()
	addr := freeLoopbackAddr(t)
	if opts.Planes == "" {
		opts.Planes = "control,node,telemetry"
	}
	if opts.LogLevel == "" {
		opts.LogLevel = "info"
	}
	if opts.ShutdownMS == "" {
		opts.ShutdownMS = "5000"
	}
	args := []string{"--planes=" + opts.Planes, "--listen=" + addr, "--log-level=" + opts.LogLevel}
	env := append(os.Environ(), "CHEF_HTTP_SHUTDOWN_TIMEOUT_MS="+opts.ShutdownMS)
	if opts.RedisAddr != "" {
		env = append(env, "CHEF_REDIS_ADDR="+opts.RedisAddr)
	}
	if opts.Auth != nil {
		env = append(env,
			"CHEF_BOOTSTRAP_OIDC_ISSUER="+opts.Auth.Issuer,
			"CHEF_BOOTSTRAP_OIDC_JWKS_URL="+opts.Auth.JWKSURL,
			"CHEF_AUTH_INTROSPECT_URL="+opts.Auth.IntrospectURL,
		)
	}
	env = append(env, opts.ExtraEnv...)

	cmd := exec.Command(opts.Bin, args...)
	cmd.Dir = repoRoot(t)
	cmd.Env = env
	logs := &syncBuffer{}
	cmd.Stdout = logs
	cmd.Stderr = logs
	if err := cmd.Start(); err != nil {
		t.Fatalf("start chef-server: %v", err)
	}

	proc := &chefServerProc{
		BaseURL: "http://" + addr,
		Addr:    addr,
		Logs:    logs,
		cmd:     cmd,
		done:    make(chan error, 1),
	}
	go func() {
		proc.done <- cmd.Wait()
	}()
	t.Cleanup(func() {
		_ = proc.stop(t)
	})

	hc, err := httpclient.New("e2e", "1.0")
	if err != nil {
		t.Fatalf("httpclient: %v", err)
	}
	hc.Timeout = time.Second
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case werr := <-proc.done:
			t.Fatalf("chef-server exited early: %v\nlogs:\n%s", werr, logs.String())
		default:
		}
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, proc.BaseURL+"/healthz", nil)
		if err == nil {
			res, err := hc.Do(req)
			if err == nil {
				_ = res.Body.Close()
				if res.StatusCode == http.StatusOK {
					return proc
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("chef-server /healthz did not become ready on %s\nlogs:\n%s", proc.BaseURL, logs.String())
	return proc
}

func (p *chefServerProc) stop(t *testing.T) error {
	t.Helper()
	if !p.stopped.CompareAndSwap(false, true) {
		return nil
	}
	if p.cmd.Process == nil {
		return nil
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case err := <-p.done:
		return err
	case <-time.After(8 * time.Second):
		_ = p.cmd.Process.Kill()
		return <-p.done
	}
}

type liveEnv struct {
	BaseURL      string
	ServerBin    string
	CLIBin       string
	RunnerBin    string
	BridgeBin    string
	Auth         *e2eAuthServer
	Server       *chefServerProc
	RedisAddr    string
	ControlToken string
	TelemToken   string
	Client       *http.Client
}

// requireLivePlanes ensures a live 3-plane server with /v1/control/*, /v1/node/*,
// and /v1/telemetry/* handlers is reachable. In Phase 1 (CHEF_E2E_LIVE != "1"),
// missing Docker or M0 404 responses on /v1/control/whoami skip cleanly; under
// CHEF_E2E_LIVE=1 (Phase 2 CI) any unavailability fails loudly.
func requireLivePlanes(t *testing.T) *liveEnv {
	t.Helper()
	authSrv := newE2EAuthServer(t)
	hc, err := httpclient.New("cli", "e2e")
	if err != nil {
		t.Fatalf("httpclient: %v", err)
	}
	hc.Timeout = 10 * time.Second

	env := &liveEnv{
		Auth:         authSrv,
		Client:       hc,
		ControlToken: authSrv.mintControlToken(t),
		TelemToken:   authSrv.mintTelemetryToken(t),
	}

	if base := os.Getenv("CHEF_E2E_BASE_URL"); base != "" {
		env.BaseURL = strings.TrimRight(base, "/")
	} else {
		redisAddr := startValkeyContainer(t)
		env.RedisAddr = redisAddr
		env.ServerBin = buildBinary(t, "./cmd/chef-server")
		srv := startChefServer(t, serverStartOpts{
			Bin:       env.ServerBin,
			Planes:    "control,node,telemetry",
			RedisAddr: redisAddr,
			Auth:      authSrv,
		})
		env.Server = srv
		env.BaseURL = srv.BaseURL
	}

	status, _, body, _ := env.doJSON(t.Context(), t, http.MethodGet, "/v1/control/whoami", env.ControlToken, nil, nil)
	if status == http.StatusNotFound {
		if os.Getenv("CHEF_E2E_LIVE") == "1" {
			t.Fatalf("live 3-plane handlers returned 404 on /v1/control/whoami: %s", body)
		}
		t.Skipf("live 3-plane handlers not yet mounted on chef-server (pre-M2d Phase 1 skip)")
	}
	return env
}

func (e *liveEnv) doJSON(ctx context.Context, t *testing.T, method, path, token string, headers map[string]string, body any) (int, http.Header, []byte, map[string]any) {
	t.Helper()
	return doRawHTTP(ctx, t, e.Client, method, e.BaseURL+path, token, headers, body)
}

func doRawHTTP(ctx context.Context, t *testing.T, hc *http.Client, method, rawURL, token string, headers map[string]string, body any) (int, http.Header, []byte, map[string]any) {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		switch v := body.(type) {
		case []byte:
			rdr = bytes.NewReader(v)
		case string:
			rdr = strings.NewReader(v)
		default:
			raw, err := json.Marshal(v)
			if err != nil {
				t.Fatalf("marshal %s %s: %v", method, rawURL, err)
			}
			rdr = bytes.NewReader(raw)
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, rdr)
	if err != nil {
		t.Fatalf("build request %s %s: %v", method, rawURL, err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	res, err := hc.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, rawURL, err)
	}
	defer func() { _ = res.Body.Close() }()
	raw, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("read response %s %s: %v", method, rawURL, err)
	}
	var obj map[string]any
	_ = json.Unmarshal(raw, &obj)
	return res.StatusCode, res.Header, raw, obj
}

func dialWS(ctx context.Context, t *testing.T, endpoint, token string) (*websocket.Conn, *http.Response) {
	t.Helper()
	hc, err := httpclient.New("node", "e2e")
	if err != nil {
		t.Fatalf("httpclient: %v", err)
	}
	hdr := http.Header{}
	if token != "" {
		hdr.Set("Authorization", "Bearer "+token)
	}
	conn, resp, err := websocket.Dial(ctx, endpoint, &websocket.DialOptions{
		HTTPClient: hc,
		HTTPHeader: hdr,
	})
	if err != nil {
		t.Fatalf("websocket dial %s: %v", endpoint, err)
	}
	return conn, resp
}

func mustStatus(t *testing.T, got, want int, body []byte) {
	t.Helper()
	if got != want {
		t.Fatalf("HTTP status = %d; want %d (body: %s)", got, want, string(body))
	}
}

func mustProblem(t *testing.T, status int, hdr http.Header, obj map[string]any, body []byte, wantStatus int, wantCode string) {
	t.Helper()
	mustStatus(t, status, wantStatus, body)
	ct := hdr.Get("Content-Type")
	if !strings.HasPrefix(ct, "application/problem+json") {
		t.Fatalf("Content-Type = %q; want application/problem+json", ct)
	}
	if obj == nil {
		t.Fatalf("problem body is not JSON: %s", string(body))
	}
	for _, k := range []string{"type", "title", "status"} {
		if _, ok := obj[k]; !ok {
			t.Fatalf("problem missing %q: %v", k, obj)
		}
	}
	if wantCode != "" {
		if gotCode, _ := obj["code"].(string); gotCode != wantCode {
			t.Fatalf("problem.code = %q; want %q (body: %s)", gotCode, wantCode, string(body))
		}
	}
}

func mustETag(t *testing.T, hdr http.Header) string {
	t.Helper()
	etag := hdr.Get("ETag")
	if etag == "" {
		t.Fatal("missing ETag header")
	}
	return etag
}

var ulidSeq atomic.Uint64

func newID(prefix string) string {
	var ent [10]byte
	binary.BigEndian.PutUint64(ent[:8], ulidSeq.Add(1))
	u, err := domain.NewULID(time.Now().UTC().UnixMilli(), ent)
	if err != nil {
		panic(err)
	}
	return prefix + "_" + u.String()
}

func newIdemKey() string {
	return fmt.Sprintf("idem-e2e-%d", ulidSeq.Add(1))
}

func utcNowStr() string {
	return time.Now().UTC().Format(time.RFC3339)
}

func baseEnvelope(prefix string) map[string]any {
	ts := utcNowStr()
	return map[string]any{
		"id":             newID(prefix),
		"schema_version": "1.0",
		"revision":       1,
		"created_at":     ts,
		"updated_at":     ts,
	}
}

func mergeFields(dst, extra map[string]any) map[string]any {
	for k, v := range extra {
		dst[k] = v
	}
	return dst
}

func poolPayload(name string, tiers []map[string]any) map[string]any {
	if tiers == nil {
		tiers = []map[string]any{{"tier": 1, "placement": "spread"}}
	}
	return mergeFields(baseEnvelope("polp"), map[string]any{
		"name":  name,
		"tiers": tiers,
	})
}

func systemPayload(poolID, adapterTypeID string, tier int, trust string, handoff []string, extra map[string]any) map[string]any {
	if adapterTypeID == "" {
		adapterTypeID = "adt_00000000000000000000000000"
	}
	if handoff == nil {
		handoff = []string{"jit_ephemeral"}
	}
	m := mergeFields(baseEnvelope("sys"), map[string]any{
		"adapter_type_id":     adapterTypeID,
		"pool_id":             poolID,
		"tier":                tier,
		"resources":           map[string]any{"cpu_millis": 8000, "memory_bytes": int64(16) << 30, "disk_bytes": int64(50) << 30},
		"supported_isolation": []string{"container-rootless"},
		"handoff_modes":       handoff,
		"capabilities":        []string{"linux", "amd64", "rust"},
		"labels":              []string{"ci"},
		"trust_policy":        trust,
		"max_concurrency":     2,
		"status":              "online",
	})
	return mergeFields(m, extra)
}

func profilePayload(secretRefs []string) map[string]any {
	if secretRefs == nil {
		secretRefs = []string{}
	}
	return mergeFields(baseEnvelope("prf"), map[string]any{
		"preferred_isolation_order": []string{"container-rootless"},
		"specs_by_isolation":        map[string]any{"container-rootless": map[string]any{"image": "ghcr.io/chefgroep/rust-ci:1"}},
		"default_resources":         map[string]any{"cpu_millis": 2000, "memory_bytes": int64(2) << 30},
		"timeout_sec":               1800,
		"cache_policy":              "read_write",
		"allowed_secret_refs":       secretRefs,
	})
}

func cacheStorePayload(endpoint, secretRefID string) map[string]any {
	if endpoint == "" {
		endpoint = "https://cache.e2e.invalid"
	}
	return mergeFields(baseEnvelope("csh"), map[string]any{
		"endpoint":        endpoint,
		"bucket":          "e2e-cache",
		"secret_ref":      secretRefID,
		"presign_ttl_sec": 300,
		"part_size_bytes": int64(5) << 20,
		"namespace_policy": map[string]any{
			"trusted":   "trusted",
			"untrusted": "untrusted",
		},
	})
}

func secretRefPayload(provider, uri string, bindings []string) map[string]any {
	if bindings == nil {
		bindings = []string{"ci", "cache"}
	}
	return mergeFields(baseEnvelope("sec"), map[string]any{
		"provider":         provider,
		"external_uri":     uri,
		"rotation_version": 1,
		"allowed_bindings": bindings,
	})
}

func sourcePayload(trust, secretRefID string) map[string]any {
	return mergeFields(baseEnvelope("src"), map[string]any{
		"trust_tier":        trust,
		"secret_ref":        secretRefID,
		"cron_priority_cap": 10,
		"label_mapping":     map[string]string{"rust-heavy": "rust"},
	})
}

func rulePayload(poolID, profileID string, budgetRef any) map[string]any {
	return mergeFields(baseEnvelope("rul"), map[string]any{
		"when":              map[string]any{"source_class": "pr"},
		"then":              map[string]any{"queue": "default"},
		"pool_id":           poolID,
		"apply_profile":     profileID,
		"allowed_isolation": []string{"container-rootless"},
		"weights":           map[string]float64{"fit": 0.3, "load": 0.3, "pressure": 0.2, "latency": 0.1, "health": 0.05, "cost": 0.05},
		"psi_thresholds":    map[string]float64{"cpu_avg10": 40, "mem_avg10": 15, "io_avg10": 30},
		"tier_hysteresis":   0.15,
		"preemption":        false,
		"burst_budget_ref":  budgetRef,
	})
}

func jobPayload(tenantID, poolID, sourceID, profileID, trust, idemKey string, budgetID any) map[string]any {
	m := mergeFields(baseEnvelope("job"), map[string]any{
		"tenant_id":       tenantID,
		"pool_id":         poolID,
		"source_id":       sourceID,
		"profile_id":      profileID,
		"priority":        10,
		"trust_tier":      trust,
		"idempotency_key": idemKey,
		"state":           "queued",
	})
	if budgetID != nil {
		m["budget_id"] = budgetID
	}
	return m
}

func budgetPayload(unit, window string, limit int64) map[string]any {
	return mergeFields(baseEnvelope("bud"), map[string]any{
		"unit":     unit,
		"window":   window,
		"limit":    limit,
		"reserved": 0,
		"spent":    0,
	})
}

func quotaPayload(tenantID string, maxConcurrent, maxQueued int64) map[string]any {
	return mergeFields(baseEnvelope("qta"), map[string]any{
		"tenant_id":               tenantID,
		"max_concurrent_jobs":     maxConcurrent,
		"max_queued_jobs":         maxQueued,
		"max_burst_spend_usd_24h": 50.0,
		"max_api_rps":             100,
		"max_active_ws_streams":   10,
	})
}

func leasePayload(key, holderID string, fence int64) map[string]any {
	return mergeFields(baseEnvelope("exl"), map[string]any{
		"key":         key,
		"holder_id":   holderID,
		"fence_token": fence,
		"expires_at":  time.Now().UTC().Add(5 * time.Minute).Format(time.RFC3339),
	})
}

func approvalPayload(action, resourceID string) map[string]any {
	return mergeFields(baseEnvelope("apr"), map[string]any{
		"action":      action,
		"resource_id": resourceID,
		"status":      "pending",
	})
}

func webhookDestPayload(endpoint string, secretRefs, eventTypes []string) map[string]any {
	return mergeFields(baseEnvelope("sub"), map[string]any{
		"endpoint":    endpoint,
		"secret_refs": secretRefs,
		"event_types": eventTypes,
	})
}

type seededTopology struct {
	SecretID  string
	PoolID    string
	SysID     string
	ProfileID string
	SourceID  string
	BudgetID  string
	RuleID    string
}

func (e *liveEnv) createControlResource(t *testing.T, path string, payload map[string]any) (map[string]any, string) {
	t.Helper()
	hdrs := map[string]string{"Idempotency-Key": newIdemKey()}
	status, hdr, body, obj := e.doJSON(t.Context(), t, http.MethodPost, path, e.ControlToken, hdrs, payload)
	mustStatus(t, status, http.StatusCreated, body)
	return obj, mustETag(t, hdr)
}

func (e *liveEnv) seedStandardTopology(t *testing.T) seededTopology {
	t.Helper()
	sec, _ := e.createControlResource(t, "/v1/control/secret-refs", secretRefPayload("env", "E2E_DUMMY_SECRET", []string{"ci", "cache", "source"}))
	secID, _ := sec["id"].(string)

	pool, _ := e.createControlResource(t, "/v1/control/pools", poolPayload("e2e-pool", []map[string]any{
		{"tier": 1, "placement": "spread"},
		{"tier": 2, "placement": "binpack"},
	}))
	poolID, _ := pool["id"].(string)

	bud, _ := e.createControlResource(t, "/v1/control/budgets", budgetPayload("credits", "rolling_24h", 1000))
	budID, _ := bud["id"].(string)

	sys, _ := e.createControlResource(t, "/v1/control/systems", systemPayload(poolID, "", 1, "trusted_and_untrusted", []string{"jit_ephemeral"}, nil))
	sysID, _ := sys["id"].(string)

	prf, _ := e.createControlResource(t, "/v1/control/profiles", profilePayload([]string{secID}))
	prfID, _ := prf["id"].(string)

	src, _ := e.createControlResource(t, "/v1/control/sources", sourcePayload("trusted", secID))
	srcID, _ := src["id"].(string)

	rul, _ := e.createControlResource(t, "/v1/control/rules", rulePayload(poolID, prfID, budID))
	rulID, _ := rul["id"].(string)

	return seededTopology{
		SecretID:  secID,
		PoolID:    poolID,
		SysID:     sysID,
		ProfileID: prfID,
		SourceID:  srcID,
		BudgetID:  budID,
		RuleID:    rulID,
	}
}

func verifyControlCRUD(t *testing.T, e *liveEnv, path string, createPayload, updatePayload map[string]any) string {
	t.Helper()
	created, etag := e.createControlResource(t, path, createPayload)
	id, _ := created["id"].(string)
	if id == "" {
		t.Fatalf("POST %s returned empty id", path)
	}

	st, gHdr, gBody, gObj := e.doJSON(t.Context(), t, http.MethodGet, path+"/"+id, e.ControlToken, nil, nil)
	mustStatus(t, st, http.StatusOK, gBody)
	if gObj["id"] != id {
		t.Fatalf("GET %s/%s id = %v; want %s", path, id, gObj["id"], id)
	}
	_ = mustETag(t, gHdr)

	st, _, lBody, lObj := e.doJSON(t.Context(), t, http.MethodGet, path, e.ControlToken, nil, nil)
	mustStatus(t, st, http.StatusOK, lBody)
	if items, ok := lObj["items"].([]any); !ok || len(items) == 0 {
		t.Fatalf("GET %s items empty: %v", path, lObj)
	}

	updatePayload["id"] = id
	st, uHdr, uBody, _ := e.doJSON(t.Context(), t, http.MethodPut, path+"/"+id, e.ControlToken, map[string]string{"If-Match": etag}, updatePayload)
	mustStatus(t, st, http.StatusOK, uBody)
	newETag := mustETag(t, uHdr)

	st, _, dBody, _ := e.doJSON(t.Context(), t, http.MethodDelete, path+"/"+id, e.ControlToken, map[string]string{"If-Match": newETag}, nil)
	mustStatus(t, st, http.StatusNoContent, dBody)
	return id
}

func readSSEFrames(ctx context.Context, r io.Reader, limit int) ([]map[string]string, error) {
	scanner := bufio.NewScanner(r)
	var frames []map[string]string
	cur := map[string]string{}
	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return frames, ctx.Err()
		default:
		}
		line := scanner.Text()
		if line == "" {
			if len(cur) > 0 {
				frames = append(frames, cur)
				cur = map[string]string{}
				if len(frames) >= limit {
					return frames, nil
				}
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if k, v, ok := strings.Cut(line, ":"); ok {
			cur[strings.TrimSpace(k)] = strings.TrimSpace(v)
		}
	}
	return frames, scanner.Err()
}

func staticAWSCreds(ak, sk string) aws.CredentialsProvider {
	return aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: ak, SecretAccessKey: sk}, nil
	})
}
