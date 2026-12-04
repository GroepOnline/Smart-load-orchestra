//go:build integration

package control

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"io"
	"mime"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jwk"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// valkeyTestImage is the same pinned digest the A1.4 harness uses; here the
// container runs a single ephemeral node without any cluster or ACL setup.
const valkeyTestImage = "valkey/valkey@sha256:3ab0eca823ebbf0fe352476ebac330ac9e5f14b592b9a954eab296d341e81b0e"

// startValkey starts one throwaway Valkey node published loopback-only on a
// random host port and returns its host endpoint. There is no service reuse:
// every test owns the full container lifecycle.
func startValkey(t *testing.T) string {
	t.Helper()
	const port = "6379/tcp"
	c, err := testcontainers.Run(t.Context(), valkeyTestImage,
		testcontainers.WithEntrypoint("valkey-server"),
		testcontainers.WithCmd("--appendonly", "yes", "--appendfsync", "always"),
		testcontainers.WithExposedPorts(port),
		testcontainers.WithHostConfigModifier(func(cfg *container.HostConfig) {
			cfg.PortBindings = network.PortMap{
				network.MustParsePort(port): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "0"}},
			}
		}),
		testcontainers.WithWaitStrategy(wait.ForListeningPort(port).WithStartupTimeout(60*time.Second)),
	)
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatal(err)
	}
	mapped, err := c.MappedPort(t.Context(), port)
	if err != nil {
		t.Fatal(err)
	}
	return net.JoinHostPort("127.0.0.1", mapped.Port())
}

// startJWKS serves a one-key Ed25519 JWKS document over httptest and records
// whether the fetching client used the required chefgroep-exec-server
// User-Agent. Keys are ephemeral test material, never credentials.
func startJWKS(t *testing.T) (*httptest.Server, ed25519.PrivateKey, *atomic.Bool) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	jwkKey, err := jwk.Import[jwk.Key](pub)
	if err != nil {
		t.Fatal(err)
	}
	if err := jwkKey.Set(jwk.KeyIDKey, "a25-ed25519"); err != nil {
		t.Fatal(err)
	}
	if err := jwkKey.Set(jwk.AlgorithmKey, jwa.EdDSA()); err != nil {
		t.Fatal(err)
	}
	set := jwk.NewSet()
	if err := set.AddKey(jwkKey); err != nil {
		t.Fatal(err)
	}
	document, err := json.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	correctUA := &atomic.Bool{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/jwks.json" {
			http.NotFound(w, r)
			return
		}
		correctUA.Store(strings.HasPrefix(r.UserAgent(), "chefgroep-exec-server/"))
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write(document); err != nil {
			t.Errorf("write JWKS: %v", err)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, priv, correctUA
}

// controlToken mints a short-lived EdDSA operator token for the local JWKS
// branch, mirroring the claim shape the unit tests in cmd/chef-server use.
func controlToken(t *testing.T, key ed25519.PrivateKey, issuer, scope string) string {
	t.Helper()
	return scopedToken(t, key, issuer, "a25-operator", scope)
}

func scopedToken(t *testing.T, key ed25519.PrivateKey, issuer, subject, scope string) string {
	t.Helper()
	now := time.Now()
	token, err := jwt.NewBuilder().
		Subject(subject).
		Issuer(issuer).
		Audience([]string{"chefgroep-orchestrator"}).
		IssuedAt(now).
		Expiration(now.Add(5*time.Minute)).
		Claim("scope", scope).
		Build()
	if err != nil {
		t.Fatal(err)
	}
	headers := jws.NewHeaders()
	if err := headers.Set("kid", "a25-ed25519"); err != nil {
		t.Fatal(err)
	}
	signed, err := jwt.Sign(token, jwt.WithKey(jwa.EdDSA(), key, jws.WithProtectedHeaders(headers)))
	if err != nil {
		t.Fatal(err)
	}
	return string(signed)
}

// request performs one bounded HTTP call against the process under test and
// returns status, a body bounded to 1MiB and the full response headers.
func request(t *testing.T, method, url, bearer, payload string, headers http.Header) (int, []byte, http.Header) {
	t.Helper()
	client := &http.Client{Timeout: 3 * time.Second}
	var body io.Reader
	if payload != "" {
		body = strings.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	if headers != nil {
		req.Header = headers.Clone()
	}
	if payload != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		t.Fatalf("read %s body: %v", url, err)
	}
	return resp.StatusCode, data, resp.Header
}

// httpGet performs one bounded GET without extra headers and additionally
// parses the media type and bearer challenge the read-only assertions need.
func httpGet(t *testing.T, url, bearer string) (int, []byte, string, string) {
	t.Helper()
	status, body, headers := request(t, http.MethodGet, url, bearer, "", nil)
	mediaType := ""
	if ct := headers.Get("Content-Type"); ct != "" {
		var err error
		mediaType, _, err = mime.ParseMediaType(ct)
		if err != nil {
			t.Fatalf("parse content type %q: %v", ct, err)
		}
	}
	return status, body, mediaType, headers.Get("WWW-Authenticate")
}
