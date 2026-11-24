package auth

import (
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/lestrrat-go/jwx/v4/jwa"
)

// introspectServer is a configurable RFC 7662 test endpoint.
type introspectServer struct {
	*httptest.Server
	lastUA    chan string
	lastToken chan string
	handler   func(w http.ResponseWriter, r *http.Request)
}

func newIntrospection(t *testing.T, handler func(w http.ResponseWriter, r *http.Request)) *introspectServer {
	t.Helper()
	s := &introspectServer{
		lastUA:    make(chan string, 8),
		lastToken: make(chan string, 8),
		handler:   handler,
	}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.lastUA <- r.Header.Get("User-Agent")
		if err := r.ParseForm(); err == nil {
			s.lastToken <- r.PostForm.Get("token")
		}
		s.handler(w, r)
	}))
	t.Cleanup(s.Server.Close)
	return s
}

func activeHandler(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"active":true,"sub":"worker-7","scope":"ci read","client_id":"ci","exp":1893456000,"aud":["ctrl"]}`))
}

func newIntrospector(t *testing.T, url string, timeout time.Duration) *Introspector {
	t.Helper()
	client, err := httpclient.New("auth", "test")
	if err != nil {
		t.Fatal(err)
	}
	intro, err := NewIntrospector(IntrospectorConfig{
		URL:          url,
		Client:       client,
		Timeout:      timeout,
		MaxBodyBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	return intro
}

func TestIntrospectActive(t *testing.T) {
	srv := newIntrospection(t, activeHandler)
	intro := newIntrospector(t, srv.URL, 2*time.Second)
	p, err := intro.Introspect(t.Context(), "opaque-token-1")
	if err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if p.Subject != "worker-7" || p.Method != MethodIntrospection {
		t.Errorf("principal = %+v", p)
	}
	if len(p.Scopes) != 2 || p.Scopes[0] != "ci" {
		t.Errorf("scopes = %v", p.Scopes)
	}
	if len(p.Audience) != 1 || p.Audience[0] != "ctrl" {
		t.Errorf("aud = %v", p.Audience)
	}
	if p.ExpiresAt.IsZero() {
		t.Error("expires not mapped")
	}
	if ua := <-srv.lastUA; ua != "chefgroep-exec-auth/test" {
		t.Errorf("introspection User-Agent = %q", ua)
	}
	if tok := <-srv.lastToken; tok != "opaque-token-1" {
		t.Errorf("posted token = %q", tok)
	}
}

func TestIntrospectInactive(t *testing.T) {
	srv := newIntrospection(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"active":false}`))
	})
	intro := newIntrospector(t, srv.URL, 2*time.Second)
	if _, err := intro.Introspect(t.Context(), "dead"); !errors.Is(err, ErrTokenInactive) {
		t.Fatalf("err = %v; want ErrTokenInactive", err)
	}
}

func TestIntrospectUnavailable(t *testing.T) {
	// 5xx endpoint
	srv := newIntrospection(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	})
	intro := newIntrospector(t, srv.URL, 2*time.Second)
	if _, err := intro.Introspect(t.Context(), "x"); !errors.Is(err, ErrIntrospectionUnavailable) {
		t.Fatalf("5xx err = %v; want ErrIntrospectionUnavailable", err)
	}
	// unreachable endpoint
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_ = listener.Close()
	intro = newIntrospector(t, "http://"+addr, 300*time.Millisecond)
	if _, err := intro.Introspect(t.Context(), "x"); !errors.Is(err, ErrIntrospectionUnavailable) {
		t.Fatalf("dial err = %v; want ErrIntrospectionUnavailable", err)
	}
	// timeout
	slow := newIntrospection(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
		}
		w.WriteHeader(http.StatusOK)
	})
	intro = newIntrospector(t, slow.URL, 50*time.Millisecond)
	if _, err := intro.Introspect(t.Context(), "x"); !errors.Is(err, ErrIntrospectionUnavailable) {
		t.Fatalf("timeout err = %v; want ErrIntrospectionUnavailable", err)
	}
	// malformed body
	bad := newIntrospection(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`not json`))
	})
	intro = newIntrospector(t, bad.URL, 2*time.Second)
	if _, err := intro.Introspect(t.Context(), "x"); !errors.Is(err, ErrIntrospectionUnavailable) {
		t.Fatalf("malformed err = %v; want ErrIntrospectionUnavailable", err)
	}
}

func TestNewIntrospectorValidation(t *testing.T) {
	client, err := httpclient.New("auth", "test")
	if err != nil {
		t.Fatal(err)
	}
	base := IntrospectorConfig{URL: "http://x", Client: client, Timeout: time.Second, MaxBodyBytes: 1}
	if _, err := NewIntrospector(base); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*IntrospectorConfig){
		"empty url":     func(c *IntrospectorConfig) { c.URL = "" },
		"nil client":    func(c *IntrospectorConfig) { c.Client = nil },
		"zero timeout":  func(c *IntrospectorConfig) { c.Timeout = 0 },
		"zero max body": func(c *IntrospectorConfig) { c.MaxBodyBytes = 0 },
	} {
		cfg := base
		mutate(&cfg)
		if _, err := NewIntrospector(cfg); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestIntrospectingAuthenticator(t *testing.T) {
	if _, err := NewIntrospectingAuthenticator(nil, nil); err == nil {
		t.Fatal("empty authenticator accepted")
	}

	srv := newIntrospection(t, activeHandler)
	intro := newIntrospector(t, srv.URL, 100*time.Millisecond)
	a, err := NewIntrospectingAuthenticator(intro, nil)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/control/pools", nil)
	p, err := a.Authenticate(t.Context(), req, "tok")
	if err != nil || p.Subject != "worker-7" {
		t.Fatalf("authenticate = %v, %+v", err, p)
	}
	<-srv.lastUA
	<-srv.lastToken

	// Introspection down + mutation -> 503 (fail closed).
	down := newIntrospection(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	a, _ = NewIntrospectingAuthenticator(newIntrospector(t, down.URL, time.Second), nil)
	_, aerr := a.Authenticate(t.Context(), req, "tok")
	if !errors.Is(aerr, ErrIntrospectionUnavailable) {
		t.Fatalf("mutation err = %v; want ErrIntrospectionUnavailable", aerr)
	}
	if StatusCode(aerr) != http.StatusServiceUnavailable {
		t.Error("down introspection on mutation must map to 503")
	}
	<-down.lastUA
	<-down.lastToken

	// Introspection down + read + no local -> 503.
	get := httptest.NewRequest(http.MethodGet, "/v1/control/pools", nil)
	if _, err := a.Authenticate(t.Context(), get, "tok"); !errors.Is(err, ErrIntrospectionUnavailable) {
		t.Fatalf("read err = %v; want ErrIntrospectionUnavailable", err)
	}

	// Inactive token -> 401, never falls back.
	inactive := newIntrospection(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"active":false}`))
	})
	a, _ = NewIntrospectingAuthenticator(newIntrospector(t, inactive.URL, time.Second), nil)
	if _, err := a.Authenticate(t.Context(), get, "tok"); !errors.Is(err, ErrToken) {
		t.Fatalf("inactive err = %v; want ErrToken (401)", err)
	}
	if StatusCode(err) != http.StatusUnauthorized {
		t.Error("inactive token must map to 401")
	}
}

func TestIntrospectingAuthenticatorLocalFallback(t *testing.T) {
	jwks := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	local := newTestVerifier(t, newSource(t, jwks.URL))

	down := newIntrospection(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	})
	a, err := NewIntrospectingAuthenticator(newIntrospector(t, down.URL, time.Second), local)
	if err != nil {
		t.Fatal(err)
	}
	raw := signToken(t, validClaims())

	// Read-only request falls back to local JWT verification.
	get := httptest.NewRequest(http.MethodGet, "/v1/control/pools", nil)
	p, err := a.Authenticate(t.Context(), get, raw)
	if err != nil || p.Subject != "sys_01JTEST" {
		t.Fatalf("fallback = %v, %+v", err, p)
	}
	// Mutating request still fails closed even with a valid local JWT.
	post := httptest.NewRequest(http.MethodDelete, "/v1/control/pools/pol_1", nil)
	if _, err := a.Authenticate(t.Context(), post, raw); !errors.Is(err, ErrIntrospectionUnavailable) {
		t.Fatalf("mutation err = %v; want ErrIntrospectionUnavailable", err)
	}
}

func TestIntrospectingAuthenticatorLocalOnly(t *testing.T) {
	jwks := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	local := newTestVerifier(t, newSource(t, jwks.URL))
	a, err := NewIntrospectingAuthenticator(nil, local)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/control/pools", nil)
	p, err := a.Authenticate(t.Context(), req, signToken(t, validClaims()))
	if err != nil || p.Subject != "sys_01JTEST" {
		t.Fatalf("local-only = %v, %+v", err, p)
	}
	if _, err := a.Authenticate(t.Context(), req, "garbage"); !errors.Is(err, ErrToken) {
		t.Fatalf("garbage err = %v; want ErrToken", err)
	}
}

func TestIsMutating(t *testing.T) {
	for _, m := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		if !isMutating(m) {
			t.Errorf("%s not mutating", m)
		}
	}
	for _, m := range []string{http.MethodGet, http.MethodHead, http.MethodOptions} {
		if isMutating(m) {
			t.Errorf("%s wrongly mutating", m)
		}
	}
}

func TestIntrospectHeadersAndBodyLimit(t *testing.T) {
	var gotAuth string
	srv := newIntrospection(t, func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		activeHandler(w, r)
	})
	client, err := httpclient.New("auth", "test")
	if err != nil {
		t.Fatal(err)
	}
	hdr := http.Header{"Authorization": {"Basic abc"}}
	intro, err := NewIntrospector(IntrospectorConfig{
		URL: srv.URL, Client: client, Timeout: time.Second, MaxBodyBytes: 1 << 20, Headers: hdr,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := intro.Introspect(t.Context(), "t"); err != nil {
		t.Fatal(err)
	}
	if gotAuth != "Basic abc" {
		t.Errorf("static header not forwarded: %q", gotAuth)
	}
	<-srv.lastUA
	<-srv.lastToken

	// Response over MaxBodyBytes -> unavailable.
	big := newIntrospection(t, activeHandler)
	intro, err = NewIntrospector(IntrospectorConfig{
		URL: big.URL, Client: client, Timeout: time.Second, MaxBodyBytes: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := intro.Introspect(t.Context(), "t"); !errors.Is(err, ErrIntrospectionUnavailable) {
		t.Fatalf("oversize err = %v; want ErrIntrospectionUnavailable", err)
	}
}

func TestResponseAud(t *testing.T) {
	if got := responseAud("x"); len(got) != 1 || got[0] != "x" {
		t.Errorf("string aud = %v", got)
	}
	if got := responseAud(""); got != nil {
		t.Errorf("empty aud = %v", got)
	}
	if got := responseAud([]any{"a", "b", 3}); len(got) != 2 {
		t.Errorf("array aud = %v", got)
	}
	if got := responseAud(42.0); got != nil {
		t.Errorf("numeric aud = %v", got)
	}
}
