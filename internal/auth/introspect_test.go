package auth

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
	"github.com/lestrrat-go/jwx/v4/jwa"
	"github.com/lestrrat-go/jwx/v4/jws"
	"github.com/lestrrat-go/jwx/v4/jwt"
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
	t.Cleanup(s.Close)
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

	// Inactive token -> 401 with exact RFC 9457 code "token_inactive", never falls back.
	inactive := newIntrospection(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"active":false}`))
	})
	a, _ = NewIntrospectingAuthenticator(newIntrospector(t, inactive.URL, time.Second), nil)
	if _, err := a.Authenticate(t.Context(), get, "tok"); !errors.Is(err, ErrTokenInactive) {
		t.Fatalf("inactive err = %v; want ErrTokenInactive (401)", err)
	}
	if StatusCode(ErrTokenInactive) != http.StatusUnauthorized {
		t.Error("inactive token must map to 401")
	}
	if ProblemCode(ErrTokenInactive) != "token_inactive" {
		t.Errorf("ProblemCode(ErrTokenInactive) = %q; want token_inactive", ProblemCode(ErrTokenInactive))
	}
	inactiveReq := httptest.NewRequest(http.MethodGet, "/v1/control/pools", nil)
	inactiveReq.Header.Set("Authorization", "Bearer tok")
	rec := serveAuthed(t, a, inactiveReq, func(*Principal) {})
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("inactive HTTP status = %d; want 401", rec.Code)
	}
	body := decodeProblem(t, rec)
	if body["code"] != "token_inactive" {
		t.Errorf("inactive RFC 9457 code = %v; want token_inactive", body["code"])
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
	// Mutating and unknown/non-standard methods still fail closed even with a valid local JWT.
	for _, method := range []string{http.MethodDelete, "PROPFIND", "CUSTOM"} {
		mutReq := httptest.NewRequest(method, "/v1/control/pools/pol_1", nil)
		if _, err := a.Authenticate(t.Context(), mutReq, raw); !errors.Is(err, ErrIntrospectionUnavailable) {
			t.Fatalf("%s err = %v; want ErrIntrospectionUnavailable", method, err)
		}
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
	for _, m := range []string{
		http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete,
		"PROPFIND", "CUSTOM", http.MethodTrace, http.MethodConnect, "",
	} {
		if !isMutating(m) {
			t.Errorf("%q not mutating (must fail closed)", m)
		}
	}
	for _, m := range []string{http.MethodGet, http.MethodHead, http.MethodOptions} {
		if isMutating(m) {
			t.Errorf("%s wrongly mutating", m)
		}
	}
}

func TestIntrospectHeadersClonedNoDuplicationAndValidation(t *testing.T) {
	var (
		mu        sync.Mutex
		gotAuth   string
		gotCT     []string
		gotAccept []string
		gotExtra  string
	)
	srv := newIntrospection(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuth = r.Header.Get("Authorization")
		gotCT = append([]string(nil), r.Header.Values("Content-Type")...)
		gotAccept = append([]string(nil), r.Header.Values("Accept")...)
		gotExtra = r.Header.Get("X-Mutated")
		mu.Unlock()
		activeHandler(w, r)
	})
	client, err := httpclient.New("auth", "test")
	if err != nil {
		t.Fatal(err)
	}
	hdr := http.Header{
		"Authorization": {"Basic abc"},
		"Content-Type":  {"text/plain"},
		"Accept":        {"text/html"},
	}
	intro, err := NewIntrospector(IntrospectorConfig{
		URL: srv.URL, Client: client, Timeout: time.Second, MaxBodyBytes: 1 << 20, Headers: hdr,
		Now: func() time.Time { return testNow },
	})
	if err != nil {
		t.Fatal(err)
	}

	// Mutate caller's map concurrently with Introspect to prove defensive Clone under -race.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 50 {
			hdr.Set("Authorization", "Basic mutated")
			hdr.Set("X-Mutated", "yes")
		}
	}()
	if _, err := intro.Introspect(t.Context(), "t"); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	mu.Lock()
	if gotAuth != "Basic abc" {
		t.Errorf("static header corrupted or not forwarded: %q", gotAuth)
	}
	if gotExtra != "" {
		t.Errorf("caller map mutation leaked into request: %q", gotExtra)
	}
	if len(gotCT) != 1 || gotCT[0] != "application/x-www-form-urlencoded" {
		t.Errorf("Content-Type headers = %v; want single application/x-www-form-urlencoded", gotCT)
	}
	if len(gotAccept) != 1 || gotAccept[0] != "application/json" {
		t.Errorf("Accept headers = %v; want single application/json", gotAccept)
	}
	mu.Unlock()
	<-srv.lastUA
	<-srv.lastToken

	// active:true with empty sub/username/client_id must be rejected with ErrToken.
	emptySub := newIntrospection(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"active":true}`))
	})
	introEmpty, err := NewIntrospector(IntrospectorConfig{
		URL: emptySub.URL, Client: client, Timeout: time.Second, MaxBodyBytes: 1 << 20,
		Now: func() time.Time { return testNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := introEmpty.Introspect(t.Context(), "t"); !errors.Is(err, ErrToken) {
		t.Fatalf("empty subject err = %v; want ErrToken", err)
	}

	// active:true with exp <= now must be rejected with ErrTokenExpired.
	expiredSrv := newIntrospection(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"active":true,"sub":"worker-7","exp":1700000000}`))
	})
	introExp, err := NewIntrospector(IntrospectorConfig{
		URL: expiredSrv.URL, Client: client, Timeout: time.Second, MaxBodyBytes: 1 << 20,
		Now: func() time.Time { return testNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := introExp.Introspect(t.Context(), "t"); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("expired introspection err = %v; want ErrTokenExpired", err)
	}

	// Optional Audience mismatch must be rejected with ErrToken.
	introAud, err := NewIntrospector(IntrospectorConfig{
		URL: srv.URL, Client: client, Timeout: time.Second, MaxBodyBytes: 1 << 20,
		Audience: "other-aud",
		Now:      func() time.Time { return testNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := introAud.Introspect(t.Context(), "t"); !errors.Is(err, ErrToken) {
		t.Fatalf("audience mismatch err = %v; want ErrToken", err)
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

func TestIntrospectClientAuthValidation(t *testing.T) {
	client, err := httpclient.New("auth", "test")
	if err != nil {
		t.Fatal(err)
	}
	base := IntrospectorConfig{URL: "http://example.invalid/introspect", Client: client, Timeout: time.Second, MaxBodyBytes: 1 << 20}
	cases := map[string]func(*IntrospectorConfig){
		"client_id without secret": func(c *IntrospectorConfig) { c.ClientID = "cid" },
		"secret without client_id": func(c *IntrospectorConfig) { c.ClientSecret = "sec" },
		"invalid auth method": func(c *IntrospectorConfig) {
			c.ClientID = "cid"
			c.ClientSecret = "sec"
			c.AuthMethod = "private_key_jwt"
		},
		"auth method without credentials": func(c *IntrospectorConfig) {
			c.AuthMethod = IntrospectAuthMethodPost
		},
		"conflicting Authorization header": func(c *IntrospectorConfig) {
			c.ClientID = "cid"
			c.ClientSecret = "sec"
			c.Headers = http.Header{"Authorization": {"Bearer conflict"}}
		},
	}
	for name, mutate := range cases {
		cfg := base
		mutate(&cfg)
		if _, err := NewIntrospector(cfg); err == nil {
			t.Errorf("%s: expected error, got nil", name)
		}
	}
}

func TestIntrospectClientSecretBasicEscaping(t *testing.T) {
	const (
		clientID     = "svc+id%20:one&two=3"
		clientSecret = "sec+ret%value:with/chars&more=4"
	)
	var gotAuth string
	var gotFormID, gotFormSecret string
	srv := newIntrospection(t, func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotFormID = r.PostForm.Get("client_id")
		gotFormSecret = r.PostForm.Get("client_secret")
		activeHandler(w, r)
	})
	client, err := httpclient.New("auth", "test")
	if err != nil {
		t.Fatal(err)
	}
	intro, err := NewIntrospector(IntrospectorConfig{
		URL:          srv.URL,
		Client:       client,
		Timeout:      2 * time.Second,
		MaxBodyBytes: 1 << 20,
		ClientID:     clientID,
		ClientSecret: clientSecret,
	})
	if err != nil {
		t.Fatalf("NewIntrospector: %v", err)
	}
	if _, err := intro.Introspect(t.Context(), "opaque-tok"); err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if gotFormID != "" || gotFormSecret != "" {
		t.Fatalf("basic auth must not send form credentials: id=%q secret=%q", gotFormID, gotFormSecret)
	}
	if !strings.HasPrefix(gotAuth, "Basic ") {
		t.Fatalf("Authorization = %q; want Basic ...", gotAuth)
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(gotAuth, "Basic "))
	if err != nil {
		t.Fatalf("base64 decode: %v", err)
	}
	parts := strings.SplitN(string(decoded), ":", 2)
	if len(parts) != 2 {
		t.Fatalf("decoded basic auth %q missing separator", string(decoded))
	}
	gotID, err := url.QueryUnescape(parts[0])
	if err != nil {
		t.Fatalf("unescape client_id: %v", err)
	}
	gotSecret, err := url.QueryUnescape(parts[1])
	if err != nil {
		t.Fatalf("unescape client_secret: %v", err)
	}
	if gotID != clientID || gotSecret != clientSecret {
		t.Fatalf("unescaped basic auth = (%q, %q); want (%q, %q)", gotID, gotSecret, clientID, clientSecret)
	}
}

func TestIntrospectClientSecretPostAnd401Redaction(t *testing.T) {
	const (
		clientID     = "svc-post+id"
		clientSecret = "super-secret+post:val"
	)
	var gotAuth, gotID, gotSecret string
	srv := newIntrospection(t, func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotID = r.PostForm.Get("client_id")
		gotSecret = r.PostForm.Get("client_secret")
		activeHandler(w, r)
	})
	client, err := httpclient.New("auth", "test")
	if err != nil {
		t.Fatal(err)
	}
	intro, err := NewIntrospector(IntrospectorConfig{
		URL:          srv.URL,
		Client:       client,
		Timeout:      2 * time.Second,
		MaxBodyBytes: 1 << 20,
		ClientID:     clientID,
		ClientSecret: clientSecret,
		AuthMethod:   IntrospectAuthMethodPost,
	})
	if err != nil {
		t.Fatalf("NewIntrospector: %v", err)
	}
	if _, err := intro.Introspect(t.Context(), "opaque-tok"); err != nil {
		t.Fatalf("Introspect: %v", err)
	}
	if gotAuth != "" {
		t.Fatalf("client_secret_post must omit Authorization header, got %q", gotAuth)
	}
	if gotID != clientID || gotSecret != clientSecret {
		t.Fatalf("form credentials = (%q, %q); want (%q, %q)", gotID, gotSecret, clientID, clientSecret)
	}

	// HTTP 401 invalid_client maps to ErrIntrospectionUnavailable without leaking secret.
	unauth := newIntrospection(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"invalid_client"}`))
	})
	intro401, err := NewIntrospector(IntrospectorConfig{
		URL:          unauth.URL,
		Client:       client,
		Timeout:      2 * time.Second,
		MaxBodyBytes: 1 << 20,
		ClientID:     clientID,
		ClientSecret: clientSecret,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = intro401.Introspect(t.Context(), "opaque-tok")
	if !errors.Is(err, ErrIntrospectionUnavailable) {
		t.Fatalf("401 err = %v; want ErrIntrospectionUnavailable", err)
	}
	if strings.Contains(err.Error(), clientSecret) {
		t.Fatalf("401 error leaked client secret: %v", err)
	}

	// Transport error that echoes secret or basic header must be redacted.
	leakingClient := doerFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("dial failed with " + clientSecret + " and " + formatBasicClientAuth(clientID, clientSecret))
	})
	introLeak, err := NewIntrospector(IntrospectorConfig{
		URL:          "http://example.invalid/introspect",
		Client:       leakingClient,
		Timeout:      time.Second,
		MaxBodyBytes: 1 << 20,
		ClientID:     clientID,
		ClientSecret: clientSecret,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = introLeak.Introspect(t.Context(), "opaque-tok")
	if !errors.Is(err, ErrIntrospectionUnavailable) {
		t.Fatalf("transport err = %v; want ErrIntrospectionUnavailable", err)
	}
	if strings.Contains(err.Error(), clientSecret) || strings.Contains(err.Error(), "Basic ") {
		t.Fatalf("transport error leaked credentials: %v", err)
	}
}

func TestIntrospectPreservesErrorChainWhileRedactingSecret(t *testing.T) {
	const (
		clientID     = "svc-timeout"
		clientSecret = "timeout-secret-val"
	)
	doer := doerFunc(func(*http.Request) (*http.Response, error) {
		return nil, fmt.Errorf("request with %s failed: %w", clientSecret, context.DeadlineExceeded)
	})
	intro, err := NewIntrospector(IntrospectorConfig{
		URL:          "http://example.invalid/introspect",
		Client:       doer,
		Timeout:      time.Second,
		MaxBodyBytes: 1 << 20,
		ClientID:     clientID,
		ClientSecret: clientSecret,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = intro.Introspect(t.Context(), "opaque-tok")
	if !errors.Is(err, ErrIntrospectionUnavailable) {
		t.Fatalf("err = %v; want ErrIntrospectionUnavailable", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("errors.Is(err, context.DeadlineExceeded) = false; err = %v", err)
	}
	if strings.Contains(err.Error(), clientSecret) {
		t.Fatalf("error leaked client secret: %v", err)
	}
	if !strings.Contains(err.Error(), "[redacted]") {
		t.Fatalf("error missing [redacted] marker: %v", err)
	}
}

type doerFunc func(*http.Request) (*http.Response, error)

func (f doerFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }

func TestIntrospectorDualAudiences(t *testing.T) {
	client := agentClient(t)
	const canonicalAud = "https://orchestra.chefgroep.online"
	const legacyAud = "chefgroep-orchestrator"

	for _, tc := range []struct {
		name   string
		aud    string
		compat []string
	}{
		{name: "wildcard primary", aud: "*"},
		{name: "wildcard compat", aud: canonicalAud, compat: []string{"*"}},
		{name: "empty compat", aud: canonicalAud, compat: []string{" "}},
		{name: "compat without primary", aud: "", compat: []string{legacyAud}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewIntrospector(IntrospectorConfig{
				URL:                    "https://auth.example.test/oauth/introspect",
				Client:                 client,
				Timeout:                time.Second,
				MaxBodyBytes:           1 << 20,
				Audience:               tc.aud,
				CompatibilityAudiences: tc.compat,
			}); err == nil {
				t.Fatalf("NewIntrospector(%s) succeeded; want error", tc.name)
			}
		})
	}

	var responseBody string
	srv := newIntrospection(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(responseBody))
	})
	intro, err := NewIntrospector(IntrospectorConfig{
		URL:                    srv.URL,
		Client:                 client,
		Timeout:                time.Second,
		MaxBodyBytes:           1 << 20,
		Audience:               canonicalAud,
		CompatibilityAudiences: []string{legacyAud},
		Now:                    func() time.Time { return testNow },
	})
	if err != nil {
		t.Fatalf("NewIntrospector: %v", err)
	}

	for _, body := range []string{
		`{"active":true,"sub":"runner-1","scope":"control:lease:worker","aud":"https://orchestra.chefgroep.online"}`,
		`{"active":true,"sub":"runner-1","scope":"control:read","aud":"chefgroep-orchestrator"}`,
		`{"active":true,"sub":"runner-1","scope":"control:read","aud":["other","https://orchestra.chefgroep.online"]}`,
	} {
		responseBody = body
		p, err := intro.Introspect(t.Context(), "tok")
		if err != nil {
			t.Fatalf("Introspect(%s) error = %v; want nil", body, err)
		}
		if p.Subject != "runner-1" {
			t.Errorf("subject = %q; want runner-1", p.Subject)
		}
		<-srv.lastUA
		<-srv.lastToken
	}

	for _, body := range []string{
		`{"active":true,"sub":"runner-1","scope":"control:read","aud":"https://unrelated.chefgroep.online"}`,
		`{"active":true,"sub":"runner-1","scope":"control:read"}`,
	} {
		responseBody = body
		if _, err := intro.Introspect(t.Context(), "tok"); !errors.Is(err, ErrToken) {
			t.Fatalf("Introspect(%s) error = %v; want ErrToken", body, err)
		}
		<-srv.lastUA
		<-srv.lastToken
	}
}

func TestIntrospectingAuthenticatorRejectsRevokedAccount(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	denylist := NewRevocationDenylist(16, nowFn)

	jwks := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	local, err := NewVerifier(newSource(t, jwks.URL), VerifierConfig{
		Issuer:             testIssuer,
		Audience:           testAudience,
		MaxTokenTTL:        10 * time.Minute,
		KeyRefresh:         5 * time.Minute,
		MinRefreshInterval: time.Second,
		Denylist:           denylist,
		Now:                nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}

	responseBody := `{"active":true,"sub":"acct_revoked","scope":"control:read","jti":"jti_1","sid":"sid_1"}`
	srv := newIntrospection(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(responseBody))
	})

	// Case 1: Introspector itself has no Denylist, only local Verifier has Denylist.
	introNoDeny := newIntrospector(t, srv.URL, time.Second)
	authViaLocal, err := NewIntrospectingAuthenticator(introNoDeny, local)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/control/jobs", nil)
	if p, err := authViaLocal.Authenticate(t.Context(), req, "opaque-tok"); err != nil || p.Subject != "acct_revoked" {
		t.Fatalf("before revocation: p=%+v err=%v", p, err)
	}
	denylist.RevokeSubject("acct_revoked", 10*time.Minute)
	if _, err := authViaLocal.Authenticate(t.Context(), req, "opaque-tok"); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("after subject revocation (local denylist): err=%v; want ErrTokenRevoked", err)
	}

	// Revoking only JTI or SID in the local verifier's denylist must also reject introspected tokens.
	denylist.UnrevokeSubject("acct_revoked")
	denylist.RevokeJTI("jti_1", 10*time.Minute)
	if _, err := authViaLocal.Authenticate(t.Context(), req, "opaque-tok"); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("after jti revocation (local denylist): err=%v; want ErrTokenRevoked", err)
	}

	responseBody = `{"active":true,"sub":"acct_revoked","scope":"control:read","jti":"jti_2","sid":"sid_1"}`
	if p, err := authViaLocal.Authenticate(t.Context(), req, "opaque-tok"); err != nil || p.Subject != "acct_revoked" {
		t.Fatalf("with unrevoked jti_2 before sid revocation: p=%+v err=%v", p, err)
	}
	denylist.RevokeJTI("sid_1", 10*time.Minute)
	if _, err := authViaLocal.Authenticate(t.Context(), req, "opaque-tok"); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("after sid revocation (local denylist): err=%v; want ErrTokenRevoked", err)
	}

	// Case 2: Introspector configured with shared Denylist rejects revoked jti and sid too.
	client, err := httpclient.New("test", "0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	introWithDeny, err := NewIntrospector(IntrospectorConfig{
		URL:          srv.URL,
		Client:       client,
		Timeout:      time.Second,
		MaxBodyBytes: 4096,
		Denylist:     denylist,
		Now:          nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := introWithDeny.Introspect(t.Context(), "opaque-tok"); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("after sid revocation (introspector denylist): err=%v; want ErrTokenRevoked", err)
	}
}

func TestIntrospectingAuthenticatorOutageFallbackEnforcesIntrospectorDenylist(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }
	introDenylist := NewRevocationDenylist(16, nowFn)

	jwks := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	// Local verifier intentionally has NO denylist; only Introspector has one.
	local, err := NewVerifier(newSource(t, jwks.URL), VerifierConfig{
		Issuer:             testIssuer,
		Audience:           testAudience,
		MaxTokenTTL:        10 * time.Minute,
		KeyRefresh:         5 * time.Minute,
		MinRefreshInterval: time.Second,
		Now:                nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Introspection endpoint is down (503), triggering read-only local fallback.
	outageSrv := newIntrospection(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	client, err := httpclient.New("test", "0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	intro, err := NewIntrospector(IntrospectorConfig{
		URL:          outageSrv.URL,
		Client:       client,
		Timeout:      time.Second,
		MaxBodyBytes: 4096,
		Denylist:     introDenylist,
		Now:          nowFn,
	})
	if err != nil {
		t.Fatal(err)
	}
	auth, err := NewIntrospectingAuthenticator(intro, local)
	if err != nil {
		t.Fatal(err)
	}

	mintJWT := func(sub, jti, sid string) string {
		t.Helper()
		b := jwt.NewBuilder().
			Issuer(testIssuer).
			Audience([]string{testAudience}).
			Subject(sub).
			JwtID(jti).
			IssuedAt(now).
			Expiration(now.Add(5 * time.Minute))
		if sid != "" {
			b = b.Claim("sid", sid)
		}
		tok, err := b.Build()
		if err != nil {
			t.Fatalf("build token: %v", err)
		}
		hdrs := jws.NewHeaders()
		_ = hdrs.Set(jws.KeyIDKey, testKID)
		signed, err := jwt.Sign(tok, jwt.WithKey(jwa.EdDSA(), testSigner, jws.WithProtectedHeaders(hdrs)))
		if err != nil {
			t.Fatalf("sign token: %v", err)
		}
		return string(signed)
	}

	req := httptest.NewRequest(http.MethodGet, "/v1/control/jobs", nil)
	tok := mintJWT("acct_outage", "jti_outage_1", "sid_outage_1")

	// Before revocation, read-only local fallback succeeds during introspection outage.
	if p, err := auth.Authenticate(t.Context(), req, tok); err != nil || p.Subject != "acct_outage" {
		t.Fatalf("before revocation: p=%+v err=%v", p, err)
	}

	// Subject revoked only in Introspector's denylist must be rejected on read-only outage fallback.
	introDenylist.RevokeSubject("acct_outage", 10*time.Minute)
	if _, err := auth.Authenticate(t.Context(), req, tok); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("after subject revocation during outage: err=%v; want ErrTokenRevoked", err)
	}

	// JTI revoked only in Introspector's denylist must be rejected on read-only outage fallback.
	introDenylist.UnrevokeSubject("acct_outage")
	introDenylist.RevokeJTI("jti_outage_1", 10*time.Minute)
	if _, err := auth.Authenticate(t.Context(), req, tok); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("after jti revocation during outage: err=%v; want ErrTokenRevoked", err)
	}

	// SID revoked only in Introspector's denylist must be rejected on read-only outage fallback.
	tok2 := mintJWT("acct_outage", "jti_outage_2", "sid_outage_1")
	if p, err := auth.Authenticate(t.Context(), req, tok2); err != nil || p.Subject != "acct_outage" {
		t.Fatalf("before sid revocation: p=%+v err=%v", p, err)
	}
	introDenylist.RevokeJTI("sid_outage_1", 10*time.Minute)
	if _, err := auth.Authenticate(t.Context(), req, tok2); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("after sid revocation during outage: err=%v; want ErrTokenRevoked", err)
	}
}

func TestIntrospectConfirmationClaimFailClosed(t *testing.T) {
	var body string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	intro := newIntrospector(t, srv.URL, 2*time.Second)

	// Omitted cnf stays unbound; valid cnf.jkt is preserved.
	for _, tc := range []struct {
		name    string
		payload string
		wantJKT string
	}{
		{name: "omitted cnf", payload: `{"active":true,"sub":"worker-7"}`, wantJKT: ""},
		{name: "valid cnf.jkt", payload: `{"active":true,"sub":"worker-7","cnf":{"jkt":"thumbprint-123"}}`, wantJKT: "thumbprint-123"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body = tc.payload
			p, err := intro.Introspect(t.Context(), "opaque-tok")
			if err != nil {
				t.Fatalf("Introspect(%s): %v", tc.payload, err)
			}
			if p.ConfirmationJKT != tc.wantJKT {
				t.Fatalf("ConfirmationJKT = %q; want %q", p.ConfirmationJKT, tc.wantJKT)
			}
		})
	}

	// Null, empty, non-object, invalid jkt, and unsupported RFC 7800/8705 cnf
	// members must fail closed with ErrToken.
	for _, tc := range []struct {
		name    string
		payload string
	}{
		{name: "null cnf", payload: `{"active":true,"sub":"worker-7","cnf":null}`},
		{name: "empty object", payload: `{"active":true,"sub":"worker-7","cnf":{}}`},
		{name: "string cnf", payload: `{"active":true,"sub":"worker-7","cnf":"bad"}`},
		{name: "array cnf", payload: `{"active":true,"sub":"worker-7","cnf":[]}`},
		{name: "null jkt", payload: `{"active":true,"sub":"worker-7","cnf":{"jkt":null}}`},
		{name: "empty jkt", payload: `{"active":true,"sub":"worker-7","cnf":{"jkt":""}}`},
		{name: "whitespace jkt", payload: `{"active":true,"sub":"worker-7","cnf":{"jkt":"   "}}`},
		{name: "internal space jkt", payload: `{"active":true,"sub":"worker-7","cnf":{"jkt":"a b"}}`},
		{name: "numeric jkt", payload: `{"active":true,"sub":"worker-7","cnf":{"jkt":123}}`},
		{name: "x5t#S256 only", payload: `{"active":true,"sub":"worker-7","cnf":{"x5t#S256":"abc"}}`},
		{name: "jkt with x5t#S256", payload: `{"active":true,"sub":"worker-7","cnf":{"jkt":"abc","x5t#S256":"def"}}`},
		{name: "jwk", payload: `{"active":true,"sub":"worker-7","cnf":{"jwk":{"kty":"OKP"}}}`},
		{name: "jwe", payload: `{"active":true,"sub":"worker-7","cnf":{"jwe":"enc"}}`},
		{name: "kid", payload: `{"active":true,"sub":"worker-7","cnf":{"kid":"k1"}}`},
		{name: "jku", payload: `{"active":true,"sub":"worker-7","cnf":{"jku":"https://auth.example/jwks"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body = tc.payload
			p, err := intro.Introspect(t.Context(), "opaque-tok")
			if !errors.Is(err, ErrToken) || p != nil {
				t.Fatalf("Introspect(%s) = (%+v, %v); want (nil, ErrToken)", tc.payload, p, err)
			}
		})
	}
}
