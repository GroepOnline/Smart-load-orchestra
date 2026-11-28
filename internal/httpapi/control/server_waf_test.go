package control

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

func testWAFConfig(now func() time.Time) WAFConfig {
	return WAFConfig{MaxBodyBytes: 4096, RateLimitRequests: 100, RateLimitWindow: time.Minute, Now: now}
}

func testControlChain(t *testing.T, cfg WAFConfig) (http.Handler, *customStubService) {
	t.Helper()
	stub := &customStubService{}
	strictTransport := &Transport{CustomTransport: NewCustomTransport(stub, 20)}
	core := NewStrictHTTPHandler(strictTransport)
	authed := auth.RequireAuthentication(auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) {
		return &auth.Principal{Subject: "subject", Scopes: []string{"control"}}, nil
	}), core)
	handler, err := NewWAFMiddleware(cfg, authed)
	if err != nil {
		t.Fatal(err)
	}
	return handler, stub
}

func TestControlHTTPRoundTripThroughWAFAuthAndStrictServer(t *testing.T) {
	now := time.Date(2026, 11, 28, 2, 0, 0, 0, time.UTC)
	handler, _ := testControlChain(t, testWAFConfig(func() time.Time { return now }))
	req := httptest.NewRequest(http.MethodGet, "/v1/control/meta/capabilities", nil)
	req.Header.Set("Authorization", "Bearer token")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var body Capabilities
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.SchemaCount != 20 || len(body.Planes) != 1 || body.Planes[0] != "control" {
		t.Fatalf("body=%+v", body)
	}
}

func TestControlHTTPAuthenticationIsRequired(t *testing.T) {
	now := time.Now
	handler, _ := testControlChain(t, testWAFConfig(now))
	req := httptest.NewRequest(http.MethodGet, "/v1/control/meta/capabilities", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Type"); got != "application/problem+json" {
		t.Fatalf("content-type=%q", got)
	}
}

func TestControlHTTPBindErrorUsesProblemDetails(t *testing.T) {
	now := time.Now
	handler, _ := testControlChain(t, testWAFConfig(now))
	req := httptest.NewRequest(http.MethodPost, "/v1/control/rules/evaluate", strings.NewReader(`{`))
	req.Header.Set("Authorization", "Bearer token")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "eval-test")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	var body Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Code == nil || *body.Code != ProblemCodeERRBADREQUEST {
		t.Fatalf("problem=%+v", body)
	}
}

func TestWAFMiddlewareRateLimitAndBodyLimit(t *testing.T) {
	now := time.Date(2026, 11, 28, 2, 0, 0, 0, time.UTC)
	cfg := testWAFConfig(func() time.Time { return now })
	cfg.RateLimitRequests = 1
	handler, _ := testControlChain(t, cfg)
	newReq := func() (*httptest.ResponseRecorder, *http.Request) {
		req := httptest.NewRequest(http.MethodGet, "/v1/control/meta/capabilities", nil)
		req.Header.Set("Authorization", "Bearer token")
		return httptest.NewRecorder(), req
	}
	rec, req := newReq()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("first status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec, req = newReq()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second status=%d body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Retry-After"); got != "60" {
		t.Fatalf("retry-after=%q", got)
	}
	var problem Problem
	if err := json.Unmarshal(rec.Body.Bytes(), &problem); err != nil {
		t.Fatal(err)
	}
	if problem.Code == nil || *problem.Code != ProblemCodeERRRATELIMITED {
		t.Fatalf("problem=%+v", problem)
	}
	now = now.Add(time.Minute)
	rec, req = newReq()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("after window status=%d body=%s", rec.Code, rec.Body.String())
	}

	cfg.MaxBodyBytes = 2
	cfg.RateLimitRequests = 100
	handler, _ = testControlChain(t, cfg)
	oversized := httptest.NewRequest(http.MethodPost, "/v1/control/rules/evaluate", strings.NewReader(`{}x`))
	oversized.Header.Set("Authorization", "Bearer token")
	oversized.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, oversized)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized status=%d body=%s", rec.Code, rec.Body.String())
	}

	chunked := httptest.NewRequest(http.MethodPost, "/v1/control/rules/evaluate", strings.NewReader(`{"a":1}`))
	chunked.ContentLength = -1
	chunked.Header.Set("Authorization", "Bearer token")
	chunked.Header.Set("Idempotency-Key", "eval-test")
	chunked.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, chunked)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("chunked oversized status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestControlHandlerConfigValidation(t *testing.T) {
	validWAF := testWAFConfig(nil)
	for name, cfg := range map[string]HandlerConfig{
		"missing service":       {Authenticator: auth.AuthenticatorFunc(nil), DefaultPageLimit: 20, WAF: validWAF},
		"missing authenticator": {DefaultPageLimit: 20, WAF: validWAF},
		"invalid page limit":    {Authenticator: auth.AuthenticatorFunc(nil), WAF: validWAF},
		"invalid waf":           {Authenticator: auth.AuthenticatorFunc(nil), DefaultPageLimit: 20},
	} {
		if _, err := NewHandler(cfg); err == nil {
			t.Fatalf("%s unexpectedly valid", name)
		}
	}
}

func TestWAFValidationAndClientKey(t *testing.T) {
	if _, err := NewWAFMiddleware(WAFConfig{}, http.NotFoundHandler()); err == nil {
		t.Fatal("empty WAF config unexpectedly valid")
	}
	if got := clientKey("192.0.2.10:1234"); got != "192.0.2.10" {
		t.Fatalf("clientKey=%q", got)
	}
	if got := clientKey("192.0.2.10"); got != "192.0.2.10" {
		t.Fatalf("clientKey=%q", got)
	}
}
