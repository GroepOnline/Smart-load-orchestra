package auth

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lestrrat-go/jwx/v4/jwa"
)

func serveAuthed(t *testing.T, a Authenticator, r *http.Request, onPrincipal func(*Principal)) *httptest.ResponseRecorder {
	t.Helper()
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := PrincipalFromContext(r.Context())
		if !ok {
			t.Error("principal missing from context")
		}
		onPrincipal(p)
		w.WriteHeader(http.StatusNoContent)
	})
	rec := httptest.NewRecorder()
	RequireAuthentication(a, next).ServeHTTP(rec, r)
	return rec
}

func decodeProblem(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("problem body: %v (%s)", err, rec.Body.String())
	}
	return body
}

func TestMiddlewareRejects(t *testing.T) {
	a := AuthenticatorFunc(func(_ context.Context, _ *http.Request, _ string) (*Principal, error) {
		t.Error("authenticator must not run on malformed requests")
		return nil, nil
	})
	cases := []struct {
		name       string
		header     string
		wantStatus int
		wantCode   string
		wantAuth   string
	}{
		{"missing", "", http.StatusUnauthorized, "missing_token", `Bearer`},
		{"not bearer", "Token abc", http.StatusUnauthorized, "malformed_token", `Bearer error="invalid_request"`},
		{"empty bearer", "Bearer ", http.StatusUnauthorized, "malformed_token", `Bearer error="invalid_request"`},
		{"bearer only", "Bearer", http.StatusUnauthorized, "malformed_token", `Bearer error="invalid_request"`},
		{"double space", "Bearer  ", http.StatusUnauthorized, "malformed_token", `Bearer error="invalid_request"`},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodGet, "/v1/node/sys_1/heartbeat", nil)
		if tc.header != "" {
			req.Header.Set("Authorization", tc.header)
		}
		rec := serveAuthed(t, a, req, func(*Principal) {})
		if rec.Code != tc.wantStatus {
			t.Errorf("%s: status = %d; want %d", tc.name, rec.Code, tc.wantStatus)
		}
		body := decodeProblem(t, rec)
		if body["status"].(float64) != float64(tc.wantStatus) {
			t.Errorf("%s: body status = %v", tc.name, body["status"])
		}
		if body["code"] != tc.wantCode {
			t.Errorf("%s: code = %v; want %s", tc.name, body["code"], tc.wantCode)
		}
		if body["type"] != "about:blank" || body["title"] != "Unauthorized" {
			t.Errorf("%s: problem shape = %v", tc.name, body)
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/problem+json" {
			t.Errorf("%s: content-type = %q", tc.name, ct)
		}
		if got := rec.Header().Get("WWW-Authenticate"); got != tc.wantAuth {
			t.Errorf("%s: WWW-Authenticate = %q; want %q", tc.name, got, tc.wantAuth)
		}
	}
}

func TestMiddlewarePrincipalFlow(t *testing.T) {
	a := AuthenticatorFunc(func(_ context.Context, _ *http.Request, token string) (*Principal, error) {
		if token != "good" {
			return nil, ErrToken
		}
		return &Principal{Subject: "sys_1", Method: MethodNodeJWT}, nil
	})
	req := httptest.NewRequest(http.MethodGet, "/v1/node/sys_1/heartbeat", nil)
	req.Header.Set("Authorization", "Bearer good")
	var got *Principal
	rec := serveAuthed(t, a, req, func(p *Principal) { got = p })
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d; want 204 (%s)", rec.Code, rec.Body.String())
	}
	if got == nil || got.Subject != "sys_1" {
		t.Fatalf("principal = %+v", got)
	}
}

func TestMiddlewareErrorStatuses(t *testing.T) {
	for _, tc := range []struct {
		err        error
		wantStatus int
		wantCode   string
	}{
		{ErrToken, 401, "unauthenticated"},
		{ErrTokenExpired, 401, "token_expired"},
		{ErrTokenInactive, 401, "token_inactive"},
		{ErrSubjectMismatch, 403, "subject_mismatch"},
		{ErrJWKSUnavailable, 503, "jwks_unavailable"},
		{ErrIntrospectionUnavailable, 503, "introspection_unavailable"},
		{ErrTokenTTLExceeded, 401, "token_ttl_exceeded"},
	} {
		a := AuthenticatorFunc(func(_ context.Context, _ *http.Request, _ string) (*Principal, error) {
			return nil, tc.err
		})
		req := httptest.NewRequest(http.MethodGet, "/v1/node/sys_1/heartbeat", nil)
		req.Header.Set("Authorization", "Bearer x")
		rec := serveAuthed(t, a, req, func(*Principal) {})
		if rec.Code != tc.wantStatus {
			t.Errorf("%v: status = %d; want %d", tc.err, rec.Code, tc.wantStatus)
		}
		body := decodeProblem(t, rec)
		if body["code"] != tc.wantCode {
			t.Errorf("%v: code = %v; want %s", tc.err, body["code"], tc.wantCode)
		}
		if detail, _ := body["detail"].(string); detail == "" {
			t.Errorf("%v: missing safe detail", tc.err)
		}
		if rec.Code == 401 && rec.Header().Get("WWW-Authenticate") == "" {
			t.Error("401 must carry WWW-Authenticate")
		}
	}
}

func TestNodeAuthenticatorSubjectBinding(t *testing.T) {
	jwks := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	v := newTestVerifier(t, newSource(t, jwks.URL))
	a, err := NewNodeAuthenticator(v, PathValueSubject("sysId"))
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("GET /v1/node/{sysId}/heartbeat", RequireAuthentication(a, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := PrincipalFromContext(r.Context())
		if !ok || p.Subject != "sys_01JTEST" || p.Method != MethodNodeJWT {
			t.Errorf("principal = %+v, %v", p, ok)
		}
		w.WriteHeader(http.StatusNoContent)
	})))
	token := signToken(t, validClaims())

	for path, want := range map[string]int{
		"/v1/node/sys_01JTEST/heartbeat": http.StatusNoContent,
		"/v1/node/sys_WRONG/heartbeat":   http.StatusForbidden,
	} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Errorf("%s: status = %d; want %d", path, rec.Code, want)
		}
	}

	// Authenticator without subject extractor skips the binding check.
	anySubj, err := NewNodeAuthenticator(v, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := anySubj.Authenticate(t.Context(), httptest.NewRequest(http.MethodGet, "/v1/node/enroll", nil), token); err != nil {
		t.Fatalf("unbound authenticate: %v", err)
	}

	// Extractor error surfaces as 401.
	broken, err := NewNodeAuthenticator(v, func(*http.Request) (string, error) {
		return "", errors.New("router exploded")
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := broken.Authenticate(t.Context(), httptest.NewRequest(http.MethodGet, "/x", nil), token); !errors.Is(err, ErrToken) {
		t.Fatalf("extractor err = %v; want ErrToken", err)
	}
	if _, err := NewNodeAuthenticator(nil, nil); err == nil {
		t.Error("nil verifier accepted")
	}
}

func TestNodeAuthenticatorFailsClosedOnMissingPathSubject(t *testing.T) {
	jwks := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	v := newTestVerifier(t, newSource(t, jwks.URL))
	token := signToken(t, validClaims())

	// Case 1: PathValueSubject("sysId") when middleware wraps ServeMux externally
	// (r.PathValue("sysId") is empty before routing) MUST fail closed (403, never 2xx).
	nodeAuth, err := NewNodeAuthenticator(v, PathValueSubject("sysId"))
	if err != nil {
		t.Fatal(err)
	}
	inner := http.NewServeMux()
	inner.HandleFunc("GET /v1/node/{sysId}/heartbeat", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	outer := RequireAuthentication(nodeAuth, inner)
	req := httptest.NewRequest(http.MethodGet, "/v1/node/sys_OTHER/heartbeat", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	outer.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("missing PathValue status = %d; want 403 (fail closed)", rec.Code)
	}
	body := decodeProblem(t, rec)
	if body["code"] != "subject_mismatch" {
		t.Errorf("missing PathValue code = %v; want subject_mismatch", body["code"])
	}

	// Case 2: PathValueSubject("") fails closed.
	if _, err := PathValueSubject("")(req); !errors.Is(err, ErrSubjectMismatch) {
		t.Fatalf("empty param name err = %v; want ErrSubjectMismatch", err)
	}

	// Case 3: Custom SubjectExtractor returning ("", nil) MUST fail closed (403, never 2xx).
	emptyExtractor, err := NewNodeAuthenticator(v, func(*http.Request) (string, error) {
		return "", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	rec2 := serveAuthed(t, emptyExtractor, req, func(*Principal) {
		t.Error("next handler ran when SubjectExtractor returned empty subject")
	})
	if rec2.Code != http.StatusForbidden {
		t.Fatalf("empty extractor status = %d; want 403 (fail closed)", rec2.Code)
	}

	// Case 4: Nil request with bound SubjectExtractor fails closed with ErrToken instead of panicking.
	if _, err := nodeAuth.Authenticate(t.Context(), nil, token); !errors.Is(err, ErrToken) {
		t.Fatalf("nil request err = %v; want ErrToken", err)
	}
}

func TestProblemCodeDeterministic(t *testing.T) {
	joined := errors.Join(ErrToken, ErrTokenInactive)
	for range 100 {
		if got := ProblemCode(joined); got != "token_inactive" {
			t.Fatalf("ProblemCode(joined) = %q; want token_inactive", got)
		}
	}
	for err, want := range map[error]string{
		ErrUnknownSecretProvider: "unknown_secret_provider",
		ErrInvalidSecretRef:      "invalid_secret_ref",
		ErrSecretBindingDenied:   "secret_binding_denied",
		ErrSecretNotFound:        "secret_not_found",
	} {
		if got := ProblemCode(err); got != want {
			t.Errorf("ProblemCode(%v) = %q; want %q", err, got, want)
		}
	}
}

func TestSetUserContextHook(t *testing.T) {
	var gotUser, gotMethod string
	prev := SetUserContextHook(func(_ context.Context, userID, authMethod string) {
		gotUser = userID
		gotMethod = authMethod
	})
	t.Cleanup(func() { SetUserContextHook(prev) })

	a := AuthenticatorFunc(func(context.Context, *http.Request, string) (*Principal, error) {
		return &Principal{Subject: "usr_hook", Method: MethodIntrospection}, nil
	})
	req := httptest.NewRequest(http.MethodGet, "/v1/control/jobs", nil)
	req.Header.Set("Authorization", "Bearer tok_123")
	rec := serveAuthed(t, a, req, func(*Principal) {})
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d; want 204", rec.Code)
	}
	if gotUser != "usr_hook" || gotMethod != string(MethodIntrospection) {
		t.Fatalf("hook got (%q, %q); want (%q, %q)", gotUser, gotMethod, "usr_hook", MethodIntrospection)
	}
}

func TestNormalizeNodeSubject(t *testing.T) {
	const validSys = "sys_01KE5Q8600V6EZPEFVZ0YEB8F0"
	cases := []struct {
		name   string
		in     string
		want   string
		wantOK bool
	}{
		{name: "exact_sys_id", in: validSys, want: validSys, wantOK: true},
		{name: "service_prefixed_sys_id", in: "service:" + validSys, want: validSys, wantOK: true},
		{name: "non_ulid_service_other_not_stripped", in: "service:sys_OTHER", want: "service:sys_OTHER", wantOK: true},
		{name: "unrelated_subject", in: "node-alpha", want: "node-alpha", wantOK: true},
		{name: "empty_subject", in: "", want: "", wantOK: false},
		{name: "whitespace_subject", in: "   ", want: "", wantOK: false},
		{name: "bare_service_prefix", in: "service:", want: "", wantOK: false},
		{name: "double_service_prefix", in: "service:service:" + validSys, want: "", wantOK: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := NormalizeNodeSubject(tc.in)
			if got != tc.want || ok != tc.wantOK {
				t.Fatalf("NormalizeNodeSubject(%q) = (%q, %v); want (%q, %v)", tc.in, got, ok, tc.want, tc.wantOK)
			}
		})
	}
}

func TestNodeAuthenticatorServiceSubjectBinding(t *testing.T) {
	const targetSys = "sys_01KE5Q8600V6EZPEFVZ0YEB8F0"
	const otherSys = "sys_01KE5Q8600V6EZPEFVZ0YEB8F1"

	jwks := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	v := newTestVerifier(t, newSource(t, jwks.URL))
	a, err := NewNodeAuthenticator(v, PathValueSubject("sysId"))
	if err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.Handle("GET /v1/node/{sysId}/heartbeat", RequireAuthentication(a, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p, ok := PrincipalFromContext(r.Context())
		if !ok || p.Subject != targetSys || p.Method != MethodNodeJWT {
			t.Errorf("principal = %+v, %v; want subject %q", p, ok, targetSys)
		}
		w.WriteHeader(http.StatusNoContent)
	})))

	cases := []struct {
		name       string
		sub        string
		pathSysID  string
		wantStatus int
	}{
		{name: "exact_sys", sub: targetSys, pathSysID: targetSys, wantStatus: http.StatusNoContent},
		{name: "service_sys", sub: "service:" + targetSys, pathSysID: targetSys, wantStatus: http.StatusNoContent},
		{name: "service_other_sys", sub: "service:" + otherSys, pathSysID: targetSys, wantStatus: http.StatusForbidden},
		{name: "service_non_ulid", sub: "service:sys_OTHER", pathSysID: "sys_OTHER", wantStatus: http.StatusForbidden},
		{name: "bare_service", sub: "service:", pathSysID: targetSys, wantStatus: http.StatusForbidden},
		{name: "double_service", sub: "service:service:" + targetSys, pathSysID: targetSys, wantStatus: http.StatusForbidden},
		{name: "unrelated_sub", sub: "usr_someone", pathSysID: targetSys, wantStatus: http.StatusForbidden},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			claims := validClaims()
			claims.sub = tc.sub
			tok := signToken(t, claims)
			req := httptest.NewRequest(http.MethodGet, "/v1/node/"+tc.pathSysID+"/heartbeat", nil)
			req.Header.Set("Authorization", "Bearer "+tok)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("sub=%q path=%q status=%d; want %d (body=%s)", tc.sub, tc.pathSysID, rec.Code, tc.wantStatus, rec.Body.String())
			}
		})
	}
}
