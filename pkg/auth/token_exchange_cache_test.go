package auth

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestSubjectTokenContextRedactsFormatting(t *testing.T) {
	secret := "eyJhbGciOiJFUzI1NiJ9.orchestra-secret-subject.sig"
	ctx := WithSubjectToken(context.Background(), secret, time.Now().Add(time.Minute))
	got, ok := SubjectTokenFromContext(ctx)
	if !ok {
		t.Fatal("expected subject token in context")
	}
	if got.Token != secret {
		t.Fatal("unexpected subject token value")
	}
	if strings.Contains(fmt.Sprintf("%v", got), secret) || strings.Contains(fmt.Sprintf("%#v", got), secret) {
		t.Fatal("SubjectTokenContext leaked raw token in formatted output")
	}
	if _, ok := SubjectTokenFromContext(WithSubjectToken(context.Background(), "  ", time.Now().Add(time.Minute))); ok {
		t.Fatal("blank token should not attach to context")
	}
}

func TestExchangeTokenCachedTTLAndFailClosed(t *testing.T) {
	var (
		mu           sync.Mutex
		grants       []string
		failExchange bool
		issuedCount  int
	)
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		grant := r.FormValue("grant_type")
		mu.Lock()
		grants = append(grants, grant)
		shouldFail := failExchange
		if grant == TokenExchangeGrantType {
			issuedCount++
		}
		n := issuedCount
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if shouldFail {
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"error":             "invalid_target",
				"error_description": "rejected " + r.FormValue("subject_token"),
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": fmt.Sprintf("exchanged-orch-%d", n),
			"token_type":   "Bearer",
			"expires_in":   300,
		})
	}))
	defer srv.Close()

	ts, err := NewOAuthTokenSource(OAuthTokenSourceConfig{
		TokenURL:     srv.URL + "/oauth/token",
		ClientID:     "svc-orchestra-sdk",
		ClientSecret: "secret-orch-client-123",
		Resource:     "https://orchestra.chefgroep.online",
		Scope:        "control:write",
		Client:       srv.Client(),
		Clock:        func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewOAuthTokenSource: %v", err)
	}

	subjectToken := "user-subject-jwt-abc"
	subjectExp := now.Add(60 * time.Second)
	req := TokenExchangeRequest{SubjectToken: subjectToken}

	res1, err := ts.ExchangeTokenCached(context.Background(), req, subjectExp)
	if err != nil {
		t.Fatalf("first ExchangeTokenCached: %v", err)
	}
	res2, err := ts.ExchangeTokenCached(context.Background(), req, subjectExp)
	if err != nil {
		t.Fatalf("second ExchangeTokenCached: %v", err)
	}
	if res1.AccessToken != "exchanged-orch-1" || res2.AccessToken != res1.AccessToken {
		t.Fatalf("expected cached token reuse, got %q and %q", res1.AccessToken, res2.AccessToken)
	}

	mu.Lock()
	if len(grants) != 1 || grants[0] != TokenExchangeGrantType {
		t.Fatalf("expected 1 token-exchange call, got %v", grants)
	}
	mu.Unlock()

	// Advance past subject token TTL (60s < 300s issued TTL): fails closed.
	now = now.Add(61 * time.Second)
	if _, err := ts.ExchangeTokenCached(context.Background(), req, subjectExp); err == nil {
		t.Fatal("expected expired subject token to fail closed")
	}

	// Exchange error fails closed and redacts raw subject_token.
	mu.Lock()
	failExchange = true
	mu.Unlock()
	failSubj := "user-subject-jwt-fail-secret"
	_, err = ts.ExchangeTokenCached(context.Background(), TokenExchangeRequest{SubjectToken: failSubj}, now.Add(2*time.Minute))
	if err == nil {
		t.Fatal("expected exchange error")
	}
	if strings.Contains(err.Error(), failSubj) {
		t.Fatalf("error leaked raw subject_token: %v", err)
	}
}
