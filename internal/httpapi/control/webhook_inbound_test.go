package control

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
)

func TestInboundWebhookRouteBypassesOAuthAndEnforcesWAF(t *testing.T) {
	t.Parallel()
	wafCfg := WAFConfig{
		MaxBodyBytes:      256,
		RateLimitRequests: 10,
		RateLimitWindow:   time.Minute,
		MaxEntries:        64,
		Now:               func() time.Time { return time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC) },
	}
	rejectAllAuth := auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) {
		return nil, errors.New("unauthorized")
	})
	svc := &controlsvc.Service{}
	strictTransport := &Transport{CustomTransport: NewCustomTransport(&customStubService{}, 20)}
	authedCore := auth.RequireAuthentication(rejectAllAuth,
		authz.RequireScopeAuthorization(authz.ScopePolicy{
			Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"},
		}, NewStrictHTTPHandler(strictTransport)),
	)
	mux := http.NewServeMux()
	mux.Handle("POST /v1/control/webhooks/in/{sourceId}", newInboundWebhookHandler(svc))
	mux.Handle("/", authedCore)
	handler, err := NewWAFMiddleware(wafCfg, mux)
	if err != nil {
		t.Fatalf("NewWAFMiddleware: %v", err)
	}

	t.Run("protected endpoint without OAuth returns 401", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/control/meta/capabilities", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status=%d, want 401", rec.Code)
		}
	})

	t.Run("inbound webhook without OAuth reaches inbound handler and validates sourceId", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/in/bad-id", strings.NewReader(`{"action":"create"}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status=%d body=%s, want 400", rec.Code, rec.Body.String())
		}
	})

	t.Run("inbound webhook enforces WAF MaxBodyBytes", func(t *testing.T) {
		bigBody := `{"pad":"` + strings.Repeat("a", 512) + `"}`
		req := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/in/src_01h2xcejqtf2nbrexx3vqjhp41", strings.NewReader(bigBody))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status=%d body=%s, want 413", rec.Code, rec.Body.String())
		}
	})

	t.Run("invalid dry_run query returns 400", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/in/src_01h2xcejqtf2nbrexx3vqjhp41?dry_run=maybe", strings.NewReader(`{}`))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status=%d body=%s, want 400", rec.Code, rec.Body.String())
		}
	})
}

func TestIsWebhookPreviewPathMatchesSourcePreview(t *testing.T) {
	t.Parallel()
	if !isWebhookPreviewPath("/v1/control/sources/src_01h2xcejqtf2nbrexx3vqjhp41/preview") {
		t.Fatal("expected source preview path to be recognized as preview path")
	}
	if !isWebhookPreviewPath("/v1/control/webhooks/out/sub_01h2xcejqtf2nbrexx3vqjhp41/preview") {
		t.Fatal("expected outbound webhook preview path to remain recognized")
	}
	if isWebhookPreviewPath("/v1/control/sources/src_01h2xcejqtf2nbrexx3vqjhp41") {
		t.Fatal("non-preview source path must not match")
	}
}

func TestPreviewSourceIngestScopeRequiresControlRead(t *testing.T) {
	t.Parallel()
	stub := &stubWebhookTestService{}
	transport := &Transport{
		CustomTransport:      NewCustomTransport(&customStubService{}, 20),
		WebhookTestTransport: NewWebhookTestTransport(stub),
	}
	scoped := authz.RequireScopeAuthorization(authz.ScopePolicy{
		Read: []string{"control:read"}, Write: []string{"control:write"}, Approve: []string{"control:approve"},
	}, NewStrictHTTPHandler(transport))
	authed := auth.RequireAuthentication(auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) {
		return &auth.Principal{Subject: "reader", Scopes: []string{"control:read"}}, nil
	}), scoped)

	req := httptest.NewRequest(http.MethodPost, "/v1/control/sources/src_01h2xcejqtf2nbrexx3vqjhp41/preview", strings.NewReader(`{"headers":{"X-GitHub-Event":"push"},"payload":{}}`))
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	authed.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || stub.lastID != "src_01h2xcejqtf2nbrexx3vqjhp41" {
		t.Fatalf("status=%d lastID=%q body=%s", rec.Code, stub.lastID, rec.Body.String())
	}
}
