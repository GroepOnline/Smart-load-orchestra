package control

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/authz"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest"
	"github.com/GroepOnline/Smart-load-orchestra/internal/webhook/inbound"
)

type fixedClock struct{ now time.Time }

func (c fixedClock) Now() time.Time { return c.now }

type noopSchemaValidator struct{}

func (noopSchemaValidator) Validate(context.Context, domain.EntityKind, json.RawMessage) error {
	return nil
}

func newHTTPInboundTestService(t *testing.T, secret string) *controlsvc.Service {
	t.Helper()
	specs := make([]redistest.ScriptSpec, 0, len(redisstore.Scripts)+len(redisstore.ControlScripts))
	for _, s := range redisstore.Scripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	for _, s := range redisstore.ControlScripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	srv := redistest.NewServer(t, specs...)
	client := redis.NewClient(&redis.Options{Addr: srv.Addr, Protocol: 2})
	t.Cleanup(func() { _ = client.Close() })
	pin := redisstore.NewStandalonePin(client)
	clock := fixedClock{now: time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)}
	writePin := redisstore.Pin{Local: 0, Replicas: 0, Timeout: time.Second}
	entities, err := redisstore.NewEntityStore(pin, clock, writePin)
	if err != nil {
		t.Fatalf("NewEntityStore: %v", err)
	}
	leases, err := redisstore.NewExclusiveLeaseStore(pin, clock, writePin)
	if err != nil {
		t.Fatalf("NewExclusiveLeaseStore: %v", err)
	}
	outbox, err := redisstore.NewOutboxStore(pin, clock, 4, writePin)
	if err != nil {
		t.Fatalf("NewOutboxStore: %v", err)
	}
	idem, err := redisstore.NewIdempotencyStore(pin, clock, writePin)
	if err != nil {
		t.Fatalf("NewIdempotencyStore: %v", err)
	}
	ids, err := domain.NewULIDGenerator(clock, rand.Reader)
	if err != nil {
		t.Fatalf("NewULIDGenerator: %v", err)
	}
	svc, err := controlsvc.NewService(controlsvc.Config{
		Planes:              []string{"control"},
		SchemaCount:         20,
		IdemInflightTTL:     time.Minute,
		IdemDoneTTL:         time.Hour,
		MutationJournalTTL:  time.Hour,
		DefaultPageLimit:    25,
		MaxPageLimit:        100,
		EventShardCount:     4,
		DefaultDispatchMode:        domain.DispatchLive,
		DefaultDedupePolicy:        domain.DedupeNone,
		JobCancellationMaxAttempts: 3,
		ApprovalPolicy:             controlsvc.ApprovalPolicy{ReviewerScopes: []string{"control:approve"}},
		ILBPolicy: ilb.PolicyConfig{
			EWMADecay:         0.85,
			PeakDecay:         0.95,
			UCB1Mu:            0.5,
			DiscountGamma:     0.95,
			Weights:           ilb.Weights{Fit: 1, Load: 1, Pressure: 1, Latency: 1, Health: 1, Cost: 1},
			MaxErrorStreak:    3,
			FitSaturation:     2,
			MinEstimatedUnits: 1,
		},
	}, controlsvc.Dependencies{
		Entities:    entities,
		Aux:         entities,
		Leases:      leases,
		Outbox:      outbox,
		Idempotency: idem,
		Validator:   noopSchemaValidator{},
		Clock:       clock,
		IDs:         ids,
		WebhookSecretResolver: func(_ context.Context, _ []string) ([]string, error) {
			return []string{secret}, nil
		},
	})
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	return svc
}

func TestInboundWebhookHTTP_BypassesOAuthEnforcesWAFAndSignature(t *testing.T) {
	t.Parallel()
	const secret = "gh-http-test-secret"
	svc := newHTTPInboundTestService(t, secret)
	src, _, err := svc.CreateSource(context.Background(), controlsvc.MutateOptions{IdempotencyKey: "http-src-1"}, domain.Source{
		TrustTier:       "trusted",
		SecretRef:       "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SecretRefs:      []string{"sec_01ARZ3NDEKTSV4RRFFQ69G5FAV"},
		TenantID:        "tenant-http",
		SignatureScheme: domain.WebhookSignatureGitHub,
		CronPriorityCap: 10,
		LabelMapping:    map[string]string{},
	})
	if err != nil {
		t.Fatalf("CreateSource: %v", err)
	}

	rejectAuth := auth.AuthenticatorFunc(func(context.Context, *http.Request, string) (*auth.Principal, error) {
		return nil, auth.ErrMissingToken
	})
	wafCfg := testWAFConfig(func() time.Time { return time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC) })
	wafCfg.MaxBodyBytes = 256
	scopes := authz.ScopePolicy{
		Read:        []string{"control:read"},
		Write:       []string{"control:write"},
		Approve:     []string{"control:approve"},
		LeaseWrite:  []string{"lease:write"},
		WorkerLease: []string{"worker:lease"},
	}
	handler, err := NewHandler(HandlerConfig{
		Service:          svc,
		Authenticator:    rejectAuth,
		DefaultPageLimit: 25,
		Scopes:           scopes,
		WAF:              wafCfg,
	})
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}

	body := []byte(`{"action":"opened","repository":{"full_name":"GroepOnline/spoor"}}`)
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))

	// 1. Valid signed delivery without Authorization header and without Idempotency-Key -> 202 Accepted.
	req := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/in/"+src.ID, bytes.NewReader(body))
	req.Header.Set(inbound.HeaderGitHubSignature256, sig)
	req.Header.Set(inbound.HeaderGitHubEvent, "pull_request")
	req.Header.Set(inbound.HeaderGitHubDelivery, "gh-http-1")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("signed inbound status = %d; want 202 (body=%s)", rec.Code, rec.Body.String())
	}
	var accepted map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &accepted); err != nil || accepted["state"] != "accepted" {
		t.Fatalf("unexpected accepted body: %s", rec.Body.String())
	}

	// 2. Unsigned delivery fails closed with 401.
	unsignedReq := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/in/"+src.ID, bytes.NewReader(body))
	unsignedRec := httptest.NewRecorder()
	handler.ServeHTTP(unsignedRec, unsignedReq)
	if unsignedRec.Code != http.StatusUnauthorized {
		t.Fatalf("unsigned inbound status = %d; want 401", unsignedRec.Code)
	}

	// 3. Oversized body is rejected by WAF with 413.
	bigBody := []byte(`{"pad":"` + strings.Repeat("a", 400) + `"}`)
	bigReq := httptest.NewRequest(http.MethodPost, "/v1/control/webhooks/in/"+src.ID, bytes.NewReader(bigBody))
	bigRec := httptest.NewRecorder()
	handler.ServeHTTP(bigRec, bigReq)
	if bigRec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized inbound status = %d; want 413", bigRec.Code)
	}

	// 4. Preview endpoint remains OAuth-protected (401 without bearer) and allows control:read scope.
	prevUnauth := httptest.NewRequest(http.MethodPost, "/v1/control/sources/"+src.ID+"/preview", bytes.NewReader([]byte(`{}`)))
	prevUnauthRec := httptest.NewRecorder()
	handler.ServeHTTP(prevUnauthRec, prevUnauth)
	if prevUnauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated preview status = %d; want 401", prevUnauthRec.Code)
	}

	scoped, err := NewScopedHandler(HandlerConfig{
		Service:          svc,
		DefaultPageLimit: 25,
		Scopes:           scopes,
	})
	if err != nil {
		t.Fatalf("NewScopedHandler: %v", err)
	}
	prevReq := httptest.NewRequest(http.MethodPost, "/v1/control/sources/"+src.ID+"/preview", bytes.NewReader([]byte(`{"headers":{"X-GitHub-Event":"push"},"payload":{"repository":{"full_name":"GroepOnline/spoor"}}}`)))
	prevReq = prevReq.WithContext(auth.WithPrincipal(prevReq.Context(), &auth.Principal{Subject: "reader", Scopes: []string{"control:read"}}))
	prevRec := httptest.NewRecorder()
	scoped.ServeHTTP(prevRec, prevReq)
	if prevRec.Code != http.StatusOK {
		t.Fatalf("preview with control:read status = %d; want 200 (body=%s)", prevRec.Code, prevRec.Body.String())
	}
}
