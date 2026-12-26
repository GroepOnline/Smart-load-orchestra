package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type staticSubscriptionSource struct {
	subs []domain.WebhookDestination
	err  error
}

func (s staticSubscriptionSource) ListWebhookDestinations(_ context.Context) ([]domain.WebhookDestination, error) {
	return s.subs, s.err
}

type fakeEntityStore struct {
	domain.EntityStore
	pages map[string][]json.RawMessage
	next  map[string]string
	err   error
}

func (f fakeEntityStore) Scan(_ context.Context, _ domain.EntityKind, cursor string, _ int) ([]json.RawMessage, string, error) {
	if f.err != nil {
		return nil, "", f.err
	}
	return f.pages[cursor], f.next[cursor], nil
}

func newSignedSpoorRequest(t *testing.T, url string, body []byte, secret, bearer, msgID string, ts time.Time) *http.Request {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(HeaderSpoorEventVersion, "1")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if secret != "" {
		signer, err := NewSigner([]string{secret})
		if err != nil {
			t.Fatalf("NewSigner: %v", err)
		}
		if err := signer.ApplyHeaders(req.Header, msgID, ts, body); err != nil {
			t.Fatalf("ApplyHeaders: %v", err)
		}
	}
	return req
}

func newIngestTestSlots() *fakeSlotProvider {
	return &fakeSlotProvider{hashes: make(map[string]map[string]string)}
}

func TestIngestConfigValidation(t *testing.T) {
	verifier, err := NewSigner([]string{testSecret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	slots := newIngestTestSlots()
	disp, err := NewSubscriptionDispatcherWithClient(http.DefaultClient, testSecrets, slots, testDLQWritePin, time.Now)
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}
	subs := staticSubscriptionSource{}

	cases := []struct {
		name string
		cfg  IngestConfig
	}{
		{"nil deliverer", IngestConfig{Subscriptions: subs, Verifier: verifier, MaxBodyBytes: 1024, MaxDeliveryAttempts: 1, MaxConcurrentDeliveries: 1}},
		{"nil subscriptions", IngestConfig{Deliverer: disp, Verifier: verifier, MaxBodyBytes: 1024, MaxDeliveryAttempts: 1, MaxConcurrentDeliveries: 1}},
		{"no auth", IngestConfig{Deliverer: disp, Subscriptions: subs, MaxBodyBytes: 1024, MaxDeliveryAttempts: 1, MaxConcurrentDeliveries: 1}},
		{"zero max body", IngestConfig{Deliverer: disp, Subscriptions: subs, Verifier: verifier, MaxBodyBytes: 0, MaxDeliveryAttempts: 1, MaxConcurrentDeliveries: 1}},
		{"zero attempts", IngestConfig{Deliverer: disp, Subscriptions: subs, Verifier: verifier, MaxBodyBytes: 1024, MaxDeliveryAttempts: 0, MaxConcurrentDeliveries: 1}},
		{"zero concurrency", IngestConfig{Deliverer: disp, Subscriptions: subs, Verifier: verifier, MaxBodyBytes: 1024, MaxDeliveryAttempts: 1, MaxConcurrentDeliveries: 0}},
		{"empty bearer token", IngestConfig{Deliverer: disp, Subscriptions: subs, BearerTokens: []string{"  "}, MaxBodyBytes: 1024, MaxDeliveryAttempts: 1, MaxConcurrentDeliveries: 1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewIngestHandler(tc.cfg); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestIngestHandlerEndToEndFanOutDualSignAndDLQ(t *testing.T) {
	fixedNow := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

	var (
		mu             sync.Mutex
		chefStatusBody []byte
		chefStatusHdrs http.Header
		composioHits   atomic.Int32
		ignoredHits    atomic.Int32
	)
	chefStatusSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		chefStatusBody = raw
		chefStatusHdrs = r.Header.Clone()
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer chefStatusSrv.Close()

	composioSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		composioHits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer composioSrv.Close()

	ignoredSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		ignoredHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer ignoredSrv.Close()

	// Route TLS test servers through a combined client trusting all test certs.
	routerClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			switch {
			case strings.HasPrefix(req.URL.String(), chefStatusSrv.URL):
				return chefStatusSrv.Client().Do(req)
			case strings.HasPrefix(req.URL.String(), composioSrv.URL):
				return composioSrv.Client().Do(req)
			default:
				return ignoredSrv.Client().Do(req)
			}
		}),
	}

	slots := newIngestTestSlots()
	disp, err := NewSubscriptionDispatcherWithClient(routerClient, testSecrets, slots, testDLQWritePin, func() time.Time { return fixedNow })
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}

	ingestVerifier, err := NewSigner([]string{testSecret})
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	subs := staticSubscriptionSource{
		subs: []domain.WebhookDestination{
			{
				Envelope:   domain.Envelope{ID: "sub_chefstatus"},
				Endpoint:   chefStatusSrv.URL + "/hooks/spoor",
				SecretRefs: []string{"sec_primary", "sec_next"},
				EventTypes: []string{"spoor.*"},
			},
			{
				Envelope:   domain.Envelope{ID: "sub_composio"},
				Endpoint:   composioSrv.URL + "/hooks/spoor",
				SecretRefs: []string{"sec_primary"},
				EventTypes: []string{"spoor.device.new"},
			},
			{
				Envelope:   domain.Envelope{ID: "sub_unrelated"},
				Endpoint:   ignoredSrv.URL + "/hooks/other",
				SecretRefs: []string{"sec_primary"},
				EventTypes: []string{"job.completed"},
			},
		},
	}

	h, err := NewIngestHandler(IngestConfig{
		Deliverer:               disp,
		Subscriptions:           subs,
		Verifier:                ingestVerifier,
		BearerTokens:            []string{"spoor-service-token"},
		MaxBodyBytes:            64 * 1024,
		MaxDeliveryAttempts:     2,
		MaxConcurrentDeliveries: 4,
		Now:                     func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewIngestHandler: %v", err)
	}

	spoorPayload := []byte(`{"schema_version":"1","source":"spoor","type":"device.new","subject":"aa:bb:cc:dd:ee:01","label":"Kitchen Plug","ts":"2026-12-22T10:00:00Z","detail":{"mac":"aa:bb:cc:dd:ee:01"}}`)
	req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", spoorPayload, testSecret, "spoor-service-token", "msg_spoor_001", fixedNow)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body=%s", rec.Code, rec.Body.String())
	}
	var got IngestResult
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if !got.Accepted || got.EventID != "msg_spoor_001" || got.EventType != "spoor.device.new" {
		t.Fatalf("unexpected result header fields: %+v", got)
	}
	if got.MatchedSubscriptions != 2 || got.Delivered != 1 || got.DeadLettered != 1 || got.Failed != 0 {
		t.Fatalf("unexpected fan-out counts: %+v", got)
	}
	if ignoredHits.Load() != 0 {
		t.Fatalf("unrelated subscription received %d hits, want 0", ignoredHits.Load())
	}
	if composioHits.Load() != 2 {
		t.Fatalf("composio retries = %d, want 2", composioHits.Load())
	}

	// Verify ChefStatus received dual-signed Standard Webhooks v1 headers.
	mu.Lock()
	gotBody := chefStatusBody
	gotHdrs := chefStatusHdrs
	mu.Unlock()
	if !bytes.Equal(gotBody, spoorPayload) {
		t.Fatalf("receiver body mismatch: %s", string(gotBody))
	}
	dualVerifier, err := NewSigner([]string{testSecret, testSecret2})
	if err != nil {
		t.Fatalf("dual NewSigner: %v", err)
	}
	if err := dualVerifier.Verify(gotBody, gotHdrs, fixedNow); err != nil {
		t.Fatalf("receiver dual signature verification failed: %v", err)
	}
	if sigs := strings.Fields(gotHdrs.Get(standardwebhooks.HeaderWebhookSignature)); len(sigs) != 2 {
		t.Fatalf("expected 2 dual-signatures, got %d (%q)", len(sigs), gotHdrs.Get(standardwebhooks.HeaderWebhookSignature))
	}

	// Verify Composio failure was persisted in its isolated per-subscription DLQ.
	dlqItems, err := disp.ListSubscription(context.Background(), "sub_composio")
	if err != nil {
		t.Fatalf("ListSubscription: %v", err)
	}
	if len(dlqItems) != 1 || dlqItems[0].ID != "msg_spoor_001" || dlqItems[0].Attempts != 2 {
		t.Fatalf("unexpected DLQ entries: %+v", dlqItems)
	}
}

func TestIngestHandlerAuthAndValidationFailures(t *testing.T) {
	fixedNow := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	slots := newIngestTestSlots()
	disp, err := NewSubscriptionDispatcherWithClient(http.DefaultClient, testSecrets, slots, testDLQWritePin, func() time.Time { return fixedNow })
	if err != nil {
		t.Fatalf("NewSubscriptionDispatcherWithClient: %v", err)
	}
	verifier, _ := NewSigner([]string{testSecret})
	h, err := NewIngestHandler(IngestConfig{
		Deliverer:               disp,
		Subscriptions:           staticSubscriptionSource{},
		Verifier:                verifier,
		BearerTokens:            []string{"valid-token"},
		MaxBodyBytes:            256,
		MaxDeliveryAttempts:     1,
		MaxConcurrentDeliveries: 1,
		Now:                     func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("NewIngestHandler: %v", err)
	}

	validBody := []byte(`{"source":"spoor","type":"device.new"}`)

	t.Run("method not allowed", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/telemetry/events/ingest", nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405", rec.Code)
		}
	})

	t.Run("missing bearer", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", validBody, testSecret, "", "msg_1", fixedNow)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})

	t.Run("bad signature", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", validBody, testSecret2, "valid-token", "msg_1", fixedNow)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})

	t.Run("unsupported schema version", func(t *testing.T) {
		rec := httptest.NewRecorder()
		body := []byte(`{"schema_version":"2","source":"spoor","type":"device.new"}`)
		req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", body, testSecret, "valid-token", "msg_2", fixedNow)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("missing event type", func(t *testing.T) {
		rec := httptest.NewRecorder()
		body := []byte(`{"source":"spoor"}`)
		req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", body, testSecret, "valid-token", "msg_3", fixedNow)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("body too large", func(t *testing.T) {
		rec := httptest.NewRecorder()
		big := []byte(`{"source":"spoor","type":"device.new","message":"` + strings.Repeat("a", 300) + `"}`)
		req := newSignedSpoorRequest(t, "/v1/telemetry/events/ingest", big, testSecret, "valid-token", "msg_4", fixedNow)
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want 413", rec.Code)
		}
	})
}

func TestEntitySubscriptionSourcePagination(t *testing.T) {
	if _, err := NewEntitySubscriptionSource(nil, 10); err == nil {
		t.Fatal("expected error for nil entity store")
	}
	if _, err := NewEntitySubscriptionSource(fakeEntityStore{}, 0); err == nil {
		t.Fatal("expected error for zero page limit")
	}
	d1, _ := json.Marshal(domain.WebhookDestination{Envelope: domain.Envelope{ID: "sub_1"}, Endpoint: "https://a.example/h", EventTypes: []string{"spoor.*"}})
	d2, _ := json.Marshal(domain.WebhookDestination{Envelope: domain.Envelope{ID: "sub_2"}, Endpoint: "https://b.example/h", EventTypes: []string{"*"}})
	src, err := NewEntitySubscriptionSource(fakeEntityStore{
		pages: map[string][]json.RawMessage{"": {d1}, "c1": {d2}},
		next:  map[string]string{"": "c1", "c1": ""},
	}, 1)
	if err != nil {
		t.Fatalf("NewEntitySubscriptionSource: %v", err)
	}
	subs, err := src.ListWebhookDestinations(context.Background())
	if err != nil {
		t.Fatalf("ListWebhookDestinations: %v", err)
	}
	if len(subs) != 2 || subs[0].ID != "sub_1" || subs[1].ID != "sub_2" {
		t.Fatalf("unexpected subs: %+v", subs)
	}

	errSrc, _ := NewEntitySubscriptionSource(fakeEntityStore{err: errors.New("boom")}, 10)
	if _, err := errSrc.ListWebhookDestinations(context.Background()); err == nil {
		t.Fatal("expected error on scan failure")
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
