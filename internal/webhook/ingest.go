package webhook

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// HeaderSpoorEventVersion carries the optional wire schema version header sent
// by Spoor alert webhook producers.
//
// Class A protocol constant.
// source: https://www.rfc-editor.org/rfc/rfc9110
// checked: 2026-12-22
const HeaderSpoorEventVersion = "X-Spoor-Event-Version"

// EventDeliverer routes one outbound delivery through SubscriptionDispatcher
// with bounded retries and per-subscription Valkey DLQ persistence.
type EventDeliverer interface {
	DeliverWithRetries(ctx context.Context, subID string, del Delivery, maxAttempts int) (Result, error)
}

// SubscriptionSource lists configured outbound WebhookDestination subscriptions.
type SubscriptionSource interface {
	ListWebhookDestinations(ctx context.Context) ([]domain.WebhookDestination, error)
}

// EntitySubscriptionSource scans WebhookDestination entities from EntityStore.
type EntitySubscriptionSource struct {
	entities  domain.EntityStore
	pageLimit int
}

// NewEntitySubscriptionSource builds a SubscriptionSource backed by EntityStore.
func NewEntitySubscriptionSource(entities domain.EntityStore, pageLimit int) (*EntitySubscriptionSource, error) {
	if entities == nil {
		return nil, fmt.Errorf("webhook: entity store is required")
	}
	if pageLimit < 1 {
		return nil, fmt.Errorf("webhook: page limit must be positive")
	}
	return &EntitySubscriptionSource{entities: entities, pageLimit: pageLimit}, nil
}

// ListWebhookDestinations pages through all persisted WebhookDestination records.
func (s *EntitySubscriptionSource) ListWebhookDestinations(ctx context.Context) ([]domain.WebhookDestination, error) {
	var out []domain.WebhookDestination
	cursor := ""
	for {
		raws, next, err := s.entities.Scan(ctx, domain.KindWebhookDestination, cursor, s.pageLimit)
		if err != nil {
			return nil, fmt.Errorf("webhook: scan webhook destinations: %w", err)
		}
		for _, raw := range raws {
			var dest domain.WebhookDestination
			if err := json.Unmarshal(raw, &dest); err != nil {
				return nil, fmt.Errorf("webhook: decode webhook destination: %w", err)
			}
			out = append(out, dest)
		}
		if next == "" {
			return out, nil
		}
		cursor = next
	}
}

// EventTriggerEvaluator evaluates matching EventTrigger rules for a verified
// inbound webhook event and returns the number of jobs admitted.
type EventTriggerEvaluator interface {
	EvaluateWebhookEvent(ctx context.Context, eventID, canonicalType string, ev IngestEvent, tenantID string) (int, error)
}

// IngestEvent is the versioned external alert event payload accepted by
// IngestHandler (compatible with Spoor alert webhook payloads).
type IngestEvent struct {
	SchemaVersion string         `json:"schema_version,omitempty"`
	TenantID      string         `json:"tenant_id,omitempty"`
	Source        string         `json:"source"`
	Type          string         `json:"type"`
	Subject       string         `json:"subject,omitempty"`
	Label         string         `json:"label,omitempty"`
	TS            string         `json:"ts,omitempty"`
	Message       string         `json:"message,omitempty"`
	Detail        map[string]any `json:"detail,omitempty"`
}

// IngestResult summarizes the fan-out outcome for an ingested event.
type IngestResult struct {
	Accepted             bool   `json:"accepted"`
	EventID              string `json:"event_id"`
	EventType            string `json:"event_type"`
	MatchedSubscriptions int    `json:"matched_subscriptions"`
	Delivered            int    `json:"delivered"`
	DeadLettered         int    `json:"dead_lettered"`
	Failed               int    `json:"failed"`
	TriggeredJobs        int    `json:"triggered_jobs,omitempty"`
}

// IngestConfig configures an authenticated IngestHandler. At least one
// authentication mechanism (Verifier, SecretResolver+SecretRefs, or
// BearerTokens) must be configured so ingress fails closed.
type IngestConfig struct {
	Deliverer               EventDeliverer
	Subscriptions           SubscriptionSource
	TriggerEvaluator        EventTriggerEvaluator
	DefaultTenantID         string
	Verifier                *Signer
	SecretResolver          SecretResolver
	SecretRefs              []string
	BearerTokens            []string
	BearerTokenTenants      map[string]string
	MaxBodyBytes            int64
	MaxDeliveryAttempts     int
	MaxConcurrentDeliveries int
	Now                     func() time.Time
}

func (c IngestConfig) validate() error {
	if c.Deliverer == nil {
		return fmt.Errorf("webhook: ingest deliverer is required")
	}
	if c.Subscriptions == nil {
		return fmt.Errorf("webhook: ingest subscription source is required")
	}
	if c.MaxBodyBytes < 1 {
		return fmt.Errorf("webhook: ingest max body bytes must be positive")
	}
	if c.MaxDeliveryAttempts < 1 {
		return fmt.Errorf("webhook: ingest max delivery attempts must be positive")
	}
	if c.MaxConcurrentDeliveries < 1 {
		return fmt.Errorf("webhook: ingest max concurrent deliveries must be positive")
	}
	return c.validateAuth()
}

func (c IngestConfig) validateAuth() error {
	hasDynamicVerifier := c.SecretResolver != nil && len(c.SecretRefs) > 0
	if c.Verifier == nil && !hasDynamicVerifier && len(c.BearerTokens) == 0 && len(c.BearerTokenTenants) == 0 {
		return fmt.Errorf("webhook: ingest requires signature verification or bearer token authentication")
	}
	if err := validateIngestBearerTokens(c.BearerTokens, c.BearerTokenTenants); err != nil {
		return err
	}
	if c.TriggerEvaluator != nil && strings.TrimSpace(c.DefaultTenantID) == "" && (len(c.BearerTokenTenants) == 0 || len(c.BearerTokens) > 0) {
		return fmt.Errorf("webhook: ingest trigger evaluator requires DefaultTenantID when plain bearer tokens or signature-only auth are configured")
	}
	return nil
}

func validateIngestBearerTokens(tokens []string, tokenTenants map[string]string) error {
	for _, tok := range tokens {
		if strings.TrimSpace(tok) == "" {
			return fmt.Errorf("webhook: ingest bearer token must not be empty")
		}
	}
	for tok, tenantID := range tokenTenants {
		if strings.TrimSpace(tok) == "" || strings.TrimSpace(tenantID) == "" {
			return fmt.Errorf("webhook: ingest bearer token tenant binding must be non-empty")
		}
	}
	return nil
}

// IngestHandler accepts authenticated, signed Spoor alert events over HTTP and
// fans them out to matching WebhookDestination subscriptions through
// SubscriptionDispatcher with Standard Webhooks v1 dual-signing and Valkey DLQs.
type IngestHandler struct {
	cfg IngestConfig
	now func() time.Time
}

// NewIngestHandler validates cfg and returns an HTTP handler for event ingress.
func NewIngestHandler(cfg IngestConfig) (*IngestHandler, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	cfg.BearerTokens = slices.Clone(cfg.BearerTokens)
	cfg.BearerTokenTenants = maps.Clone(cfg.BearerTokenTenants)
	cfg.SecretRefs = slices.Clone(cfg.SecretRefs)
	return &IngestHandler{cfg: cfg, now: nowFn}, nil
}

// ServeHTTP handles POST event ingestion requests.
func (h *IngestHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeIngestError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	bearerOK, bearerTenant := h.checkBearerAuth(r)
	if !bearerOK {
		writeIngestError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	rawBody, status, errMsg := h.readBody(w, r)
	if errMsg != "" {
		writeIngestError(w, status, errMsg)
		return
	}
	if err := h.verifySignature(r.Context(), rawBody, r.Header); err != nil {
		writeIngestError(w, http.StatusUnauthorized, "invalid webhook signature")
		return
	}
	ev, errMsg := parseIngestEvent(rawBody, r.Header)
	if errMsg != "" {
		writeIngestError(w, http.StatusBadRequest, errMsg)
		return
	}
	subs, err := h.cfg.Subscriptions.ListWebhookDestinations(r.Context())
	if err != nil {
		writeIngestError(w, http.StatusServiceUnavailable, "subscription lookup unavailable")
		return
	}
	eventID := resolveIngestEventID(r.Header)
	canonicalType := canonicalEventType(ev.Source, ev.Type)
	triggeredJobs := 0
	if h.cfg.TriggerEvaluator != nil {
		tenantID, errStatus, errMsg := h.resolveAuthorizedTriggerTenant(ev, bearerTenant)
		if errMsg != "" {
			writeIngestError(w, errStatus, errMsg)
			return
		}
		triggered, evalErr := h.cfg.TriggerEvaluator.EvaluateWebhookEvent(r.Context(), eventID, canonicalType, ev, tenantID)
		if evalErr != nil {
			writeIngestError(w, http.StatusServiceUnavailable, "event trigger evaluation failed")
			return
		}
		triggeredJobs = triggered
	}
	matched := matchIngestDestinations(subs, ev.Source, ev.Type, canonicalType)
	res, dlqErr := h.fanOut(r.Context(), eventID, canonicalType, rawBody, matched)
	if dlqErr != nil {
		writeIngestError(w, http.StatusServiceUnavailable, "dead-letter persistence failed")
		return
	}
	res.TriggeredJobs = triggeredJobs
	writeIngestJSON(w, http.StatusAccepted, res)
}

func (h *IngestHandler) resolveAuthorizedTriggerTenant(ev IngestEvent, bearerTenant string) (string, int, string) {
	boundTenant := strings.TrimSpace(bearerTenant)
	if boundTenant == "" {
		boundTenant = strings.TrimSpace(h.cfg.DefaultTenantID)
	}
	if boundTenant == "" {
		return "", http.StatusForbidden, "event trigger tenant binding unavailable"
	}
	if tid := strings.TrimSpace(ev.TenantID); tid != "" && tid != boundTenant {
		return "", http.StatusForbidden, "event tenant does not match authenticated tenant"
	}
	if ev.Detail != nil {
		if raw, ok := ev.Detail["tenant_id"].(string); ok {
			if tid := strings.TrimSpace(raw); tid != "" && tid != boundTenant {
				return "", http.StatusForbidden, "event detail tenant does not match authenticated tenant"
			}
		}
	}
	return boundTenant, 0, ""
}

func (h *IngestHandler) readBody(w http.ResponseWriter, r *http.Request) ([]byte, int, string) {
	if r.Body == nil {
		return nil, http.StatusBadRequest, "request body is required"
	}
	defer func() { _ = r.Body.Close() }()
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.cfg.MaxBodyBytes))
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return nil, http.StatusRequestEntityTooLarge, "request body too large"
		}
		return nil, http.StatusBadRequest, "failed to read request body"
	}
	return raw, 0, ""
}

func (h *IngestHandler) checkBearerAuth(r *http.Request) (bool, string) {
	if len(h.cfg.BearerTokens) == 0 && len(h.cfg.BearerTokenTenants) == 0 {
		return true, ""
	}
	authz := strings.TrimSpace(r.Header.Get("Authorization"))
	prefix, token, ok := strings.Cut(authz, " ")
	if !ok || !strings.EqualFold(prefix, "Bearer") {
		return false, ""
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return false, ""
	}
	for want, tenantID := range h.cfg.BearerTokenTenants {
		if subtle.ConstantTimeCompare([]byte(token), []byte(want)) == 1 {
			return true, strings.TrimSpace(tenantID)
		}
	}
	for _, want := range h.cfg.BearerTokens {
		if subtle.ConstantTimeCompare([]byte(token), []byte(want)) == 1 {
			return true, ""
		}
	}
	return false, ""
}

func (h *IngestHandler) verifySignature(ctx context.Context, rawBody []byte, header http.Header) error {
	if h.cfg.Verifier != nil {
		return h.cfg.Verifier.Verify(rawBody, header, h.now())
	}
	if h.cfg.SecretResolver == nil || len(h.cfg.SecretRefs) == 0 {
		return nil
	}
	secrets, err := h.cfg.SecretResolver(ctx, h.cfg.SecretRefs)
	if err != nil {
		return err
	}
	signer, err := NewSigner(secrets)
	if err != nil {
		return err
	}
	return signer.Verify(rawBody, header, h.now())
}

func parseIngestEvent(rawBody []byte, header http.Header) (IngestEvent, string) {
	if !json.Valid(rawBody) {
		return IngestEvent{}, "invalid json payload"
	}
	var ev IngestEvent
	if err := json.Unmarshal(rawBody, &ev); err != nil {
		return IngestEvent{}, "invalid event payload"
	}
	ev.Source = strings.TrimSpace(ev.Source)
	ev.Type = strings.TrimSpace(ev.Type)
	if ev.Source == "" {
		return IngestEvent{}, "event source is required"
	}
	if ev.Type == "" {
		return IngestEvent{}, "event type is required"
	}
	version := strings.TrimSpace(ev.SchemaVersion)
	if version == "" {
		version = strings.TrimSpace(header.Get(HeaderSpoorEventVersion))
	}
	if version != "" && version != "1" && version != "1.0" {
		return IngestEvent{}, "unsupported event schema_version"
	}
	return ev, ""
}

func canonicalEventType(source, eventType string) string {
	prefix := source + "."
	if strings.HasPrefix(eventType, prefix) {
		return eventType
	}
	return prefix + eventType
}

func matchIngestDestinations(subs []domain.WebhookDestination, source, rawType, canonicalType string) []domain.WebhookDestination {
	wildcardSource := source + ".*"
	var matched []domain.WebhookDestination
	for _, sub := range subs {
		if subscriptionMatchesEvent(sub.EventTypes, rawType, canonicalType, wildcardSource) {
			matched = append(matched, sub)
		}
	}
	return matched
}

func subscriptionMatchesEvent(patterns []string, rawType, canonicalType, wildcardSource string) bool {
	for _, pattern := range patterns {
		switch pattern {
		case rawType, canonicalType, wildcardSource, "*":
			return true
		}
	}
	return false
}

func resolveIngestEventID(header http.Header) string {
	if id := strings.TrimSpace(header.Get(standardwebhooks.HeaderWebhookID)); id != "" {
		return id
	}
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return fmt.Sprintf("msg_%d", time.Now().UnixNano())
	}
	return "msg_" + hex.EncodeToString(buf[:])
}

func (h *IngestHandler) fanOut(ctx context.Context, eventID, canonicalType string, rawBody []byte, subs []domain.WebhookDestination) (IngestResult, error) {
	out := IngestResult{
		Accepted:             true,
		EventID:              eventID,
		EventType:            canonicalType,
		MatchedSubscriptions: len(subs),
	}
	if len(subs) == 0 {
		return out, nil
	}
	sem := make(chan struct{}, h.cfg.MaxConcurrentDeliveries)
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		firstErr error
	)
	for _, sub := range subs {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			mu.Lock()
			if firstErr == nil {
				firstErr = ctx.Err()
			}
			mu.Unlock()
			wg.Wait()
			return out, firstErr
		}
		wg.Add(1)
		go func(dest domain.WebhookDestination) {
			defer wg.Done()
			defer func() { <-sem }()
			del := Delivery{
				ID:            eventID,
				Revision:      dest.Revision,
				Endpoint:      dest.Endpoint,
				EventType:     canonicalType,
				Payload:       rawBody,
				SecretRefs:    dest.SecretRefs,
				Auth:          dest.Auth,
				Headers:       dest.Headers,
				SecretHeaders: dest.SecretHeaders,
			}
			res, dlqErr := h.cfg.Deliverer.DeliverWithRetries(ctx, dest.ID, del, h.cfg.MaxDeliveryAttempts)
			mu.Lock()
			defer mu.Unlock()
			if dlqErr != nil && firstErr == nil {
				firstErr = dlqErr
			}
			switch {
			case res.OK:
				out.Delivered++
			case res.DeadLettered:
				out.DeadLettered++
			default:
				out.Failed++
			}
		}(sub)
	}
	wg.Wait()
	return out, firstErr
}

func writeIngestJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", eventJSONContentType)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeIngestError(w http.ResponseWriter, status int, msg string) {
	writeIngestJSON(w, status, map[string]any{
		"accepted": false,
		"error":    msg,
	})
}
