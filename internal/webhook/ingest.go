package webhook

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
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

// IngestResult summarizes the accepted event enqueued into the Valkey outbox.
type IngestResult struct {
	Accepted      bool   `json:"accepted"`
	EventID       string `json:"event_id"`
	EventType     string `json:"event_type"`
	Shard         int64  `json:"shard"`
	TriggeredJobs int    `json:"triggered_jobs,omitempty"`
}

// IngestConfig configures an authenticated IngestHandler. At least one
// authentication mechanism (Verifier, SecretResolver+SecretRefs, or
// BearerTokens) must be configured so ingress fails closed.
type IngestConfig struct {
	Outbox             domain.EventOutbox
	EventShardCount    int
	TriggerEvaluator   EventTriggerEvaluator
	DefaultTenantID    string
	Verifier           *Signer
	SecretResolver     SecretResolver
	SecretRefs         []string
	BearerTokens       []string
	BearerTokenTenants map[string]string
	MaxBodyBytes       int64
	Now                func() time.Time
}

func (c IngestConfig) validate() error {
	if c.Outbox == nil {
		return fmt.Errorf("webhook: ingest outbox is required")
	}
	if !domain.ValidEventShardCount(c.EventShardCount) {
		return fmt.Errorf("webhook: ingest event shard count must be between 1 and %d", domain.EventShardCount)
	}
	if c.MaxBodyBytes < 1 {
		return fmt.Errorf("webhook: ingest max body bytes must be positive")
	}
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

type funcClock func() time.Time

func (f funcClock) Now() time.Time { return f().UTC() }

// IngestHandler accepts authenticated, signed Spoor alert events over HTTP and
// persists them into the Valkey outbox for asynchronous chef-relay fan-out.
type IngestHandler struct {
	cfg IngestConfig
	now func() time.Time
	ids *domain.ULIDGenerator
}

// NewIngestHandler validates cfg and returns an HTTP handler for event ingress.
func NewIngestHandler(cfg IngestConfig) (*IngestHandler, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = clock.Now
	}
	ids, err := domain.NewULIDGenerator(funcClock(nowFn), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("webhook: ingest id generator: %w", err)
	}
	cfg.BearerTokens = slices.Clone(cfg.BearerTokens)
	cfg.BearerTokenTenants = maps.Clone(cfg.BearerTokenTenants)
	cfg.SecretRefs = slices.Clone(cfg.SecretRefs)
	return &IngestHandler{cfg: cfg, now: nowFn, ids: ids}, nil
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
	tenantID, hasTenantBinding, errStatus, errMsg := h.validateIngestTenantBinding(ev, bearerTenant)
	if errMsg != "" {
		writeIngestError(w, errStatus, errMsg)
		return
	}
	event, err := h.buildOutboxEvent(ev, r.Header)
	if err != nil {
		writeIngestError(w, http.StatusInternalServerError, "event construction failed")
		return
	}
	triggeredJobs := 0
	if hasTenantBinding {
		event.Data[OutboxTriggerMetaKey] = OutboxTriggerMetadata{
			AuthorizedTenantID: tenantID,
			RawSource:          ev.Source,
			RawType:            ev.Type,
			Subject:            ev.Subject,
			Label:              ev.Label,
		}
		if h.cfg.TriggerEvaluator != nil {
			triggered, evalErr := h.cfg.TriggerEvaluator.EvaluateWebhookEvent(r.Context(), event.ID, event.Type, ev, tenantID)
			if evalErr != nil {
				writeIngestError(w, http.StatusServiceUnavailable, "event trigger evaluation failed")
				return
			}
			triggeredJobs = triggered
		}
	}
	if err := h.cfg.Outbox.Append(r.Context(), event); err != nil {
		writeIngestError(w, http.StatusServiceUnavailable, "event outbox persistence failed")
		return
	}
	writeIngestJSON(w, http.StatusAccepted, IngestResult{
		Accepted:      true,
		EventID:       event.ID,
		EventType:     event.Type,
		Shard:         event.Shard,
		TriggeredJobs: triggeredJobs,
	})
}

func (h *IngestHandler) hasAuthorizedTriggerTenant(bearerTenant string) bool {
	return strings.TrimSpace(bearerTenant) != "" || strings.TrimSpace(h.cfg.DefaultTenantID) != ""
}

func (h *IngestHandler) validateIngestTenantBinding(ev IngestEvent, bearerTenant string) (string, bool, int, string) {
	if h.cfg.TriggerEvaluator != nil || h.hasAuthorizedTriggerTenant(bearerTenant) {
		tenantID, status, errMsg := h.resolveAuthorizedTriggerTenant(ev, bearerTenant)
		if errMsg != "" {
			return "", false, status, errMsg
		}
		return tenantID, true, 0, ""
	}
	if strings.TrimSpace(ev.TenantID) != "" {
		return "", false, http.StatusForbidden, "event tenant_id is not permitted without tenant binding"
	}
	if ev.Detail != nil {
		if raw, ok := ev.Detail["tenant_id"].(string); ok && strings.TrimSpace(raw) != "" {
			return "", false, http.StatusForbidden, "event detail tenant_id is not permitted without tenant binding"
		}
	}
	return "", false, 0, ""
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
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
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
	tokenBytes := []byte(token)
	for want, tenantID := range h.cfg.BearerTokenTenants {
		if subtle.ConstantTimeCompare(tokenBytes, []byte(want)) == 1 {
			return true, strings.TrimSpace(tenantID)
		}
	}
	for _, want := range h.cfg.BearerTokens {
		if subtle.ConstantTimeCompare(tokenBytes, []byte(want)) == 1 {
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

func canonicalEventType(source, eventType string) string {
	if len(eventType) > len(source) && eventType[len(source)] == '.' && eventType[:len(source)] == source {
		return eventType
	}
	return source + "." + eventType
}

func buildCanonicalIngestData(ev IngestEvent, rawWebhookID, eventID string) map[string]any {
	data := make(map[string]any, 10)
	data["source"] = ev.Source
	data["type"] = ev.Type
	if ev.SchemaVersion != "" {
		data["schema_version"] = ev.SchemaVersion
	}
	if ev.TenantID != "" {
		data["tenant_id"] = ev.TenantID
	}
	if ev.Subject != "" {
		data["subject"] = ev.Subject
	}
	if ev.Label != "" {
		data["label"] = ev.Label
	}
	if ev.TS != "" {
		data["ts"] = ev.TS
	}
	if ev.Message != "" {
		data["message"] = ev.Message
	}
	if ev.Detail != nil {
		data["detail"] = ev.Detail
	}
	if rawWebhookID != "" && rawWebhookID != eventID {
		data["webhook_id"] = rawWebhookID
	}
	return data
}

func (h *IngestHandler) buildOutboxEvent(ev IngestEvent, header http.Header) (domain.Event, error) {
	rawWebhookID := strings.TrimSpace(header.Get(standardwebhooks.HeaderWebhookID))
	eventID, err := h.resolveIngestEventID(rawWebhookID)
	if err != nil {
		return domain.Event{}, err
	}
	canonicalType := canonicalEventType(ev.Source, ev.Type)
	routingKey := canonicalType
	if ev.Subject != "" {
		routingKey = canonicalType + ":" + ev.Subject
	}
	now := h.now().UTC()
	return domain.Event{
		ID:            eventID,
		SchemaVersion: domain.SchemaV1,
		Revision:      1,
		CreatedAt:     now,
		UpdatedAt:     now,
		Type:          canonicalType,
		Provenance:    domain.EventProvenanceWebhook,
		Shard:         ingestEventShard(routingKey, h.cfg.EventShardCount),
		Data:          buildCanonicalIngestData(ev, rawWebhookID, eventID),
	}, nil
}

func (h *IngestHandler) resolveIngestEventID(rawWebhookID string) (string, error) {
	if rawWebhookID != "" {
		if domain.ValidateEntityID(domain.KindEvent, rawWebhookID) == nil {
			return rawWebhookID, nil
		}
		return domain.DeterministicEntityID(domain.KindEvent, "spoor-ingest", rawWebhookID), nil
	}
	return h.ids.NewEntityID(domain.KindEvent)
}

func ingestEventShard(routingKey string, shardCount int) int64 {
	hash := uint32(2166136261)
	for i := 0; i < len(routingKey); i++ {
		hash = (hash ^ uint32(routingKey[i])) * 16777619
	}
	return int64(hash % uint32(shardCount)) //nolint:gosec // bounded integer conversion
}

type ingestErrorResponse struct {
	Accepted bool   `json:"accepted"`
	Error    string `json:"error"`
}

func writeIngestJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", eventJSONContentType)
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeIngestError(w http.ResponseWriter, status int, msg string) {
	writeIngestJSON(w, status, ingestErrorResponse{Accepted: false, Error: msg})
}

// LoadIngestSecrets parses comma-separated Spoor ingest signing secrets from
// raw or, when raw is empty, from secretFile using an os.OpenRoot guard.
func LoadIngestSecrets(raw, secretFile string) ([]string, error) {
	raw = strings.TrimRight(raw, " \t\r\n")
	if raw == "" {
		if file := strings.TrimSpace(secretFile); file != "" {
			content, err := readIngestSecretFile(file)
			if err != nil {
				return nil, fmt.Errorf("telemetry plane: read CHEF_SPOOR_INGEST_SECRET_FILE: %w", err)
			}
			if content == "" {
				return nil, fmt.Errorf("telemetry plane: CHEF_SPOOR_INGEST_SECRET_FILE is empty")
			}
			raw = content
		}
	}
	if raw == "" {
		return nil, nil
	}
	parts := strings.Split(raw, ",")
	secrets := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			secrets = append(secrets, trimmed)
		}
	}
	return secrets, nil
}

func readIngestSecretFile(path string) (string, error) {
	absPath, err := filepath.Abs(filepath.Clean(path))
	if err != nil {
		return "", err
	}
	root, err := os.OpenRoot(filepath.Dir(absPath))
	if err != nil {
		return "", err
	}
	defer func() { _ = root.Close() }()
	data, err := root.ReadFile(filepath.Base(absPath))
	if err != nil {
		return "", err
	}
	return strings.TrimRight(string(data), " \t\r\n"), nil
}
