package webhook

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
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

// IngestEvent is the versioned external alert event payload accepted by
// IngestHandler (compatible with Spoor alert webhook payloads).
type IngestEvent struct {
	SchemaVersion string         `json:"schema_version,omitempty"`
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
	Accepted  bool   `json:"accepted"`
	EventID   string `json:"event_id"`
	EventType string `json:"event_type"`
	Shard     int64  `json:"shard"`
}

// IngestConfig configures an authenticated IngestHandler. At least one
// authentication mechanism (Verifier, SecretResolver+SecretRefs, or
// BearerTokens) must be configured so ingress fails closed.
type IngestConfig struct {
	Outbox          domain.EventOutbox
	EventShardCount int
	Verifier        *Signer
	SecretResolver  SecretResolver
	SecretRefs      []string
	BearerTokens    []string
	MaxBodyBytes    int64
	Now             func() time.Time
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
	if c.Verifier == nil && !hasDynamicVerifier && len(c.BearerTokens) == 0 {
		return fmt.Errorf("webhook: ingest requires signature verification or bearer token authentication")
	}
	for _, tok := range c.BearerTokens {
		if strings.TrimSpace(tok) == "" {
			return fmt.Errorf("webhook: ingest bearer token must not be empty")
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
		nowFn = time.Now
	}
	ids, err := domain.NewULIDGenerator(funcClock(nowFn), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("webhook: ingest id generator: %w", err)
	}
	cfg.BearerTokens = slices.Clone(cfg.BearerTokens)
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
	if !h.checkBearerAuth(r) {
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
	ev, rawData, errMsg := parseIngestEvent(rawBody, r.Header)
	if errMsg != "" {
		writeIngestError(w, http.StatusBadRequest, errMsg)
		return
	}
	event, err := h.buildOutboxEvent(ev, rawData, r.Header)
	if err != nil {
		writeIngestError(w, http.StatusInternalServerError, "event construction failed")
		return
	}
	if err := h.cfg.Outbox.Append(r.Context(), event); err != nil {
		writeIngestError(w, http.StatusServiceUnavailable, "event outbox persistence failed")
		return
	}
	writeIngestJSON(w, http.StatusAccepted, IngestResult{
		Accepted:  true,
		EventID:   event.ID,
		EventType: event.Type,
		Shard:     event.Shard,
	})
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

func (h *IngestHandler) checkBearerAuth(r *http.Request) bool {
	if len(h.cfg.BearerTokens) == 0 {
		return true
	}
	authz := strings.TrimSpace(r.Header.Get("Authorization"))
	prefix, token, ok := strings.Cut(authz, " ")
	if !ok || !strings.EqualFold(prefix, "Bearer") {
		return false
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return false
	}
	for _, want := range h.cfg.BearerTokens {
		if subtle.ConstantTimeCompare([]byte(token), []byte(want)) == 1 {
			return true
		}
	}
	return false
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

func parseIngestEvent(rawBody []byte, header http.Header) (IngestEvent, map[string]any, string) {
	if !json.Valid(rawBody) {
		return IngestEvent{}, nil, "invalid json payload"
	}
	var ev IngestEvent
	if err := json.Unmarshal(rawBody, &ev); err != nil {
		return IngestEvent{}, nil, "invalid event payload"
	}
	ev.Source = strings.TrimSpace(ev.Source)
	ev.Type = strings.TrimSpace(ev.Type)
	ev.Subject = strings.TrimSpace(ev.Subject)
	if ev.Source == "" {
		return IngestEvent{}, nil, "event source is required"
	}
	if ev.Type == "" {
		return IngestEvent{}, nil, "event type is required"
	}
	version := strings.TrimSpace(ev.SchemaVersion)
	if version == "" {
		version = strings.TrimSpace(header.Get(HeaderSpoorEventVersion))
	}
	if version != "" && version != "1" && version != "1.0" {
		return IngestEvent{}, nil, "unsupported event schema_version"
	}
	var rawData map[string]any
	if err := json.Unmarshal(rawBody, &rawData); err != nil || rawData == nil {
		return IngestEvent{}, nil, "invalid event payload"
	}
	rawData["source"] = ev.Source
	rawData["type"] = ev.Type
	return ev, rawData, ""
}

func canonicalEventType(source, eventType string) string {
	prefix := source + "."
	if strings.HasPrefix(eventType, prefix) {
		return eventType
	}
	return prefix + eventType
}

func (h *IngestHandler) buildOutboxEvent(ev IngestEvent, rawData map[string]any, header http.Header) (domain.Event, error) {
	rawWebhookID := strings.TrimSpace(header.Get(standardwebhooks.HeaderWebhookID))
	eventID, err := h.resolveIngestEventID(rawWebhookID)
	if err != nil {
		return domain.Event{}, err
	}
	if rawWebhookID != "" && rawWebhookID != eventID {
		if _, exists := rawData["webhook_id"]; !exists {
			rawData["webhook_id"] = rawWebhookID
		}
	}
	canonicalType := canonicalEventType(ev.Source, ev.Type)
	routingKey := canonicalType
	if ev.Subject != "" {
		routingKey = canonicalType + ":" + ev.Subject
	}
	now := h.now().UTC()
	return domain.Event{
		Envelope: domain.Envelope{
			ID:            eventID,
			SchemaVersion: domain.SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		Type:  canonicalType,
		Shard: ingestEventShard(routingKey, h.cfg.EventShardCount),
		Data:  rawData,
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
	h := fnv.New32a()
	_, _ = h.Write([]byte(routingKey))
	return int64(h.Sum32() % uint32(shardCount))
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
