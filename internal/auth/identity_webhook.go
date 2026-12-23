package auth

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	standardwebhooks "github.com/standard-webhooks/standard-webhooks/libraries/go"
)

// WebhookVerifier verifies Standard Webhooks v1 headers and replay windows
// (satisfied by *internal/webhook.Signer).
type WebhookVerifier interface {
	Verify(payload []byte, h http.Header, now time.Time) error
}

// IdentityLifecycleEvent represents a signed ChefGroep Auth identity lifecycle webhook payload.
type IdentityLifecycleEvent struct {
	EventType  string `json:"event_type"`
	SubjectID  string `json:"subject_id,omitempty"`
	ResourceID string `json:"resource_id,omitempty"`
	SessionID  string `json:"session_id,omitempty"`
	GrantID    string `json:"grant_id,omitempty"`
	GroupID    string `json:"group_id,omitempty"`
}

// IdentityWebhookConfig configures the Standard Webhooks v1 receiver that
// updates a SubjectRevocationList on ChefGroep Auth identity lifecycle events.
type IdentityWebhookConfig struct {
	// Verifier verifies Standard Webhooks v1 signatures and replay windows (e.g. *webhook.Signer).
	Verifier WebhookVerifier
	// Revocations is the target subject revocation list updated on valid events.
	Revocations *SubjectRevocationList
	// MaxBodyBytes caps the incoming webhook request body (Class-C policy, required > 0).
	MaxBodyBytes int64
	// DedupeTTL is how long processed webhook-id values are remembered (Class-C policy, required > 0).
	DedupeTTL time.Duration
	// DedupeMaxEntries caps the deduplication cache size (Class-C policy, required > 0).
	DedupeMaxEntries int
	// Now returns the current time; nil uses time.Now.
	Now func() time.Time
}

type webhookDedupeCache struct {
	mu         sync.Mutex
	seen       map[string]time.Time
	ttl        time.Duration
	maxEntries int
}

func newWebhookDedupeCache(ttl time.Duration, maxEntries int) *webhookDedupeCache {
	return &webhookDedupeCache{
		seen:       make(map[string]time.Time),
		ttl:        ttl,
		maxEntries: maxEntries,
	}
}

func (c *webhookDedupeCache) checkAndMark(id string, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, exp := range c.seen {
		if !now.Before(exp) {
			delete(c.seen, k)
		}
	}
	if _, exists := c.seen[id]; exists {
		return true
	}
	if len(c.seen) >= c.maxEntries {
		var oldestKey string
		var oldestExp time.Time
		for k, exp := range c.seen {
			if oldestKey == "" || exp.Before(oldestExp) {
				oldestKey = k
				oldestExp = exp
			}
		}
		if oldestKey != "" {
			delete(c.seen, oldestKey)
		}
	}
	c.seen[id] = now.Add(c.ttl)
	return false
}

// NewIdentityWebhookHandler returns an http.Handler that verifies Standard
// Webhooks v1 signatures (supporting dual-secret rotation and the 5-minute
// replay tolerance), deduplicates by webhook-id, and updates cfg.Revocations.
func NewIdentityWebhookHandler(cfg IdentityWebhookConfig) (http.Handler, error) {
	if cfg.Verifier == nil {
		return nil, fmt.Errorf("auth: identity webhook verifier is required")
	}
	if cfg.Revocations == nil {
		return nil, fmt.Errorf("auth: identity webhook revocation list is required")
	}
	if cfg.MaxBodyBytes <= 0 {
		return nil, fmt.Errorf("auth: identity webhook max body bytes must be positive")
	}
	if cfg.DedupeTTL <= 0 || cfg.DedupeMaxEntries <= 0 {
		return nil, fmt.Errorf("auth: identity webhook dedupe ttl and max entries must be positive")
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &identityWebhookHandler{
		verifier:     cfg.Verifier,
		revocations:  cfg.Revocations,
		maxBodyBytes: cfg.MaxBodyBytes,
		now:          nowFn,
		dedupe:       newWebhookDedupeCache(cfg.DedupeTTL, cfg.DedupeMaxEntries),
	}, nil
}

type identityWebhookHandler struct {
	verifier     WebhookVerifier
	revocations  *SubjectRevocationList
	maxBodyBytes int64
	now          func() time.Time
	dedupe       *webhookDedupeCache
}

func (h *identityWebhookHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeIdentityWebhookJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "method_not_allowed"})
		return
	}
	rawBody, status, errCode := h.readBody(r)
	if errCode != "" {
		writeIdentityWebhookJSON(w, status, map[string]any{"error": errCode})
		return
	}

	now := h.now()
	if err := h.verifier.Verify(rawBody, r.Header, now); err != nil {
		writeIdentityWebhookJSON(w, http.StatusUnauthorized, map[string]any{"error": "invalid_signature"})
		return
	}
	webhookID := strings.TrimSpace(r.Header.Get(standardwebhooks.HeaderWebhookID))
	if h.dedupe.checkAndMark(webhookID, now) {
		writeIdentityWebhookJSON(w, http.StatusOK, map[string]any{"ok": true, "deduplicated": true})
		return
	}

	var event IdentityLifecycleEvent
	if err := json.Unmarshal(rawBody, &event); err != nil || strings.TrimSpace(event.EventType) == "" {
		writeIdentityWebhookJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid_payload"})
		return
	}

	applyIdentityLifecycleEvent(h.revocations, event)
	writeIdentityWebhookJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"event_type": event.EventType,
	})
}

func (h *identityWebhookHandler) readBody(r *http.Request) ([]byte, int, string) {
	if r.Body == nil {
		return nil, http.StatusBadRequest, "empty_body"
	}
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, h.maxBodyBytes+1))
	if err != nil {
		return nil, http.StatusBadRequest, "invalid_body"
	}
	if int64(len(rawBody)) > h.maxBodyBytes {
		return nil, http.StatusRequestEntityTooLarge, "payload_too_large"
	}
	return rawBody, 0, ""
}

func applyIdentityLifecycleEvent(revocations *SubjectRevocationList, event IdentityLifecycleEvent) {
	sub := strings.TrimSpace(event.SubjectID)
	switch event.EventType {
	case "account.suspended":
		revocations.Suspend(sub)
	case "account.resumed":
		revocations.Resume(sub)
	case "session.revoked", "grant.revoked", "group.membership_changed":
		revocations.Revoke(sub)
	}
}

func writeIdentityWebhookJSON(w http.ResponseWriter, status int, payload map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
