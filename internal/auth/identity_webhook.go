package auth

import (
	"container/heap"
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

type dedupeExpiry struct {
	id  string
	exp time.Time
}

type dedupeExpiryHeap []dedupeExpiry

func (h dedupeExpiryHeap) Len() int           { return len(h) }
func (h dedupeExpiryHeap) Less(i, j int) bool { return h[i].exp.Before(h[j].exp) }
func (h dedupeExpiryHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *dedupeExpiryHeap) Push(x any)        { *h = append(*h, x.(dedupeExpiry)) }
func (h *dedupeExpiryHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

type webhookDedupeCache struct {
	mu         sync.Mutex
	seen       map[string]time.Time
	expiries   dedupeExpiryHeap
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

// checkAndMark checks whether id was already processed within its TTL. If not,
// it records id unless maxEntries unexpired IDs are already tracked, in which
// case full=true is returned so unexpired IDs are never evicted inside the
// replay window.
func (c *webhookDedupeCache) checkAndMark(id string, now time.Time) (duplicate bool, full bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for len(c.expiries) > 0 && !now.Before(c.expiries[0].exp) {
		oldest := heap.Pop(&c.expiries).(dedupeExpiry)
		if exp, ok := c.seen[oldest.id]; ok && exp.Equal(oldest.exp) {
			delete(c.seen, oldest.id)
		}
	}
	if _, exists := c.seen[id]; exists {
		return true, false
	}
	if len(c.seen) >= c.maxEntries {
		return false, true
	}
	exp := now.Add(c.ttl)
	c.seen[id] = exp
	heap.Push(&c.expiries, dedupeExpiry{id: id, exp: exp})
	return false, false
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

	event, errCode := parseAndValidateIdentityLifecycleEvent(rawBody)
	if errCode != "" {
		writeIdentityWebhookJSON(w, http.StatusBadRequest, map[string]any{"error": errCode})
		return
	}

	webhookID := strings.TrimSpace(r.Header.Get(standardwebhooks.HeaderWebhookID))
	duplicate, full := h.dedupe.checkAndMark(webhookID, now)
	if duplicate {
		writeIdentityWebhookJSON(w, http.StatusOK, map[string]any{"ok": true, "deduplicated": true})
		return
	}
	if full {
		writeIdentityWebhookJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "dedupe_capacity_exhausted"})
		return
	}

	applyIdentityLifecycleEvent(h.revocations, event)
	writeIdentityWebhookJSON(w, http.StatusOK, map[string]any{
		"ok":         true,
		"event_type": event.EventType,
	})
}

func parseAndValidateIdentityLifecycleEvent(rawBody []byte) (IdentityLifecycleEvent, string) {
	var event IdentityLifecycleEvent
	if err := json.Unmarshal(rawBody, &event); err != nil {
		return IdentityLifecycleEvent{}, "invalid_payload"
	}
	event.EventType = strings.TrimSpace(event.EventType)
	event.SubjectID = strings.TrimSpace(event.SubjectID)
	if event.EventType == "" {
		return IdentityLifecycleEvent{}, "invalid_payload"
	}
	switch event.EventType {
	case "account.suspended", "account.resumed", "session.revoked", "grant.revoked", "group.membership_changed":
		if event.SubjectID == "" {
			return IdentityLifecycleEvent{}, "missing_subject_id"
		}
	}
	return event, ""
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
	switch strings.TrimSpace(event.EventType) {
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
