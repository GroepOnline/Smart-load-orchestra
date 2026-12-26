package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	defaultWebhookMaxSkewSec = 300
	defaultWebhookReplayCap  = 2048
	defaultWebhookReplayTTL  = 10 * time.Minute
	defaultWebhookMaxBody    = 256 << 10
	whsecPrefix              = "whsec_"
)

// LifecycleWebhookConfig configures the Standard Webhooks v1 push-revocation receiver.
type LifecycleWebhookConfig struct {
	// Secrets holds one or more Standard Webhooks v1 signing secrets (whsec_<base64>
	// or raw secret bytes) to support zero-downtime dual-secret rotation.
	Secrets []string
	// Denylist receives sub/jti revocations for verified lifecycle events.
	Denylist *RevocationDenylist
	// RevocationTTL bounds how long a revoked sub/jti stays in Denylist (should be
	// >= VerifierConfig.MaxTokenTTL).
	RevocationTTL time.Duration
	// MaxTimestampSkew bounds acceptable webhook-timestamp drift (defaults to 300s).
	MaxTimestampSkew time.Duration
	// ReplayCacheMaxEntries bounds tracked webhook-id entries (defaults to 2048).
	ReplayCacheMaxEntries int
	// Logger optionally receives structured telemetry for verified lifecycle events.
	Logger *slog.Logger
	// Now optionally overrides the clock for tests.
	Now func() time.Time
}

type webhookReplayStore struct {
	mu      sync.Mutex
	entries map[string]time.Time
	cap     int
	ttl     time.Duration
}

func newWebhookReplayStore(capEntries int, ttl time.Duration) *webhookReplayStore {
	if capEntries <= 0 {
		capEntries = defaultWebhookReplayCap
	}
	if ttl <= 0 {
		ttl = defaultWebhookReplayTTL
	}
	return &webhookReplayStore{
		entries: make(map[string]time.Time, min(capEntries, 64)),
		cap:     capEntries,
		ttl:     ttl,
	}
}

func (s *webhookReplayStore) checkAndRecord(id string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if exp, ok := s.entries[id]; ok && now.Before(exp) {
		return false
	}
	if len(s.entries) >= s.cap {
		for k, exp := range s.entries {
			if !now.Before(exp) {
				delete(s.entries, k)
			}
		}
		if len(s.entries) >= s.cap {
			return false
		}
	}
	s.entries[id] = now.Add(s.ttl)
	return true
}

func (s *webhookReplayStore) forget(id string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.entries, id)
}

func decodeWebhookSecret(secret string) ([]byte, error) {
	trimmed := strings.TrimSpace(secret)
	if trimmed == "" {
		return nil, errors.New("empty webhook secret")
	}
	if strings.HasPrefix(trimmed, whsecPrefix) {
		raw := strings.TrimPrefix(trimmed, whsecPrefix)
		if raw == "" {
			return nil, errors.New("empty base64 webhook secret")
		}
		b, err := base64.StdEncoding.DecodeString(raw)
		if err != nil {
			b, err = base64.RawStdEncoding.DecodeString(raw)
			if err != nil {
				return nil, fmt.Errorf("invalid base64 webhook secret: %w", err)
			}
		}
		if len(b) == 0 {
			return nil, errors.New("empty decoded webhook secret")
		}
		return b, nil
	}
	return []byte(trimmed), nil
}

func extractStandardV1Signatures(header string) [][]byte {
	var out [][]byte
	for _, token := range strings.Fields(header) {
		if !strings.HasPrefix(token, "v1,") {
			continue
		}
		sig, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(token, "v1,"))
		if err != nil {
			continue
		}
		out = append(out, sig)
	}
	return out
}

func verifyStandardWebhookRequest(
	headers http.Header,
	rawBody []byte,
	secrets []string,
	maxSkew time.Duration,
	now time.Time,
	replay *webhookReplayStore,
) (string, time.Time, error) {
	webhookID := strings.TrimSpace(headers.Get("webhook-id"))
	timestampStr := strings.TrimSpace(headers.Get("webhook-timestamp"))
	sigHeader := strings.TrimSpace(headers.Get("webhook-signature"))
	if webhookID == "" || timestampStr == "" || sigHeader == "" {
		return "", time.Time{}, errors.New("auth: missing Standard Webhooks headers")
	}
	tsSec, err := strconv.ParseInt(timestampStr, 10, 64)
	if err != nil {
		return "", time.Time{}, errors.New("auth: invalid webhook-timestamp")
	}
	skewSec := int64(maxSkew.Seconds())
	if skewSec <= 0 {
		skewSec = defaultWebhookMaxSkewSec
	}
	diff := now.Unix() - tsSec
	if diff < -skewSec || diff > skewSec {
		return "", time.Time{}, errors.New("auth: webhook-timestamp outside tolerance window")
	}
	candidates := extractStandardV1Signatures(sigHeader)
	if len(candidates) == 0 {
		return "", time.Time{}, errors.New("auth: missing v1 webhook-signature")
	}
	signedPayload := webhookID + "." + timestampStr + "." + string(rawBody)
	if !matchesStandardWebhookSignature(signedPayload, candidates, secrets) {
		return "", time.Time{}, errors.New("auth: invalid webhook signature")
	}
	if replay != nil && !replay.checkAndRecord(webhookID, now) {
		return "", time.Time{}, errors.New("auth: duplicate webhook-id replay")
	}
	return webhookID, time.Unix(tsSec, 0).UTC(), nil
}

func matchesStandardWebhookSignature(signedPayload string, candidates [][]byte, secrets []string) bool {
	for _, secret := range secrets {
		key, err := decodeWebhookSecret(secret)
		if err != nil || len(key) == 0 {
			continue
		}
		mac := hmac.New(sha256.New, key)
		_, _ = mac.Write([]byte(signedPayload))
		expected := mac.Sum(nil)
		for _, candidate := range candidates {
			if len(candidate) == len(expected) && subtle.ConstantTimeCompare(candidate, expected) == 1 {
				return true
			}
		}
	}
	return false
}

type lifecycleWebhookPayload struct {
	EventType    string   `json:"event_type"`
	EventID      string   `json:"event_id"`
	ApprovalID   string   `json:"approval_id"`
	Plane        string   `json:"plane"`
	Environment  string   `json:"environment"`
	SubjectID    string   `json:"subject_id"`
	ActorID      string   `json:"actor_id"`
	SessionID    string   `json:"session_id"`
	GrantID      string   `json:"grant_id"`
	ConnectionID string   `json:"connection_id"`
	GroupID      string   `json:"group_id"`
	GroupName    string   `json:"group_name"`
	Groups       []string `json:"groups"`
	Reason       string   `json:"reason"`
	DispatchedAt string   `json:"dispatched_at"`
}

type lifecycleRevocationResult struct {
	action  string
	revoked bool
	cleared bool
	ok      bool
}

func validateWebhookSecrets(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, errors.New("auth: at least one webhook secret is required")
	}
	secrets := make([]string, 0, len(raw))
	for i, s := range raw {
		if _, err := decodeWebhookSecret(s); err != nil {
			return nil, fmt.Errorf("auth: invalid webhook secret at index %d: %w", i, err)
		}
		secrets = append(secrets, strings.TrimSpace(s))
	}
	return secrets, nil
}

// NewLifecycleWebhookHandler returns an http.Handler that verifies Standard
// Webhooks v1 HMAC-SHA256 signatures (with dual-secret rotation and bounded
// webhook-id replay protection) and applies verified chefgroep-auth identity
// lifecycle events to the configured RevocationDenylist.
func NewLifecycleWebhookHandler(cfg LifecycleWebhookConfig) (http.Handler, error) {
	secrets, err := validateWebhookSecrets(cfg.Secrets)
	if err != nil {
		return nil, err
	}
	if cfg.Denylist == nil {
		return nil, errors.New("auth: revocation denylist is required")
	}
	if cfg.RevocationTTL <= 0 {
		return nil, errors.New("auth: revocation TTL must be positive")
	}
	maxSkew := cfg.MaxTimestampSkew
	if maxSkew <= 0 {
		maxSkew = defaultWebhookMaxSkewSec * time.Second
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	replay := newWebhookReplayStore(cfg.ReplayCacheMaxEntries, max(2*maxSkew, defaultWebhookReplayTTL))

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, defaultWebhookMaxBody+1))
		if err != nil || int64(len(body)) > defaultWebhookMaxBody {
			http.Error(w, "invalid body", http.StatusBadRequest)
			return
		}
		webhookID, webhookTime, err := verifyStandardWebhookRequest(r.Header, body, secrets, maxSkew, nowFn(), replay)
		if err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var payload lifecycleWebhookPayload
		if err := json.Unmarshal(body, &payload); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		payload.EventType = strings.TrimSpace(payload.EventType)
		if badMsg := validateLifecyclePayload(payload); badMsg != "" {
			http.Error(w, badMsg, http.StatusBadRequest)
			return
		}
		eventTime := resolveLifecycleEventTime(payload.DispatchedAt, webhookTime)
		result := applyLifecycleRevocation(cfg.Denylist, cfg.RevocationTTL, payload, eventTime)
		if !result.ok {
			replay.forget(webhookID)
			http.Error(w, "revocation denylist at capacity", http.StatusServiceUnavailable)
			return
		}
		logLifecycleWebhookEvent(r, cfg.Logger, webhookID, payload, result)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":         true,
			"event_type": payload.EventType,
			"action":     result.action,
			"revoked":    result.revoked,
			"cleared":    result.cleared,
		})
	}), nil
}

func validateLifecyclePayload(payload lifecycleWebhookPayload) string {
	if payload.EventType == "" {
		return "missing event_type"
	}
	sub := strings.TrimSpace(payload.SubjectID)
	switch payload.EventType {
	case "account.suspended", "group.membership_changed", "account.resumed":
		if sub == "" {
			return "missing subject_id"
		}
	case "session.revoked":
		if sub == "" && strings.TrimSpace(payload.SessionID) == "" {
			return "missing subject_id or session_id"
		}
	case "grant.revoked":
		if sub == "" && strings.TrimSpace(payload.GrantID) == "" {
			return "missing subject_id or grant_id"
		}
	}
	return ""
}

func resolveLifecycleEventTime(dispatchedAt string, webhookTime time.Time) time.Time {
	if trimmed := strings.TrimSpace(dispatchedAt); trimmed != "" {
		if parsed, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
			return parsed.UTC()
		}
	}
	return webhookTime
}

func applyLifecycleRevocation(
	denylist *RevocationDenylist,
	ttl time.Duration,
	payload lifecycleWebhookPayload,
	eventTime time.Time,
) lifecycleRevocationResult {
	switch payload.EventType {
	case "account.suspended", "group.membership_changed":
		return revokeIdentifiers(denylist, ttl, payload.SubjectID, "", eventTime)
	case "session.revoked":
		return revokeIdentifiers(denylist, ttl, payload.SubjectID, payload.SessionID, eventTime)
	case "grant.revoked":
		return revokeIdentifiers(denylist, ttl, payload.SubjectID, payload.GrantID, eventTime)
	case "account.resumed":
		cleared, ok := denylist.unrevokeSubjectAt(payload.SubjectID, ttl, eventTime)
		if !ok {
			return lifecycleRevocationResult{ok: false}
		}
		return lifecycleRevocationResult{action: "resumed", cleared: cleared, ok: true}
	case "group.created", "group.updated", "group.removed":
		return lifecycleRevocationResult{action: "acknowledged", ok: true}
	default:
		return lifecycleRevocationResult{action: "ignored", ok: true}
	}
}

func revokeIdentifiers(denylist *RevocationDenylist, ttl time.Duration, subjectID, tokenID string, eventTime time.Time) lifecycleRevocationResult {
	sub := strings.TrimSpace(subjectID)
	tokID := strings.TrimSpace(tokenID)
	revoked := false
	if sub != "" {
		subRevoked, ok := denylist.revokeSubjectAt(sub, ttl, eventTime)
		if !ok {
			return lifecycleRevocationResult{ok: false}
		}
		if subRevoked {
			revoked = true
		}
	}
	if tokID != "" {
		if !denylist.RevokeJTI(tokID, ttl) {
			return lifecycleRevocationResult{ok: false}
		}
		revoked = true
	}
	action := "revoked"
	if !revoked {
		action = "ignored"
	}
	return lifecycleRevocationResult{action: action, revoked: revoked, ok: true}
}

func logLifecycleWebhookEvent(r *http.Request, logger *slog.Logger, webhookID string, payload lifecycleWebhookPayload, result lifecycleRevocationResult) {
	if logger == nil {
		return
	}
	level := slog.LevelInfo
	if result.action == "ignored" {
		level = slog.LevelWarn
	}
	logger.LogAttrs(r.Context(), level, "auth lifecycle webhook processed",
		slog.String("webhook_id", sanitizeWebhookLogField(webhookID)),
		slog.String("event_type", sanitizeWebhookLogField(payload.EventType)),
		slog.String("event_id", sanitizeWebhookLogField(payload.EventID)),
		slog.String("action", result.action),
		slog.Bool("revoked", result.revoked),
		slog.Bool("cleared", result.cleared),
		slog.String("subject_id", sanitizeWebhookLogField(payload.SubjectID)),
		slog.String("session_id", sanitizeWebhookLogField(payload.SessionID)),
		slog.String("grant_id", sanitizeWebhookLogField(payload.GrantID)),
		slog.String("group_id", sanitizeWebhookLogField(payload.GroupID)),
		slog.Int("group_count", len(payload.Groups)),
	)
}

func sanitizeWebhookLogField(v string) string {
	v = strings.TrimSpace(v)
	return strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' || r < 0x20 || r == 0x7f {
			return -1
		}
		return r
	}, v)
}
