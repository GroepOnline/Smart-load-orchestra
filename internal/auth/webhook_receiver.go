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
		b, err := base64.StdEncoding.DecodeString(raw)
		if err != nil {
			b, err = base64.RawStdEncoding.DecodeString(raw)
			if err != nil {
				return nil, fmt.Errorf("invalid base64 webhook secret: %w", err)
			}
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
) (string, error) {
	webhookID := strings.TrimSpace(headers.Get("webhook-id"))
	timestampStr := strings.TrimSpace(headers.Get("webhook-timestamp"))
	sigHeader := strings.TrimSpace(headers.Get("webhook-signature"))
	if webhookID == "" || timestampStr == "" || sigHeader == "" {
		return "", errors.New("auth: missing Standard Webhooks headers")
	}
	tsSec, err := strconv.ParseInt(timestampStr, 10, 64)
	if err != nil {
		return "", errors.New("auth: invalid webhook-timestamp")
	}
	skewSec := int64(maxSkew.Seconds())
	if skewSec <= 0 {
		skewSec = defaultWebhookMaxSkewSec
	}
	diff := now.Unix() - tsSec
	if diff < -skewSec || diff > skewSec {
		return "", errors.New("auth: webhook-timestamp outside tolerance window")
	}
	candidates := extractStandardV1Signatures(sigHeader)
	if len(candidates) == 0 {
		return "", errors.New("auth: missing v1 webhook-signature")
	}
	signedPayload := webhookID + "." + timestampStr + "." + string(rawBody)
	if !matchesStandardWebhookSignature(signedPayload, candidates, secrets) {
		return "", errors.New("auth: invalid webhook signature")
	}
	if replay != nil && !replay.checkAndRecord(webhookID, now) {
		return "", errors.New("auth: duplicate webhook-id replay")
	}
	return webhookID, nil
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
	Type string `json:"type"`
	Data struct {
		AccountID string `json:"accountId"`
		Subject   string `json:"subject"`
		Sub       string `json:"sub"`
		JTI       string `json:"jti"`
	} `json:"data"`
}

// NewLifecycleWebhookHandler returns an http.Handler that verifies Standard
// Webhooks v1 HMAC-SHA256 signatures (with dual-secret rotation and bounded
// webhook-id replay protection) and records revoked subjects/JTIs into the
// configured RevocationDenylist.
func NewLifecycleWebhookHandler(cfg LifecycleWebhookConfig) (http.Handler, error) {
	if len(cfg.Secrets) == 0 {
		return nil, errors.New("auth: at least one webhook secret is required")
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
	secrets := append([]string(nil), cfg.Secrets...)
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
		webhookID, err := verifyStandardWebhookRequest(r.Header, body, secrets, maxSkew, nowFn(), replay)
		if err != nil {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var payload lifecycleWebhookPayload
		if err := json.Unmarshal(body, &payload); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}
		revoked, ok := applyLifecycleRevocation(cfg.Denylist, cfg.RevocationTTL, payload)
		if !ok {
			replay.forget(webhookID)
			http.Error(w, "revocation denylist at capacity", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":         true,
			"event_type": payload.Type,
			"revoked":    revoked,
		})
	}), nil
}

func applyLifecycleRevocation(
	denylist *RevocationDenylist,
	ttl time.Duration,
	payload lifecycleWebhookPayload,
) (bool, bool) {
	switch payload.Type {
	case "account.suspended", "session.revoked", "grant.revoked", "group.membership_changed":
	default:
		return false, true
	}
	sub := firstNonEmptyString(payload.Data.Subject, payload.Data.Sub, payload.Data.AccountID)
	jti := strings.TrimSpace(payload.Data.JTI)
	revoked := false
	if sub != "" {
		if !denylist.RevokeSubject(sub, ttl) {
			return false, false
		}
		revoked = true
	}
	if jti != "" {
		if !denylist.RevokeJTI(jti, ttl) {
			return false, false
		}
		revoked = true
	}
	return revoked, true
}

func firstNonEmptyString(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
