// Package learnlog implements the two-layer CHANGELOG / LEARNED / operations.log
// CLI (ported from scripts/cloud-agent-learn.py).
package learnlog

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
)

type secretRule struct {
	rx    *regexp.Regexp
	label string
}

var (
	secretRules = []secretRule{
		{regexp.MustCompile(`tskey-[A-Za-z0-9-]{6,}`), "tailscale key (tskey-)"},
		{regexp.MustCompile(`gh[pousr]_[A-Za-z0-9]{20,}`), "github token (gh?_)"},
		// Detection pattern for ChefGroep's agent-token format; lives in tooling
		// to refuse storing one in learn logs.
		{regexp.MustCompile(`\bcgat_[A-Za-z0-9_-]{16,}`), "chefgroep agent token (cgat_)"},
		{regexp.MustCompile(`\bsk-[A-Za-z0-9_-]{16,}`), "api key (sk-)"},
		{regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`), "aws access key (AKIA)"},
		{regexp.MustCompile(`[a-zA-Z][a-zA-Z0-9+.-]*://[^/\s:@]+:[^@\s]+@`), "DSN with credentials"},
	}
	urlRe         = regexp.MustCompile(`https?://[^/\s?#]+`)
	blobRe        = regexp.MustCompile(`[A-Za-z0-9+]{41,}={0,2}`)
	hexEvidenceRe = regexp.MustCompile(`^[0-9a-f]{41,128}$`)
	hexContextRe  = regexp.MustCompile(`(?i)(?:^|[\s(\["'` + "`" + `@/])(?:commit|sha(?:256|384|512|-256|-384|-512)?|digest)\s*[:=\s]\s*$`)
)

func isHexEvidence(stripped string, start, end int) bool {
	if !hexEvidenceRe.MatchString(stripped[start:end]) {
		return false
	}
	return hexContextRe.MatchString(stripped[:start])
}

// ScanSecrets returns labels describing secret-like tokens found in text.
func ScanSecrets(text string) []string {
	findings := make([]string, 0)
	for _, rule := range secretRules {
		if rule.rx.MatchString(text) {
			findings = append(findings, rule.label)
		}
	}
	stripped := urlRe.ReplaceAllString(text, " ")
	for _, loc := range blobRe.FindAllStringIndex(stripped, -1) {
		if isHexEvidence(stripped, loc[0], loc[1]) {
			continue
		}
		findings = append(findings, "long secret-like blob")
		break
	}
	return findings
}

// CheckSecrets returns a refusal error if any part looks like it contains secrets.
func CheckSecrets(parts ...string) error {
	findings := ScanSecrets(strings.Join(parts, "\n"))
	if len(findings) == 0 {
		return nil
	}
	return errors.New("cloud-agent-learn: refused, input looks like it contains secrets: " + strings.Join(findings, "; "))
}

// SafeWebhookURL validates CHEF_LEARN_WEBHOOK_URL / CHEF_HOOK_WEBHOOK_URL.
func SafeWebhookURL() (string, error) {
	raw := strings.TrimSpace(os.Getenv("CHEF_LEARN_WEBHOOK_URL"))
	if raw == "" {
		raw = strings.TrimSpace(os.Getenv("CHEF_HOOK_WEBHOOK_URL"))
	}
	if raw == "" {
		return "", nil
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return "", errors.New("external webhook URL is invalid")
	}
	host := parsed.Hostname()
	localhost := host == "127.0.0.1" || host == "localhost" || host == "::1"
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", errors.New("external webhook URL has unsupported scheme; only https (or http for localhost) is allowed")
	}
	if parsed.Scheme == "http" && !localhost {
		return "", errors.New("external webhook must use https; http is only allowed for localhost")
	}
	if parsed.Host == "" || parsed.User != nil {
		return "", errors.New("external webhook URL must have a host and no embedded credentials")
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", errors.New("external webhook URL must not contain a query or fragment")
	}
	return raw, nil
}

// WebhookHeaders builds request headers (including optional Bearer token & HMAC-SHA256).
func WebhookHeaders(data []byte) (http.Header, error) {
	var parsed map[string]any
	if err := json.Unmarshal(data, &parsed); err != nil {
		return nil, err
	}
	eventID, ok := parsed["eventId"].(string)
	h := make(http.Header)
	h.Set("Content-Type", "application/json")
	h.Set("User-Agent", "chefgroep-continual-learn/1")
	if ok && strings.TrimSpace(eventID) != "" {
		h.Set("Idempotency-Key", eventID)
	}
	if token := os.Getenv("CHEF_LEARN_WEBHOOK_TOKEN"); token != "" {
		h.Set("Authorization", "Bearer "+token)
	}
	if key := os.Getenv("CHEF_LEARN_WEBHOOK_HMAC_KEY"); key != "" {
		mac := hmac.New(sha256.New, []byte(key))
		_, _ = mac.Write(data)
		h.Set("X-Chef-Learn-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	}
	return h, nil
}

// NewNoRedirectClient returns an HTTP client that rejects all 3xx redirects.
func NewNoRedirectClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return errors.New("redirects are not allowed")
		},
	}
}
