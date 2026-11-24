package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// IntrospectorConfig carries the Class-B introspection settings plus the
// Class-C limits the caller injects; no threshold is defaulted in code.
type IntrospectorConfig struct {
	// URL is the introspection endpoint (Class-B CHEF_AUTH_INTROSPECT_URL).
	URL string
	// Client is the instrumented HTTP client from internal/httpclient.New.
	Client Doer
	// Timeout bounds one introspection call (Class-C policy, required > 0).
	Timeout time.Duration
	// MaxBodyBytes caps the response body (Class-C policy, required > 0).
	MaxBodyBytes int64
	// Audience, when non-empty, must appear in the introspection response's
	// aud claim for the token to be accepted.
	Audience string
	// Headers are copied onto every introspection request, e.g. for the
	// resource server's own credentials toward the endpoint.
	Headers http.Header
	// Now returns the current time; nil uses the system clock. Injected so
	// tests can pin expiry validation.
	Now func() time.Time
}

// Introspector validates opaque tokens through a configured RFC 7662
// endpoint. Token contents stay fully opaque to this package: no prefix,
// shape or issuer is ever inspected.
type Introspector struct {
	cfg IntrospectorConfig
}

// NewIntrospector validates the introspection configuration.
func NewIntrospector(cfg IntrospectorConfig) (*Introspector, error) {
	if cfg.URL == "" {
		return nil, fmt.Errorf("auth: introspection URL is required")
	}
	if cfg.Client == nil {
		return nil, fmt.Errorf("auth: introspection HTTP client is required")
	}
	if cfg.Timeout <= 0 || cfg.MaxBodyBytes <= 0 {
		return nil, fmt.Errorf("auth: introspection timeout and body limit must be positive (Class-C policy)")
	}
	if cfg.Headers != nil {
		cfg.Headers = cfg.Headers.Clone()
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Introspector{cfg: cfg}, nil
}

// introspectionResponse mirrors the RFC 7662 response members this plane
// consumes. Unknown members are ignored.
type introspectionResponse struct {
	Active   bool   `json:"active"`
	Sub      string `json:"sub"`
	Scope    string `json:"scope"`
	ClientID string `json:"client_id"`
	Username string `json:"username"`
	Exp      int64  `json:"exp"`
	Aud      any    `json:"aud"`
}

// Introspect asks the endpoint whether token is active. Transport errors,
// timeouts and non-2xx answers surface as ErrIntrospectionUnavailable so the
// caller can fail closed; an explicit active:false answer surfaces as
// ErrTokenInactive.
func (i *Introspector) Introspect(ctx context.Context, token string) (*Principal, error) {
	ctx, cancel := context.WithTimeout(ctx, i.cfg.Timeout)
	defer cancel()
	body := url.Values{"token": {token}}.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, i.cfg.URL, strings.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrIntrospectionUnavailable, err)
	}
	for name, values := range i.cfg.Headers {
		for _, value := range values {
			req.Header.Add(name, value)
		}
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	res, err := i.cfg.Client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrIntrospectionUnavailable, err)
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return nil, fmt.Errorf("%w: endpoint answered %s", ErrIntrospectionUnavailable, res.Status)
	}
	payload, err := io.ReadAll(io.LimitReader(res.Body, i.cfg.MaxBodyBytes+1))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrIntrospectionUnavailable, err)
	}
	if int64(len(payload)) > i.cfg.MaxBodyBytes {
		return nil, fmt.Errorf("%w: response exceeds configured byte limit", ErrIntrospectionUnavailable)
	}
	var parsed introspectionResponse
	if err := json.Unmarshal(payload, &parsed); err != nil {
		return nil, fmt.Errorf("%w: malformed response", ErrIntrospectionUnavailable)
	}
	if !parsed.Active {
		return nil, ErrTokenInactive
	}
	subject := firstNonEmpty(parsed.Sub, parsed.Username, parsed.ClientID)
	if subject == "" {
		return nil, fmt.Errorf("%w: introspection response missing subject", ErrToken)
	}
	expiresAt, err := i.expiry(parsed.Exp)
	if err != nil {
		return nil, err
	}
	aud := responseAud(parsed.Aud)
	if i.cfg.Audience != "" && !slices.Contains(aud, i.cfg.Audience) {
		return nil, fmt.Errorf("%w: introspection audience mismatch", ErrToken)
	}
	return &Principal{
		Subject:   subject,
		Scopes:    strings.Fields(parsed.Scope),
		Audience:  aud,
		Method:    MethodIntrospection,
		ExpiresAt: expiresAt,
	}, nil
}

// expiry converts the response "exp" claim, rejecting an already expired token.
func (i *Introspector) expiry(exp int64) (time.Time, error) {
	if exp <= 0 {
		return time.Time{}, nil
	}
	expiresAt := time.Unix(exp, 0).UTC()
	if !expiresAt.After(i.cfg.Now()) {
		return time.Time{}, fmt.Errorf("%w: introspection token expired", ErrTokenExpired)
	}
	return expiresAt, nil
}

// firstNonEmpty returns the first non-empty candidate.
func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

func responseAud(v any) []string {
	switch aud := v.(type) {
	case string:
		if aud == "" {
			return nil
		}
		return []string{aud}
	case []any:
		out := make([]string, 0, len(aud))
		for _, item := range aud {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

// IntrospectingAuthenticator authenticates planes 1 and 3: the configured
// introspection endpoint is authoritative when reachable, mutating requests
// fail closed (503) when it is not, and read-only requests may still be
// authorized through a locally verifiable JWT while introspection is down.
type IntrospectingAuthenticator struct {
	intro *Introspector
	local *Verifier
}

// NewIntrospectingAuthenticator requires at least one working mechanism:
// a configured introspection endpoint, a local JWT verifier, or both.
func NewIntrospectingAuthenticator(intro *Introspector, local *Verifier) (*IntrospectingAuthenticator, error) {
	if intro == nil && local == nil {
		return nil, fmt.Errorf("auth: introspection or local JWT verification is required")
	}
	return &IntrospectingAuthenticator{intro: intro, local: local}, nil
}

// Authenticate implements Authenticator.
func (a *IntrospectingAuthenticator) Authenticate(ctx context.Context, r *http.Request, token string) (*Principal, error) {
	if a.intro != nil {
		p, err := a.intro.Introspect(ctx, token)
		switch {
		case err == nil:
			return p, nil
		case errors.Is(err, ErrIntrospectionUnavailable):
			if isMutating(r.Method) || a.local == nil {
				return nil, err
			}
			// Read-only: stays locally verifiable while introspection is down.
		case errors.Is(err, ErrTokenInactive):
			return nil, err
		default:
			return nil, err
		}
	}
	if a.local == nil {
		return nil, fmt.Errorf("%w: no verification mechanism configured", ErrToken)
	}
	return a.local.Verify(ctx, token, "")
}

// isMutating reports whether the HTTP method may change server state and must
// therefore fail closed when configured introspection is unavailable. Per
// RFC 9110 only GET, HEAD and OPTIONS are treated as read-only; every other
// method fails closed.
func isMutating(method string) bool {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return false
	default:
		return true
	}
}
