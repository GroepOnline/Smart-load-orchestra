package auth

import (
	"context"
	"strings"
	"time"
)

type subjectTokenContextKey struct{}

// SubjectTokenContext carries a verified inbound user access token on a
// request-scoped context.Context so outbound transports (such as the SDK
// oauthRoundTripper) can perform RFC 8693 token exchange without exposing raw
// tokens in logs, metrics, or storage.
type SubjectTokenContext struct {
	Token      string    `json:"-"`
	ExpiresAt  time.Time `json:"expires_at,omitzero"`
	Resource   string    `json:"resource,omitempty"`
	Audience   string    `json:"audience,omitempty"`
	Scope      string    `json:"scope,omitempty"`
	ActorToken string    `json:"-"`
}

// String redacts raw token material when formatted with %s or %v.
func (SubjectTokenContext) String() string { return "[REDACTED]" }

// GoString redacts raw token material when formatted with %#v.
func (SubjectTokenContext) GoString() string { return "SubjectTokenContext{[REDACTED]}" }

// MarshalJSON redacts raw token material when encoded with encoding/json.
func (SubjectTokenContext) MarshalJSON() ([]byte, error) { return []byte(`"[REDACTED]"`), nil }

// WithSubjectToken attaches a verified inbound access token and its optional
// expiry to ctx. Blank tokens are ignored so background contexts remain clean.
func WithSubjectToken(ctx context.Context, token string, expiresAt time.Time) context.Context {
	return WithSubjectTokenContext(ctx, SubjectTokenContext{
		Token:     token,
		ExpiresAt: expiresAt,
	})
}

// WithSubjectTokenContext attaches a verified inbound subject token context
// (including optional target resource/scope overrides) to ctx. Blank tokens
// are ignored so background contexts remain clean.
func WithSubjectTokenContext(ctx context.Context, subj SubjectTokenContext) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	trimmed := strings.TrimSpace(subj.Token)
	if trimmed == "" {
		return ctx
	}
	subj.Token = trimmed
	subj.ActorToken = strings.TrimSpace(subj.ActorToken)
	subj.Resource = strings.TrimSpace(subj.Resource)
	subj.Audience = strings.TrimSpace(subj.Audience)
	subj.Scope = strings.TrimSpace(subj.Scope)
	return context.WithValue(ctx, subjectTokenContextKey{}, subj)
}

// SubjectTokenFromContext extracts the request-scoped subject token context
// attached via WithSubjectToken or WithSubjectTokenContext, if present.
func SubjectTokenFromContext(ctx context.Context) (SubjectTokenContext, bool) {
	if ctx == nil {
		return SubjectTokenContext{}, false
	}
	val, ok := ctx.Value(subjectTokenContextKey{}).(SubjectTokenContext)
	if !ok || strings.TrimSpace(val.Token) == "" {
		return SubjectTokenContext{}, false
	}
	return val, true
}
