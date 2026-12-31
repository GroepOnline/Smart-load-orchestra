package auth

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

const (
	dpopJWTType                = "dpop+jwt"
	defaultTokenRequestTimeout = 10 * time.Second
	defaultTokenMaxBodyBytes   = 1 << 20
	defaultRefreshLeadCap      = 30 * time.Second
)

func redactValues(text string, secrets ...string) string {
	pairs := make([]string, 0, len(secrets)*2)
	seen := make(map[string]struct{}, len(secrets))
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		if _, dup := seen[secret]; dup {
			continue
		}
		seen[secret] = struct{}{}
		pairs = append(pairs, secret, "[redacted]")
	}
	if len(pairs) == 0 {
		return text
	}
	return strings.NewReplacer(pairs...).Replace(text)
}

type redactedError struct {
	msg   string
	cause error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.cause }

type tokenFlight struct {
	done  chan struct{}
	token string
	err   error
}

func waitTokenFlight(ctx context.Context, flight *tokenFlight) (string, error) {
	select {
	case <-flight.done:
		return flight.token, flight.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func firstTrimmed(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func validateTokenEndpointURL(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return errors.New("auth: oauth token URL is required")
	}
	parsed, err := url.Parse(raw)
	if err != nil || raw != strings.TrimSpace(raw) || parsed.Host == "" || parsed.User != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
		return errors.New("auth: oauth token URL must be a valid http(s) URL without userinfo")
	}
	return nil
}

func resolveTokenHTTPClient(cfg pkgauth.OAuthTokenSourceConfig) (pkgauth.Doer, error) {
	if cfg.Client != nil {
		return cfg.Client, nil
	}
	component := strings.TrimSpace(cfg.Component)
	if component == "" {
		component = "auth"
	}
	ver := strings.TrimSpace(cfg.Version)
	if ver == "" {
		ver = "dev"
	}
	hc, err := httpclient.New(component, ver)
	if err != nil {
		return nil, err
	}
	hc.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return hc, nil
}
