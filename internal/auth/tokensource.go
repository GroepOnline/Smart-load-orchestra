package auth

import (
	"net/http"
	"strings"
	"time"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

const (
	dpopJWTType                = "dpop+jwt"
	defaultTokenRequestTimeout = 10 * time.Second
	defaultTokenMaxBodyBytes   = 1 << 20
)

func firstTrimmed(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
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
