package otlpgateway

import (
	"crypto/subtle"
	"net/http"
	"strings"
)

const (
	cfAccessClientIDHeader     = "CF-Access-Client-Id"
	cfAccessClientSecretHeader = "CF-Access-Client-Secret"
)

func (a AuthConfig) hasCredentials() bool {
	for _, tok := range a.BearerTokens {
		if strings.TrimSpace(tok) != "" {
			return true
		}
	}
	return strings.TrimSpace(a.CFAccessClientID) != "" && strings.TrimSpace(a.CFAccessClientSecret) != ""
}

func (a AuthConfig) authenticate(r *http.Request) bool {
	if a.matchBearer(r.Header.Get("Authorization")) {
		return true
	}
	return a.matchCFAccess(r.Header.Get(cfAccessClientIDHeader), r.Header.Get(cfAccessClientSecretHeader))
}

func (a AuthConfig) matchBearer(authHeader string) bool {
	if len(a.BearerTokens) == 0 {
		return false
	}
	scheme, token, ok := strings.Cut(strings.TrimSpace(authHeader), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return false
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return false
	}
	matched := false
	for _, allowed := range a.BearerTokens {
		allowed = strings.TrimSpace(allowed)
		if allowed != "" && constantTimeEqual(token, allowed) {
			matched = true
		}
	}
	return matched
}

func (a AuthConfig) matchCFAccess(clientID, clientSecret string) bool {
	expectedID := strings.TrimSpace(a.CFAccessClientID)
	expectedSecret := strings.TrimSpace(a.CFAccessClientSecret)
	if expectedID == "" || expectedSecret == "" {
		return false
	}
	idOK := constantTimeEqual(strings.TrimSpace(clientID), expectedID)
	secretOK := constantTimeEqual(strings.TrimSpace(clientSecret), expectedSecret)
	return idOK && secretOK
}

func constantTimeEqual(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func (a AuthConfig) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !a.authenticate(r) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
			return
		}
		next.ServeHTTP(w, r)
	})
}
