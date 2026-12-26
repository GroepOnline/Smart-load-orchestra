//go:build integration

package control

import (
	"crypto/ed25519"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

var sharedControlValkey harness.SharedValkey

func startValkey(t *testing.T) string {
	t.Helper()
	return sharedControlValkey.Start(t)
}
func startJWKS(t *testing.T) (*httptest.Server, ed25519.PrivateKey, *atomic.Bool) {
	return harness.StartJWKS(t)
}
func controlToken(t *testing.T, key ed25519.PrivateKey, issuer, scope string) string {
	return harness.ControlToken(t, key, issuer, scope)
}
func request(t *testing.T, method, url, bearer, payload string, headers http.Header) (int, []byte, http.Header) {
	return harness.Request(t, method, url, bearer, payload, headers)
}
func httpGet(t *testing.T, url, bearer string) (int, []byte, string, string) {
	return harness.HTTPGet(t, url, bearer)
}
func startControl(t *testing.T, valkeyAddr, issuer, jwksURL, introspectionURL string) string {
	return harness.StartControl(t, valkeyAddr, issuer, jwksURL, introspectionURL)
}
