//go:build integration

package control

import (
	"crypto/ed25519"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	bootstrapvalkey "github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap/valkey"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

var sharedControlValkey harness.SharedValkey

type controlHarnessClock struct{}

func (controlHarnessClock) Now() time.Time { return time.Now().UTC() }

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
	t.Helper()
	seedControlBootstrapRevisionIfMissing(t, valkeyAddr)
	return harness.StartControl(t, valkeyAddr, issuer, jwksURL, introspectionURL)
}

func seedControlBootstrapRevisionIfMissing(t *testing.T, valkeyAddr string) {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: valkeyAddr})
	defer func() { _ = client.Close() }()
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), controlHarnessClock{}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	if err := bootstrapvalkey.CheckInitialConfigSeeded(t.Context(), entities); errors.Is(err, bootstrapvalkey.ErrControlBootstrapUnseeded) {
		if initErr := entities.InitConfigRevision(t.Context()); initErr != nil && !errors.Is(initErr, redisstore.ErrAlreadyExists) {
			t.Fatalf("seed control bootstrap revision: %v", initErr)
		}
	} else if err != nil {
		t.Fatalf("check control bootstrap state: %v", err)
	}
}
