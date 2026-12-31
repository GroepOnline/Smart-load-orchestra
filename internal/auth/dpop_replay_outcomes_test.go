package auth

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lestrrat-go/jwx/v4/jwa"

	pkgauth "github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

type stubDPoPReplayStore struct {
	outcome DPoPReplayOutcome
	err     error
}

func (s stubDPoPReplayStore) CheckAndRecord(_ context.Context, _, _ string) (DPoPReplayOutcome, error) {
	return s.outcome, s.err
}

func TestMiddlewareDPoPReplayOutcomesAndMetrics(t *testing.T) {
	ecKey, _ := generateTestDPoPKeys(t)
	ecJKT, _ := pkgauth.JWKThumbprint(ecKey.Public())
	jwks := newJWKS(t, makeSet(t, testPublic, jwa.EdDSA(), testKID))
	v := newTestVerifier(t, newSource(t, jwks.URL))
	boundTok := signBoundJWT(t, validClaims(), ecJKT)
	const targetURL = "https://orchestra.chefgroep.online/v1/control/pools"

	metrics := NewDPoPReplayMetrics("control", "node")

	runCase := func(t *testing.T, store DPoPReplayStore, wantStatus int, wantCode string, wantRetryAfter string) {
		t.Helper()
		dpopV, err := NewDPoPVerifier(DPoPVerifierConfig{
			ClockSkew:     time.Minute,
			ReplayStore:   store,
			ReplayMetrics: metrics,
			Plane:         "control",
			Now:           func() time.Time { return testNow },
		})
		if err != nil {
			t.Fatal(err)
		}
		authn, err := NewIntrospectingAuthenticator(nil, v, WithDPoPVerifier(dpopV))
		if err != nil {
			t.Fatal(err)
		}
		handler := RequireAuthentication(authn, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		proof, err := pkgauth.SignDPoPProof(ecKey, http.MethodGet, targetURL, boundTok, "", testNow, rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodGet, targetURL, nil)
		req.Header.Set("Authorization", "DPoP "+boundTok)
		req.Header.Set("DPoP", proof)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != wantStatus {
			t.Fatalf("status = %d; want %d (body=%s)", rec.Code, wantStatus, rec.Body.String())
		}
		if got := rec.Header().Get("Retry-After"); got != wantRetryAfter {
			t.Fatalf("Retry-After = %q; want %q", got, wantRetryAfter)
		}
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("invalid problem JSON: %v", err)
		}
		if body["code"] != wantCode {
			t.Fatalf("problem code = %v; want %q", body["code"], wantCode)
		}
		if detail, _ := body["detail"].(string); strings.Contains(detail, "internal-valkey-secret") {
			t.Fatalf("problem detail leaked internal error: %q", detail)
		}
	}

	t.Run("valkey unavailable returns 503 with Retry-After", func(t *testing.T) {
		runCase(t, stubDPoPReplayStore{
			outcome: DPoPReplayUnavailable,
			err:     errors.New("internal-valkey-secret: dial tcp timeout"),
		}, http.StatusServiceUnavailable, "dpop_replay_unavailable", "1")
	})
	t.Run("capacity exceeded returns 429 with Retry-After", func(t *testing.T) {
		runCase(t, stubDPoPReplayStore{
			outcome: DPoPReplayCapacityExceeded,
		}, http.StatusTooManyRequests, "dpop_replay_capacity_exceeded", "1")
	})
	t.Run("genuine replay returns 401 without Retry-After", func(t *testing.T) {
		runCase(t, stubDPoPReplayStore{
			outcome: DPoPReplayDuplicate,
		}, http.StatusUnauthorized, "dpop_proof_replayed", "")
	})
	t.Run("unknown outcome fails closed with 503", func(t *testing.T) {
		runCase(t, stubDPoPReplayStore{
			outcome: DPoPReplayOutcome(99),
		}, http.StatusServiceUnavailable, "dpop_replay_unavailable", "1")
	})

	var prom strings.Builder
	metrics.WritePrometheus(t.Context(), &prom)
	out := prom.String()
	for _, want := range []string{
		`chef_orchestrator_dpop_replay_rejections_total{plane="control"} 1`,
		`chef_orchestrator_dpop_replay_store_errors_total{plane="control"} 2`,
		`chef_orchestrator_dpop_replay_capacity_rejections_total{plane="control"} 1`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("prometheus output missing %q:\n%s", want, out)
		}
	}
}
