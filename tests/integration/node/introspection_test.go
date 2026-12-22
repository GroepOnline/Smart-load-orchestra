//go:build integration

package node

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

// TestNodeProcessIntrospectionEnforcesRevocationAndFailsClosed verifies that
// chef-server running --planes=control,node routes node plane bearer tokens
// through CHEF_AUTH_INTROSPECT_URL: revoked runner JWTs are rejected with HTTP
// 401 token_inactive on /v1/node/attempts/{attId}/credentials and
// /v1/node/attempts/{attId}/artifacts/presign, active tokens pass auth, and
// unreachable introspection fails closed with HTTP 503 on mutating node routes.
func TestNodeProcessIntrospectionEnforcesRevocationAndFailsClosed(t *testing.T) {
	valkeyAddr := harness.StartValkey(t)
	jwks, key, _ := harness.StartJWKS(t)
	_, runnerSub, _, _ := seedRuntimeEntities(t, valkeyAddr)

	var mode atomic.Int32 // 0 = inactive, 1 = active, 2 = unavailable (503)
	var calls atomic.Int32
	const attemptID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"

	introspection := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/introspect" {
			http.NotFound(w, r)
			return
		}
		calls.Add(1)
		switch mode.Load() {
		case 1:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"active":true,"sub":"` + runnerSub + `","aud":"chefgroep-orchestrator"}`))
		case 2:
			w.WriteHeader(http.StatusServiceUnavailable)
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"active":false}`))
		}
	}))
	t.Cleanup(introspection.Close)

	base := harness.StartControlPlanes(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", introspection.URL+"/introspect", "control,node")
	token := harness.ScopedToken(t, key, jwks.URL, runnerSub, "control:read")

	assertProblem := func(t *testing.T, status int, body []byte, wantStatus int, wantCode string) {
		t.Helper()
		if status != wantStatus {
			t.Fatalf("status = %d body=%s; want %d", status, body, wantStatus)
		}
		var prob map[string]any
		if err := json.Unmarshal(body, &prob); err != nil {
			t.Fatalf("decode problem %q: %v", body, err)
		}
		if prob["code"] != wantCode {
			t.Fatalf("problem code = %v; want %q (body=%s)", prob["code"], wantCode, body)
		}
	}

	t.Run("revoked JWT rejected with 401 token_inactive on control and node planes", func(t *testing.T) {
		mode.Store(0)

		cpStatus, cpBody, _ := harness.Request(t, http.MethodGet, base+"/v1/control/meta/capabilities", token, "", nil)
		assertProblem(t, cpStatus, cpBody, http.StatusUnauthorized, "token_inactive")
		callsAfterCP := calls.Load()
		if callsAfterCP < 1 {
			t.Fatalf("calls after control plane = %d; want >= 1", callsAfterCP)
		}

		headers := http.Header{
			"Idempotency-Key": {"node-revoked-creds"},
			"X-Fence-Token":   {"1"},
		}
		credStatus, credBody, _ := harness.Request(t, http.MethodPost, base+"/v1/node/attempts/"+attemptID+"/credentials", token, "", headers)
		assertProblem(t, credStatus, credBody, http.StatusUnauthorized, "token_inactive")

		headers.Set("Idempotency-Key", "node-revoked-presign")
		presignStatus, presignBody, _ := harness.Request(t, http.MethodPost, base+"/v1/node/attempts/"+attemptID+"/artifacts/presign", token, `{"artifact_path":"build.tar.gz","method":"PUT"}`, headers)
		assertProblem(t, presignStatus, presignBody, http.StatusUnauthorized, "token_inactive")

		callsAfterPresign := calls.Load()
		if callsAfterPresign <= callsAfterCP+1 {
			t.Fatalf("introspection calls after presign = %d, after cp = %d; want both node calls introspected", callsAfterPresign, callsAfterCP)
		}
	})

	t.Run("active token passes node authentication", func(t *testing.T) {
		mode.Store(1)
		headers := http.Header{"Idempotency-Key": {"node-active-ticket"}}
		status, body, _ := harness.Request(t, http.MethodPost, base+"/v1/node/"+runnerSub+"/ws-ticket", token, "", headers)
		if status != http.StatusCreated && status != http.StatusOK {
			t.Fatalf("active ws-ticket status = %d body=%s; want 200/201", status, body)
		}
		if !strings.Contains(string(body), "ticket") {
			t.Fatalf("active ws-ticket body = %s; want ticket payload", body)
		}
	})

	t.Run("unreachable introspection fails closed with 503 on mutating node routes", func(t *testing.T) {
		mode.Store(2)
		headers := http.Header{
			"Idempotency-Key": {"node-outage-creds"},
			"X-Fence-Token":   {"1"},
		}
		credStatus, credBody, _ := harness.Request(t, http.MethodPost, base+"/v1/node/attempts/"+attemptID+"/credentials", token, "", headers)
		assertProblem(t, credStatus, credBody, http.StatusServiceUnavailable, "introspection_unavailable")

		headers.Set("Idempotency-Key", "node-outage-presign")
		presignStatus, presignBody, _ := harness.Request(t, http.MethodPost, base+"/v1/node/attempts/"+attemptID+"/artifacts/presign", token, `{"artifact_path":"build.tar.gz","method":"PUT"}`, headers)
		assertProblem(t, presignStatus, presignBody, http.StatusServiceUnavailable, "introspection_unavailable")
	})
}
