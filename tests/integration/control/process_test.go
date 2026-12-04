//go:build integration

package control

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
)

// TestControlProcessLocalJWKS is the first A2.5 process slice: a real
// chef-server child process authenticates control-plane reads through the
// local JWKS branch against a real Valkey. It deliberately covers only
// startup, readiness, capabilities, identity and the 401 boundary — auth
// algorithms beyond EdDSA, introspection, idempotency and writes are not
// claimed here.
func TestControlProcessLocalJWKS(t *testing.T) {
	valkeyAddr := startValkey(t)
	jwks, key, correctUA := startJWKS(t)
	base := startControl(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "")
	token := controlToken(t, key, jwks.URL, "control:read")

	status, _, _, _ := httpGet(t, base+"/readyz", "")
	if status != http.StatusOK {
		t.Fatalf("GET /readyz status = %d, want 200 with a reachable Valkey", status)
	}

	status, body, _, _ := httpGet(t, base+"/v1/control/meta/capabilities", token)
	if status != http.StatusOK {
		t.Fatalf("GET capabilities status = %d, want 200", status)
	}
	var caps controlhttp.Capabilities
	if err := json.Unmarshal(body, &caps); err != nil {
		t.Fatalf("decode capabilities: %v", err)
	}
	if caps.SchemaCount != 20 {
		t.Fatalf("schema_count = %d, want 20", caps.SchemaCount)
	}
	if len(caps.Planes) != 1 || caps.Planes[0] != "control" {
		t.Fatalf("planes = %v, want exactly [control]", caps.Planes)
	}

	status, body, _, _ = httpGet(t, base+"/v1/control/whoami", token)
	if status != http.StatusOK {
		t.Fatalf("GET whoami status = %d, want 200", status)
	}
	var identity controlhttp.Identity
	if err := json.Unmarshal(body, &identity); err != nil {
		t.Fatalf("decode whoami: %v", err)
	}
	if identity.Subject != "a25-operator" {
		t.Fatalf("subject = %q, want a25-operator", identity.Subject)
	}
	if len(identity.Scopes) != 1 || identity.Scopes[0] != "control:read" {
		t.Fatalf("scopes = %v, want exactly [control:read]", identity.Scopes)
	}

	if !correctUA.Load() {
		t.Fatal("JWKS fetch did not use the required chefgroep-exec-server/ User-Agent")
	}

	wrongIssuerToken := controlToken(t, key, "https://wrong-issuer.example.test", "control:read")
	for _, tc := range []struct {
		name   string
		bearer string
	}{
		{name: "missing token"},
		{name: "wrong issuer", bearer: wrongIssuerToken},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, body, mediaType, challenge := httpGet(t, base+"/v1/control/whoami", tc.bearer)
			if status != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", status)
			}
			if mediaType != "application/problem+json" {
				t.Fatalf("media type = %q, want application/problem+json", mediaType)
			}
			var problem controlhttp.Problem
			if err := json.Unmarshal(body, &problem); err != nil {
				t.Fatalf("decode problem: %v", err)
			}
			if problem.Status != 401 || problem.Type != "about:blank" || problem.Title != "Unauthorized" {
				t.Fatalf("problem = %+v, want status 401 type about:blank title Unauthorized", problem)
			}
			if !strings.HasPrefix(challenge, "Bearer") {
				t.Fatalf("WWW-Authenticate = %q, want Bearer challenge", challenge)
			}
		})
	}
}
