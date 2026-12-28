//go:build integration

package control

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

// TestControlProcessLocalJWKS is the first A2.5 process slice: a real
// chef-server child process authenticates control-plane reads through the
// local JWKS branch against a real Valkey. It deliberately covers only
// startup, readiness, capabilities, identity and the 401 boundary — auth
// algorithms beyond EdDSA, introspection, idempotency and writes are not
// claimed here.

func TestControlProcessStartupMigratesLegacyConcurrencyAndServes(t *testing.T) {
	valkeyAddr := startValkey(t)
	client := redis.NewClient(jobConcurrencyRedisOptions(valkeyAddr))
	defer func() { _ = client.Close() }()
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), jobConcurrencyClock{}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	jobID := "job_01ARZ3NDEKTSV4RRFFQ69G5FFA"
	repo, group := "GroepOnline/cloudflare", "startup migration boundary"
	if err := entities.Create(ctx, domain.KindJob, migrationJobPayload(jobID, 1001, repo, group, "queued")); err != nil {
		t.Fatal(err)
	}
	legacyKey := legacyMigrationKey(repo, group)
	if err := client.HSet(ctx, legacyKey, "holder", jobID).Err(); err != nil {
		t.Fatal(err)
	}

	jwks, key, _ := startJWKS(t)
	base := startControl(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "")
	token := controlToken(t, key, jwks.URL, "control:read")

	deadline := harness.TestDeadline(5 * time.Second)
	status := 0
	var body []byte
	for time.Now().Before(deadline) {
		status, body, _, _ = httpGet(t, base+"/readyz", "")
		if status == http.StatusOK {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if status != http.StatusOK {
		t.Fatalf("GET /readyz status = %d body=%s, want 200 after startup migration", status, body)
	}
	status, body, _, _ = httpGet(t, base+"/v1/control/meta/capabilities", token)
	if status != http.StatusOK {
		t.Fatalf("GET capabilities status = %d body=%s, want 200 after startup migration", status, body)
	}
	for _, key := range []string{"{tenant:ctl-job}:conc-id-migration-complete", "{tenant:ctl-job}:conc-id-activated"} {
		value, err := client.Get(ctx, key).Result()
		if err != nil || value != "1" {
			t.Fatalf("migration marker %s=%q err=%v, want exact activation evidence", key, value, err)
		}
	}
	exists, err := client.Exists(ctx, legacyKey).Result()
	if err != nil {
		t.Fatal(err)
	}
	if exists != 0 {
		t.Fatalf("legacy key %q still exists after startup migration", legacyKey)
	}
	state, err := entities.LoadJobConcurrencyState(ctx, 1001, group)
	if err != nil || state.Holder != jobID || len(state.Pending) != 0 {
		t.Fatalf("migrated exact occupancy=%+v err=%v, want holder %s", state, err, jobID)
	}
	wantSchemaCount := len(domain.EntityKinds())
	if !strings.Contains(string(body), fmt.Sprintf(`"schema_count":%d`, wantSchemaCount)) {
		t.Fatalf("capabilities body=%s, want control schema evidence (schema_count=%d)", body, wantSchemaCount)
	}
}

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
	wantSchemaCount := len(domain.EntityKinds())
	if caps.SchemaCount != wantSchemaCount {
		t.Fatalf("schema_count = %d, want %d", caps.SchemaCount, wantSchemaCount)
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
