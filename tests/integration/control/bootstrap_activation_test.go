//go:build integration

package control

import (
	"crypto/ed25519"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
	"github.com/redis/go-redis/v9"
)

// TestBootstrapWriterRecoversByteEqualPartialState proves the explicit
// first-boot writer resumes a deterministic partial write against the real
// Valkey store instead of treating recovery as a foreign-state conflict.
func TestBootstrapWriterRecoversByteEqualPartialState(t *testing.T) {
	valkeyAddr := startValkey(t)
	seedByteEqualBootstrapPrefix(t, valkeyAddr)
	jwks, key, _ := startJWKS(t)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control", map[string]string{"CHEF_BOOTSTRAP_WRITE": "true"})
	operator := controlToken(t, key, jwks.URL, "control:read control:write")

	bundleBytes, err := os.ReadFile("../testdata/ci-runners-config-bundle.json")
	if err != nil {
		t.Fatal(err)
	}
	status, body, _ := request(t, http.MethodPut, base+"/v1/control/config/import?dry_run=true", operator, string(bundleBytes), http.Header{"If-Match": {`"rev-1"`}})
	if status != http.StatusAccepted {
		t.Fatalf("dry-run import after byte-equal recovery status=%d body=%s", status, body)
	}
}

type bootstrapWriterClock struct{}

func (bootstrapWriterClock) Now() time.Time { return time.Now().UTC() }

func seedByteEqualBootstrapPrefix(t *testing.T, valkeyAddr string) {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: valkeyAddr})
	defer func() { _ = client.Close() }()
	entities, err := redisstore.NewEntityStore(redisstore.NewStandalonePin(client), bootstrapWriterClock{}, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	for _, seed := range []struct {
		name string
		kind domain.EntityKind
	}{
		{"platform-policy.json", domain.KindPlatformPolicy},
		{"adapter-type.json", domain.KindAdapterType},
	} {
		raw, err := os.ReadFile("../../../configs/bootstrap/" + seed.name)
		if err != nil {
			t.Fatal(err)
		}
		if seed.kind == domain.KindPlatformPolicy {
			var policy domain.PlatformPolicy
			if err := json.Unmarshal(raw, &policy); err != nil {
				t.Fatal(err)
			}
			raw, err = json.Marshal(policy)
			if err != nil {
				t.Fatal(err)
			}
		}
		if err := entities.Create(t.Context(), seed.kind, raw); err != nil {
			t.Fatalf("seed byte-equal %s: %v", seed.name, err)
		}
	}
}

type bootstrapBoundaryResource struct {
	ID            string   `json:"id"`
	Name          string   `json:"name,omitempty"`
	Status        string   `json:"status,omitempty"`
	PoolID        string   `json:"pool_id,omitempty"`
	AdapterTypeID string   `json:"adapter_type_id,omitempty"`
	TrustPolicy   string   `json:"trust_policy,omitempty"`
	Labels        []string `json:"labels,omitempty"`
}

type bootstrapBoundaryFixture struct {
	bytes           []byte
	systems         []bootstrapBoundaryResource
	byID            map[string]bootstrapBoundaryResource
	commanderPoolID string
	externalPoolID  string
}

// TestCIRunnersBootstrapActivationBoundary proves the real ci-runners
// ConfigBundle can be imported into an already bootstrapped disposable local
// control plane while every generated System remains pending until exact
// approval evidence. The only mutations are against the test-local Valkey
// instance; this is not a production import, deployment, host activation, or
// cutover. The server runs its explicit first-boot writer against the same
// disposable Valkey; no direct test-harness entity seeding is involved.
func TestCIRunnersBootstrapActivationBoundary(t *testing.T) {
	fixture := loadBootstrapBoundaryFixture(t)
	valkeyAddr := startValkey(t)
	jwks, key, _ := startJWKS(t)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control,node", map[string]string{"CHEF_BOOTSTRAP_WRITE": "true"})
	operator := controlToken(t, key, jwks.URL, "control:read control:write")
	approver := controlToken(t, key, jwks.URL, "control:read control:write control:approve")

	importBootstrapBoundaryBundle(t, base, operator, fixture)
	target := bootstrapBoundaryTargetSystem(t, fixture)
	enrollAndBindBootstrapBoundaryNode(t, base, operator, approver, key, jwks.URL, target)
	approveBootstrapBoundarySystem(t, base, operator, approver, target)
	assertBootstrapBoundaryActivationIsolated(t, base, operator, fixture, target)
}

func loadBootstrapBoundaryFixture(t *testing.T) bootstrapBoundaryFixture {
	t.Helper()
	bundleBytes, err := os.ReadFile("../testdata/ci-runners-config-bundle.json")
	if err != nil {
		t.Fatal(err)
	}
	var bundle struct {
		Resources []bootstrapBoundaryResource `json:"resources"`
	}
	if err := json.Unmarshal(bundleBytes, &bundle); err != nil {
		t.Fatal(err)
	}
	fixture := bootstrapBoundaryFixture{bytes: bundleBytes, byID: make(map[string]bootstrapBoundaryResource)}
	poolNames := make(map[string]string)
	for _, resource := range bundle.Resources {
		if strings.HasPrefix(resource.ID, "polp_") {
			poolNames[resource.ID] = resource.Name
			switch resource.Name {
			case "oci_arc_commander":
				fixture.commanderPoolID = resource.ID
			case "external":
				fixture.externalPoolID = resource.ID
			}
		}
		if strings.HasPrefix(resource.ID, "sys_") {
			fixture.systems = append(fixture.systems, resource)
			fixture.byID[resource.ID] = resource
		}
	}
	if len(fixture.systems) != 4 {
		t.Fatalf("real ci-runners bundle systems = %d, want 4", len(fixture.systems))
	}
	if fixture.commanderPoolID == "" || fixture.externalPoolID == "" {
		t.Fatalf("bundle lacks commander/external pool evidence: commander=%q external=%q", fixture.commanderPoolID, fixture.externalPoolID)
	}
	for _, system := range fixture.systems {
		if system.Status != "pending" {
			t.Fatalf("fixture system %s status=%q, want pending", system.ID, system.Status)
		}
		if poolNames[system.PoolID] == "oci_arc_commander" || poolNames[system.PoolID] == "external" {
			t.Fatalf("fixture system %s silently materialized quarantined lane pool %s", system.ID, poolNames[system.PoolID])
		}
		if strings.EqualFold(system.TrustPolicy, "trusted") {
			t.Fatalf("fixture system %s silently uses trusted policy", system.ID)
		}
		if slices.Contains(system.Labels, "vault-docker-ci") {
			t.Fatalf("fixture system %s silently materialized docker lane", system.ID)
		}
	}
	return fixture
}

func importBootstrapBoundaryBundle(t *testing.T, base, operator string, fixture bootstrapBoundaryFixture) {
	t.Helper()
	beforeIDs, beforeStatuses := listBootstrapBoundarySystems(t, base, operator)
	configHeaders := http.Header{"If-Match": {`"rev-1"`}}
	status, body, _ := request(t, http.MethodPut, base+"/v1/control/config/import?dry_run=true", operator, string(fixture.bytes), configHeaders)
	if status != http.StatusAccepted {
		t.Fatalf("dry-run import status=%d body=%s", status, body)
	}
	afterDryIDs, afterDryStatuses := listBootstrapBoundarySystems(t, base, operator)
	if !slices.Equal(afterDryIDs, beforeIDs) || !slices.Equal(afterDryStatuses, beforeStatuses) {
		t.Fatalf("dry-run import mutated systems: before=%v/%v after=%v/%v", beforeIDs, beforeStatuses, afterDryIDs, afterDryStatuses)
	}

	status, body, _ = request(t, http.MethodPut, base+"/v1/control/config/import", operator, string(fixture.bytes), configHeaders)
	if status != http.StatusAccepted {
		t.Fatalf("live local import status=%d body=%s", status, body)
	}
	afterImportIDs, afterImportStatuses := listBootstrapBoundarySystems(t, base, operator)
	seenImported := 0
	for i, id := range afterImportIDs {
		if _, ok := fixture.byID[id]; !ok {
			continue
		}
		seenImported++
		if afterImportStatuses[i] != "pending" {
			t.Fatalf("imported system %s status=%q immediately after import, want pending", id, afterImportStatuses[i])
		}
	}
	if seenImported != len(fixture.systems) {
		t.Fatalf("imported systems visible=%d want=%d all_ids=%v", seenImported, len(fixture.systems), afterImportIDs)
	}
}

func bootstrapBoundaryTargetSystem(t *testing.T, fixture bootstrapBoundaryFixture) bootstrapBoundaryResource {
	t.Helper()
	for _, system := range fixture.systems {
		if slices.Contains(system.Labels, "chefgroep-ci-oci") {
			return system
		}
	}
	t.Fatal("real bundle lacks the generic OCI node System")
	return bootstrapBoundaryResource{}
}

func enrollAndBindBootstrapBoundaryNode(t *testing.T, base, operator, approver string, key ed25519.PrivateKey, issuer string, target bootstrapBoundaryResource) {
	t.Helper()
	nodeToken := harness.ScopedToken(t, key, issuer, target.ID, "")
	enrollPayload := `{"capabilities":["linux","oci_arc_partial_pod"],"resources":{"cpu_millis":4000,"memory_bytes":17179869184,"disk_bytes":34359738368}}`
	status, body, _ := request(t, http.MethodPost, base+"/v1/node/enroll", nodeToken, enrollPayload, http.Header{"Idempotency-Key": {"bootstrap-boundary-enroll"}})
	if status != http.StatusAccepted {
		t.Fatalf("node enrollment status=%d body=%s", status, body)
	}
	var enrollment struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &enrollment); err != nil || enrollment.ID == "" {
		t.Fatalf("decode enrollment id=%q err=%v body=%s", enrollment.ID, err, body)
	}

	registrationURL := base + "/v1/control/registrations/" + enrollment.ID + "/approve"
	bindingPayload := fmt.Sprintf(`{"system_id":%q,"system_revision":1}`, target.ID)
	exactRegistrationHeaders := http.Header{"Idempotency-Key": {"bootstrap-boundary-registration"}, "If-Match": {`"rev-1"`}}
	status, body, _ = request(t, http.MethodPost, registrationURL, operator, bindingPayload, exactRegistrationHeaders)
	if status != http.StatusForbidden {
		t.Fatalf("registration approval with write scope status=%d body=%s, want 403", status, body)
	}
	missingPreconditionHeaders := http.Header{"Idempotency-Key": {"bootstrap-boundary-registration-missing-precondition"}}
	status, body, _ = request(t, http.MethodPost, registrationURL, approver, bindingPayload, missingPreconditionHeaders)
	if status != http.StatusPreconditionRequired {
		t.Fatalf("registration approval without If-Match status=%d body=%s, want 428", status, body)
	}
	status, body, _ = request(t, http.MethodPost, registrationURL, approver, bindingPayload, exactRegistrationHeaders)
	if status != http.StatusAccepted {
		t.Fatalf("exact registration binding status=%d body=%s", status, body)
	}
	assertBootstrapBoundaryEnrollmentApproved(t, base, nodeToken, enrollment.ID, target.ID)
	if got := readBootstrapBoundarySystem(t, base, operator, target.ID).Status; got != "pending" {
		t.Fatalf("registration binding activated system %s to %q", target.ID, got)
	}
}

func approveBootstrapBoundarySystem(t *testing.T, base, operator, approver string, target bootstrapBoundaryResource) {
	t.Helper()
	systemURL := base + "/v1/control/systems/" + target.ID + "/approve"
	systemHeaders := http.Header{"Idempotency-Key": {"bootstrap-boundary-system"}, "If-Match": {`"rev-1"`}}
	status, body, _ := request(t, http.MethodPost, systemURL, operator, "", systemHeaders)
	if status != http.StatusForbidden {
		t.Fatalf("system approval with write scope status=%d body=%s, want 403", status, body)
	}
	status, body, _ = request(t, http.MethodPost, systemURL, approver, "", http.Header{"Idempotency-Key": {"bootstrap-boundary-system-missing-precondition"}})
	if status != http.StatusPreconditionRequired {
		t.Fatalf("system approval without If-Match status=%d body=%s, want 428", status, body)
	}
	staleHeaders := http.Header{"Idempotency-Key": {"bootstrap-boundary-system-stale"}, "If-Match": {`"rev-99"`}}
	status, body, _ = request(t, http.MethodPost, systemURL, approver, "", staleHeaders)
	if status != http.StatusPreconditionFailed {
		t.Fatalf("system approval with stale If-Match status=%d body=%s, want 412", status, body)
	}
	if got := readBootstrapBoundarySystem(t, base, operator, target.ID).Status; got != "pending" {
		t.Fatalf("negative approval evidence mutated system %s to %q", target.ID, got)
	}
	status, body, _ = request(t, http.MethodPost, systemURL, approver, "", systemHeaders)
	if status != http.StatusAccepted {
		t.Fatalf("exact system approval status=%d body=%s", status, body)
	}
	if got := readBootstrapBoundarySystem(t, base, operator, target.ID).Status; got != "online" {
		t.Fatalf("exactly approved system %s status=%q, want online", target.ID, got)
	}
}

func assertBootstrapBoundaryActivationIsolated(t *testing.T, base, operator string, fixture bootstrapBoundaryFixture, target bootstrapBoundaryResource) {
	t.Helper()
	finalIDs, finalStatuses := listBootstrapBoundarySystems(t, base, operator)
	online := 0
	for i, id := range finalIDs {
		if finalStatuses[i] == "online" {
			online++
			if id != target.ID {
				t.Errorf("system %s became online without exact approval evidence", id)
			}
		}
		system, ok := fixture.byID[id]
		if ok && id != target.ID && finalStatuses[i] != "pending" {
			t.Errorf("non-approved imported system %s status=%q", id, finalStatuses[i])
		}
		if ok && (system.PoolID == fixture.commanderPoolID || system.PoolID == fixture.externalPoolID) {
			t.Errorf("quarantined commander/external system %s materialized", id)
		}
	}
	if online != 1 {
		t.Fatalf("online systems=%d want exactly the explicitly approved target", online)
	}
}

func assertBootstrapBoundaryEnrollmentApproved(t *testing.T, base, nodeToken, enrollmentID, systemID string) {
	t.Helper()
	status, body, _ := request(t, http.MethodGet, base+"/v1/node/enroll/"+enrollmentID+"/status", nodeToken, "", nil)
	if status != http.StatusOK {
		t.Fatalf("read enrollment status=%d body=%s", status, body)
	}
	var enrollmentStatus struct {
		Status   string  `json:"status"`
		SystemID *string `json:"system_id"`
	}
	if err := json.Unmarshal(body, &enrollmentStatus); err != nil {
		t.Fatal(err)
	}
	if enrollmentStatus.Status != "approved" || enrollmentStatus.SystemID == nil || *enrollmentStatus.SystemID != systemID {
		t.Fatalf("approved registration binding evidence=%+v want approved system_id=%s", enrollmentStatus, systemID)
	}
}

func listBootstrapBoundarySystems(t *testing.T, base, bearer string) ([]string, []string) {
	t.Helper()
	status, body, _ := request(t, http.MethodGet, base+"/v1/control/systems", bearer, "", nil)
	if status != http.StatusOK {
		t.Fatalf("list systems status=%d body=%s", status, body)
	}
	var page struct {
		Items []bootstrapBoundaryResource `json:"items"`
	}
	if err := json.Unmarshal(body, &page); err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, len(page.Items))
	statuses := make([]string, 0, len(page.Items))
	for _, system := range page.Items {
		ids = append(ids, system.ID)
		statuses = append(statuses, system.Status)
	}
	return ids, statuses
}

func readBootstrapBoundarySystem(t *testing.T, base, bearer, id string) bootstrapBoundaryResource {
	t.Helper()
	status, body, _ := request(t, http.MethodGet, base+"/v1/control/systems/"+id, bearer, "", nil)
	if status != http.StatusOK {
		t.Fatalf("read system %s status=%d body=%s", id, status, body)
	}
	var system bootstrapBoundaryResource
	if err := json.Unmarshal(body, &system); err != nil {
		t.Fatal(err)
	}
	return system
}
