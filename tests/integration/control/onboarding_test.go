//go:build integration

package control

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

func TestOnboardingStatusAndAtomicCIRepositoryValkey(t *testing.T) {
	valkeyAddr := startValkey(t)
	jwks, key, _ := startJWKS(t)
	base := harness.StartControlPlanesWithEnv(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", "", "control", map[string]string{
		"CHEF_BOOTSTRAP_WRITE": "true",
	})
	operator := controlToken(t, key, jwks.URL, "control:read control:write")

	// 1. GET /v1/control/onboarding/status returns rev-1 and bootstrapped defaults.
	code, body, hdr := request(t, http.MethodGet, base+"/v1/control/onboarding/status", operator, "", nil)
	if code != http.StatusOK {
		t.Fatalf("GET onboarding/status code=%d body=%s", code, body)
	}
	if hdr.Get("ETag") != `"rev-1"` {
		t.Fatalf("expected ETag=\"rev-1\", got %q", hdr.Get("ETag"))
	}
	var st struct {
		Bootstrapped     bool     `json:"bootstrapped"`
		ConfigRevision   int64    `json:"config_revision"`
		ETag             string   `json:"etag"`
		DefaultPoolID    string   `json:"default_pool_id"`
		DefaultProfileID string   `json:"default_profile_id"`
		SourceCount      int64    `json:"source_count"`
		ReadinessHints   []string `json:"readiness_hints"`
	}
	if err := json.Unmarshal([]byte(body), &st); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	if !st.Bootstrapped || st.ConfigRevision != 1 || st.DefaultPoolID == "" || st.DefaultProfileID == "" || st.SourceCount != 0 {
		t.Fatalf("unexpected initial onboarding status: %+v", st)
	}

	reqBody := `{"repository":"GroepOnline/onboard-it","labels":["self-hosted","linux"],"pool":"oci_arc_generic"}`

	// 2. Enforce If-Match (428 missing, 412 stale) and Idempotency-Key (400 missing).
	if code, body, _ := request(t, http.MethodPost, base+"/v1/control/onboarding/ci-repository", operator, reqBody, http.Header{
		"Idempotency-Key": {"it-no-ifmatch"},
	}); code != http.StatusPreconditionRequired {
		t.Fatalf("missing If-Match code=%d want 428 body=%s", code, body)
	}
	if code, body, _ := request(t, http.MethodPost, base+"/v1/control/onboarding/ci-repository", operator, reqBody, http.Header{
		"If-Match":        {`"rev-99"`},
		"Idempotency-Key": {"it-stale"},
	}); code != http.StatusPreconditionFailed {
		t.Fatalf("stale If-Match code=%d want 412 body=%s", code, body)
	}
	if code, body, _ := request(t, http.MethodPost, base+"/v1/control/onboarding/ci-repository", operator, reqBody, http.Header{
		"If-Match": {`"rev-1"`},
	}); code != http.StatusBadRequest {
		t.Fatalf("missing Idempotency-Key code=%d want 400 body=%s", code, body)
	}

	// 3. Atomic live onboarding persists SecretRef, Source, and Rule in Valkey.
	liveHeaders := http.Header{
		"If-Match":        {`"rev-1"`},
		"Idempotency-Key": {"it-live-onboard-1"},
	}
	code, body, hdr = request(t, http.MethodPost, base+"/v1/control/onboarding/ci-repository", operator, reqBody, liveHeaders)
	if code != http.StatusCreated {
		t.Fatalf("POST onboarding/ci-repository code=%d want 201 body=%s", code, body)
	}
	if hdr.Get("ETag") != `"rev-2"` {
		t.Fatalf("expected ETag=\"rev-2\", got %q", hdr.Get("ETag"))
	}
	var res struct {
		SourceID       string `json:"source_id"`
		SecretRefID    string `json:"secret_ref_id"`
		RuleID         string `json:"rule_id"`
		ConfigRevision int64  `json:"config_revision"`
		ETag           string `json:"etag"`
	}
	if err := json.Unmarshal([]byte(body), &res); err != nil {
		t.Fatalf("decode onboard response: %v", err)
	}
	if res.SourceID == "" || res.SecretRefID == "" || res.RuleID == "" || res.ConfigRevision != 2 {
		t.Fatalf("unexpected onboard response: %+v", res)
	}

	// Verify persisted entities exist via standard Control Plane GET endpoints.
	if code, body, _ := request(t, http.MethodGet, base+"/v1/control/sources/"+res.SourceID, operator, "", nil); code != http.StatusOK {
		t.Fatalf("GET created source %s code=%d body=%s", res.SourceID, code, body)
	}
	if code, body, _ := request(t, http.MethodGet, base+"/v1/control/rules/"+res.RuleID, operator, "", nil); code != http.StatusOK {
		t.Fatalf("GET created rule %s code=%d body=%s", res.RuleID, code, body)
	}

	// 4. Idempotent replay returns identical entity IDs.
	code, body, _ = request(t, http.MethodPost, base+"/v1/control/onboarding/ci-repository", operator, reqBody, liveHeaders)
	if code != http.StatusCreated {
		t.Fatalf("replay POST onboarding/ci-repository code=%d want 201 body=%s", code, body)
	}
	var replay struct {
		SourceID string `json:"source_id"`
		RuleID   string `json:"rule_id"`
	}
	if err := json.Unmarshal([]byte(body), &replay); err != nil {
		t.Fatalf("decode replay response: %v", err)
	}
	if replay.SourceID != res.SourceID || replay.RuleID != res.RuleID {
		t.Fatalf("replay mismatch: got %+v, want source=%s rule=%s", replay, res.SourceID, res.RuleID)
	}

	// 5. GET /v1/control/onboarding/status now reports rev-2 and source_count=1.
	code, body, _ = request(t, http.MethodGet, base+"/v1/control/onboarding/status", operator, "", nil)
	if code != http.StatusOK {
		t.Fatalf("GET onboarding/status after onboard code=%d body=%s", code, body)
	}
	if err := json.Unmarshal([]byte(body), &st); err != nil {
		t.Fatalf("decode post-onboard status: %v", err)
	}
	if st.ConfigRevision != 2 || st.SourceCount != 1 {
		t.Fatalf("expected rev=2 source_count=1, got %+v", st)
	}
}
