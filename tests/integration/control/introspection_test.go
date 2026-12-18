//go:build integration

package control

import (
	"encoding/base64"
	"encoding/json"
	"mime"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	controlhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/control"
	"github.com/GroepOnline/Smart-load-orchestra/tests/integration/harness"
)

// startIntrospection serves a controllable RFC 7662 endpoint: a correct form
// POST to /introspect with valid confidential client credentials answers active
// while available, 503 while unavailable, and 401 invalid_client when client
// authentication is missing or invalid.
func startIntrospection(t *testing.T, correctUA, unavailable *atomic.Bool) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/introspect" {
			http.NotFound(w, r)
			return
		}
		if !validIntrospectBasicAuth(r.Header.Get("Authorization"), harness.TestIntrospectClientID, harness.TestIntrospectClientSecret) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid_client"}`))
			return
		}
		if err := r.ParseForm(); err != nil {
			http.Error(w, "bad form", http.StatusBadRequest)
			return
		}
		if r.PostForm.Get("token") == "" {
			http.Error(w, "missing token", http.StatusBadRequest)
			return
		}
		if strings.HasPrefix(r.UserAgent(), "chefgroep-exec-server/") {
			correctUA.Store(true)
		}
		if unavailable.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write([]byte(`{"active":true,"sub":"a25-introspected","scope":"control:read control:write","aud":"chefgroep-orchestrator"}`)); err != nil {
			t.Errorf("write introspection response: %v", err)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func validIntrospectBasicAuth(header, wantID, wantSecret string) bool {
	if !strings.HasPrefix(header, "Basic ") {
		return false
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(header, "Basic "))
	if err != nil {
		return false
	}
	parts := strings.SplitN(string(decoded), ":", 2)
	if len(parts) != 2 {
		return false
	}
	gotID, err1 := url.QueryUnescape(parts[0])
	gotSecret, err2 := url.QueryUnescape(parts[1])
	return err1 == nil && err2 == nil && gotID == wantID && gotSecret == wantSecret
}

// TestControlProcessIntrospectionFailsClosed proves the configured
// introspection lane is authoritative when healthy, that reads fall back to a
// locally valid JWT during an outage, and that mutations fail closed with 503
// without stranding the idempotency key. It is not an auth algorithm matrix or
// governance proof.
func TestControlProcessIntrospectionFailsClosed(t *testing.T) {
	valkeyAddr := startValkey(t)
	jwks, key, _ := startJWKS(t)
	correctUA := &atomic.Bool{}
	unavailable := &atomic.Bool{}
	introspection := startIntrospection(t, correctUA, unavailable)
	base := startControl(t, valkeyAddr, jwks.URL, jwks.URL+"/jwks.json", introspection.URL+"/introspect")
	token := controlToken(t, key, jwks.URL, "control:read control:write")
	whoamiURL := base + "/v1/control/whoami"
	poolsURL := base + "/v1/control/pools"
	const payload = `{"name":"a25-blocked","tiers":[{"tier":1,"placement":"spread"}]}`

	identity := func(t *testing.T, url, bearer string) (int, controlhttp.Identity) {
		t.Helper()
		status, body, _ := request(t, http.MethodGet, url, bearer, "", nil)
		var id controlhttp.Identity
		if status == http.StatusOK {
			if err := json.Unmarshal(body, &id); err != nil {
				t.Fatalf("decode identity: %v", err)
			}
		}
		return status, id
	}

	status, _, _, _ := httpGet(t, base+"/readyz", "")
	if status != http.StatusOK {
		t.Fatalf("GET /readyz status = %d, want 200", status)
	}

	t.Run("healthy introspection is authoritative", func(t *testing.T) {
		status, id := identity(t, whoamiURL, token)
		if status != http.StatusOK {
			t.Fatalf("whoami status = %d, want 200", status)
		}
		if id.Subject != "a25-introspected" {
			t.Fatalf("subject = %q, want introspection-authoritative a25-introspected despite valid JWT a25-operator", id.Subject)
		}
	})

	t.Run("outage falls back to local JWT for reads", func(t *testing.T) {
		correctUA.Store(false)
		unavailable.Store(true)
		status, id := identity(t, whoamiURL, token)
		if status != http.StatusOK {
			t.Fatalf("whoami during outage status = %d, want 200 via local JWT fallback", status)
		}
		if id.Subject != "a25-operator" {
			t.Fatalf("subject = %q, want local JWT subject a25-operator", id.Subject)
		}
		if !correctUA.Load() {
			t.Fatal("introspection endpoint saw no client User-Agent")
		}
	})

	t.Run("mutation fails closed without stranding idempotency", func(t *testing.T) {
		headers := http.Header{}
		headers.Set("Idempotency-Key", "a25-introspection-outage")
		status, body, responseHeaders := request(t, http.MethodPost, poolsURL, token, payload, headers)
		if status != http.StatusServiceUnavailable {
			t.Fatalf("POST during outage status = %d, want 503; body: %s", status, body)
		}
		mt, _, err := mime.ParseMediaType(responseHeaders.Get("Content-Type"))
		if err != nil || mt != "application/problem+json" {
			t.Fatalf("outage content type = %q (parse error %v), want application/problem+json", mt, err)
		}
		var problem controlhttp.Problem
		if err := json.Unmarshal(body, &problem); err != nil {
			t.Fatalf("decode problem: %v", err)
		}
		if problem.Status != 503 {
			t.Fatalf("problem status = %d, want 503", problem.Status)
		}
		if problem.Code == nil || *problem.Code != controlhttp.ProblemCodeIntrospectionUnavailable {
			t.Fatalf("problem code = %v, want introspection_unavailable", problem.Code)
		}
	})

	t.Run("recovery leaves no stranded reservation", func(t *testing.T) {
		unavailable.Store(false)
		status, body, _ := request(t, http.MethodGet, poolsURL, token, "", nil)
		if status != http.StatusOK {
			t.Fatalf("list status = %d, want 200", status)
		}
		var list struct {
			Items []controlhttp.Pool `json:"items"`
		}
		if err := json.Unmarshal(body, &list); err != nil {
			t.Fatalf("decode list: %v", err)
		}
		if len(list.Items) != 0 {
			t.Fatalf("outage mutation stranded %d pools, want 0", len(list.Items))
		}

		headers := http.Header{}
		headers.Set("Idempotency-Key", "a25-introspection-outage")
		status, body, _ = request(t, http.MethodPost, poolsURL, token, payload, headers)
		if status != http.StatusCreated {
			t.Fatalf("retry POST status = %d, want exactly 201 after recovery; body: %s", status, body)
		}

		status, body, _ = request(t, http.MethodGet, poolsURL, token, "", nil)
		if status != http.StatusOK {
			t.Fatalf("final list status = %d, want 200", status)
		}
		if err := json.Unmarshal(body, &list); err != nil {
			t.Fatalf("decode final list: %v", err)
		}
		if len(list.Items) != 1 || list.Items[0].Name != "a25-blocked" {
			t.Fatalf("final list = %+v, want exactly one a25-blocked pool", list.Items)
		}
	})
}
