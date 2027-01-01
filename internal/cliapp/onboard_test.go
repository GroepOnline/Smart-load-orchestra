package cliapp

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCLIHelpIncludesOnboardAndJobCreate(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if err := run([]string{"--help"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("--help failed: %v", err)
	}
	help := stdout.String()
	if !strings.Contains(help, "onboard") {
		t.Fatalf("top-level help missing onboard:\n%s", help)
	}
	if !strings.Contains(help, "List, inspect, create,") {
		t.Fatalf("top-level help missing job create:\n%s", help)
	}
}

func TestJobCreateUseDefaultsResolvesFromOnboardingStatus(t *testing.T) {
	var seenJob map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/onboarding/status":
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("ETag", `"rev-1"`)
			_, _ = w.Write([]byte(`{"bootstrapped":true,"config_revision":1,"etag":"\"rev-1\"","dispatch_mode":"shadow","default_pool_id":"polp_01KE5Q86002G7PT7N53C4F5A0S","default_profile_id":"prf_01KE5Q8600YP1F1M7WM20HANKA","pools":[],"profiles":[],"source_count":0,"system_count":0,"online_system_count":0,"rule_count":1,"readiness_hints":[]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/jobs":
			if err := json.NewDecoder(r.Body).Decode(&seenJob); err != nil {
				t.Fatalf("decode job request: %v", err)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"id":"job_01KE5Q86002G7PT7N53C4F5A0S","state":"queued"}`))
		default:
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer srv.Close()

	t.Setenv(envAuthToken, "test-token")
	var stdout, stderr bytes.Buffer
	if err := run([]string{"job", "create", "--endpoint", srv.URL, "--use-defaults", "--dry-run"}, nil, &stdout, &stderr); err != nil {
		t.Fatalf("job create --use-defaults --dry-run failed: %v (stderr=%s)", err, stderr.String())
	}
	if seenJob["pool_id"] != "polp_01KE5Q86002G7PT7N53C4F5A0S" || seenJob["profile_id"] != "prf_01KE5Q8600YP1F1M7WM20HANKA" {
		t.Fatalf("defaults not resolved: %+v", seenJob)
	}
	if src, _ := seenJob["source_id"].(string); !strings.HasPrefix(src, "src_") {
		t.Fatalf("expected generated src_ id, got %q", src)
	}
	if seenJob["tenant_id"] != "default" {
		t.Fatalf("expected default tenant_id, got %v", seenJob["tenant_id"])
	}
}
