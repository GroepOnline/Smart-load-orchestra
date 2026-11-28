package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestControlPlaneConfigDecodesCanonicalILBKeys(t *testing.T) {
	cfg, err := loadControlPlaneFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ILB.PSILimits.CPUAvg10MicroPct != 50000000 || cfg.ILB.PSILimits.MaxAgeMs != 30000 {
		t.Fatalf("psi limits decoded as %+v", cfg.ILB.PSILimits)
	}
	if cfg.MutationJournalTTLMS <= 0 || cfg.MutationJournalIntervalMS <= 0 || cfg.MutationJournalBatchSize <= 0 {
		t.Fatalf("mutation journal maintenance decoded as %+v", cfg)
	}
	policy := controlILBPolicy(cfg)
	if err := policy.Validate(); err != nil {
		t.Fatal(err)
	}
	if policy.PSILimits.CPUAvg10 != cfg.ILB.PSILimits.CPUAvg10MicroPct {
		t.Fatalf("CPUAvg10 mapping = %d", policy.PSILimits.CPUAvg10)
	}
}

func TestControlPlaneConfigRejectsUnknownFieldsAndBadApprovalAction(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "configs", "control-plane.json"))
	if err != nil {
		t.Fatal(err)
	}
	writeVariant := func(mutate func(map[string]any)) string {
		t.Helper()
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		mutate(doc)
		data, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "control-plane.json")
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) { doc["typo"] = true })); err == nil {
		t.Fatal("unknown field accepted")
	}
	if _, err := loadControlPlaneFile(writeVariant(func(doc map[string]any) { doc["approval_required_actions"] = []string{"bad"} })); err == nil {
		t.Fatal("invalid approval action accepted")
	}
}

func TestControlPlaneHandlerMountedAndFailsClosedWithoutToken(t *testing.T) {
	setServingEnv(t)
	client, err := valkeyClient()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	handlers, err := buildPlaneHandlers([]string{"control"}, os.Getenv("CHEF_CONTROL_CONFIG"), os.Getenv("CHEF_SCHEMA_DIR"), client)
	if err != nil {
		t.Fatal(err)
	}
	if handlers.control == nil {
		t.Fatal("control handler is nil")
	}
	if handlers.controlService == nil || handlers.controlMaintenanceInterval <= 0 || handlers.controlMaintenanceBatchSize <= 0 {
		t.Fatalf("control maintenance runtime = %+v", handlers)
	}
	mux := http.NewServeMux()
	if err := mountPlanes(mux, []string{"control"}, handlers); err != nil {
		t.Fatal(err)
	}
	res := httptest.NewRecorder()
	mux.ServeHTTP(res, httptest.NewRequest(http.MethodGet, "/v1/control/pools", nil))
	if res.Code != http.StatusUnauthorized {
		t.Fatalf("missing token status = %d; want 401", res.Code)
	}
	if !strings.Contains(res.Body.String(), "missing_token") {
		t.Fatalf("missing token body = %s", res.Body.String())
	}
}

func TestControlPlaneHandlerServesCapabilitiesThroughIntrospection(t *testing.T) {
	setServingEnv(t)
	introspection := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil || r.Form.Get("token") != "control-token" {
			t.Errorf("bad introspection request: form=%v err=%v", r.Form, err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		exp := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
		_, _ = w.Write([]byte(`{"active":true,"sub":"ops-test","scope":"control:read","aud":"chefgroep-orchestrator","exp":` + exp + `}`))
	}))
	t.Cleanup(introspection.Close)
	t.Setenv("CHEF_AUTH_INTROSPECT_URL", introspection.URL)

	client, err := valkeyClient()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	handlers, err := buildPlaneHandlers([]string{"control"}, os.Getenv("CHEF_CONTROL_CONFIG"), os.Getenv("CHEF_SCHEMA_DIR"), client)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	if err := mountPlanes(mux, []string{"control"}, handlers); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/v1/control/meta/capabilities", nil)
	req.Header.Set("Authorization", "Bearer control-token")
	res := httptest.NewRecorder()
	mux.ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("capabilities status = %d body=%s; want 200", res.Code, res.Body.String())
	}
	for _, fragment := range []string{`"schema_count":20`, `"planes":["control"]`} {
		if !strings.Contains(res.Body.String(), fragment) {
			t.Fatalf("capabilities body %s missing %s", res.Body.String(), fragment)
		}
	}
}
