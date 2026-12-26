package control

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRetryJobHTTPBodyDecodingAndStrictUnknownFieldRejection(t *testing.T) {
	stub := &customStubService{}
	handler := NewStrictHTTPHandler(&Transport{CustomTransport: NewCustomTransport(stub, 20)})

	const path = "/v1/control/jobs/job_01KE5Q8600YP1F1M7WM20HANKA/retry"

	// 1. Missing / empty body succeeds (backward compatibility).
	for _, tc := range []struct {
		name string
		body string
	}{
		{"empty_body", ""},
		{"whitespace_body", "   \n\t  "},
		{"empty_object", "{}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stub.lastRetryOverrides = retryJobOverridesFromRequest(nil)
			req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(tc.body))
			req.Header.Set("Idempotency-Key", "k-"+tc.name)
			if tc.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusCreated {
				t.Fatalf("status=%d body=%s; want 201", rec.Code, rec.Body.String())
			}
			if stub.lastRetryOverrides.PoolID != nil || stub.lastRetryOverrides.ProfileID != nil ||
				stub.lastRetryOverrides.Priority != nil || stub.lastRetryOverrides.ResourcesOverride != nil ||
				stub.lastRetryOverrides.BudgetID != nil {
				t.Fatalf("expected empty overrides, got %+v", stub.lastRetryOverrides)
			}
		})
	}

	// 2. Valid override JSON body decodes all fields cleanly.
	t.Run("full_overrides", func(t *testing.T) {
		body := `{
			"pool_id": "polp_01KE5Q8600YP1F1M7WM20HANKZ",
			"profile_id": "prf_01KE5Q8600YP1F1M7WM20HANKZ",
			"priority": 42,
			"budget_id": "bud_01KE5Q8600YP1F1M7WM20HANKZ",
			"resources_override": {
				"cpu_millis": 4000,
				"memory_bytes": 8589934592,
				"disk_bytes": 1073741824
			}
		}`
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Idempotency-Key", "k-full")
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("status=%d body=%s; want 201", rec.Code, rec.Body.String())
		}
		got := stub.lastRetryOverrides
		if got.PoolID == nil || *got.PoolID != "polp_01KE5Q8600YP1F1M7WM20HANKZ" ||
			got.ProfileID == nil || *got.ProfileID != "prf_01KE5Q8600YP1F1M7WM20HANKZ" ||
			got.Priority == nil || *got.Priority != 42 ||
			got.BudgetID == nil || *got.BudgetID != "bud_01KE5Q8600YP1F1M7WM20HANKZ" ||
			got.ResourcesOverride == nil ||
			got.ResourcesOverride.CPUMillis == nil || *got.ResourcesOverride.CPUMillis != 4000 ||
			got.ResourcesOverride.MemoryBytes == nil || *got.ResourcesOverride.MemoryBytes != 8589934592 ||
			got.ResourcesOverride.DiskBytes == nil || *got.ResourcesOverride.DiskBytes != 1073741824 {
			t.Fatalf("decoded overrides=%+v", got)
		}
	})

	// 3. Unknown fields, non-objects, and trailing JSON fail closed with HTTP 400.
	for _, tc := range []struct {
		name string
		body string
	}{
		{"unknown_top_level_field", `{"pool_id":"polp_01KE5Q8600YP1F1M7WM20HANKZ","bogus":true}`},
		{"unknown_nested_resource_field", `{"resources_override":{"cpu_millis":1000,"gpu":1}}`},
		{"immutable_tenant_id_rejected", `{"tenant_id":"other"}`},
		{"null_body", `null`},
		{"array_body", `[]`},
		{"trailing_json_value", `{}{"priority":1}`},
		{"malformed_json", `{"priority":`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(tc.body))
			req.Header.Set("Idempotency-Key", "k-bad-"+tc.name)
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s: status=%d body=%s; want 400", tc.name, rec.Code, rec.Body.String())
			}
		})
	}
}
