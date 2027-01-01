package cliapp

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func TestJobRetryOverridesFlagsAndDryRun(t *testing.T) {
	isolateEnv(t)
	type captured struct {
		method      string
		path        string
		query       string
		contentType string
		body        string
	}
	var (
		mu  sync.Mutex
		got captured
	)
	lastReq := func() captured {
		mu.Lock()
		defer mu.Unlock()
		return got
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		got = captured{
			method:      r.Method,
			path:        r.URL.Path,
			query:       r.URL.RawQuery,
			contentType: r.Header.Get("Content-Type"),
			body:        string(raw),
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"id":"job_02","state":"queued","retry_of_job_id":"job_01"}`)
	}))
	defer server.Close()

	// No override flags -> nil/empty body and no Content-Type header.
	if _, _, err := runCLI(t, []string{"job", "retry", "job_01", "--endpoint", server.URL}, ""); err != nil {
		t.Fatalf("job retry without overrides: %v", err)
	}
	req := lastReq()
	if req.body != "" || req.contentType != "" {
		t.Fatalf("expected empty body without override flags, got body=%q contentType=%q", req.body, req.contentType)
	}

	// All override flags + --dry-run serialize exact JSON body and query param.
	if _, _, err := runCLI(t, []string{
		"job", "retry", "job_01",
		"--endpoint", server.URL,
		"--dry-run",
		"--pool-id", "polp_01KE5Q8600YP1F1M7WM20HANKZ",
		"--profile-id", "prf_01KE5Q8600YP1F1M7WM20HANKZ",
		"--priority", "25",
		"--cpu-millis", "4000",
		"--memory-bytes", "8589934592",
		"--disk-bytes", "1073741824",
		"--budget-id", "bud_01KE5Q8600YP1F1M7WM20HANKZ",
	}, ""); err != nil {
		t.Fatalf("job retry with all overrides: %v", err)
	}
	req = lastReq()
	if req.method != http.MethodPost || req.path != "/v1/control/jobs/job_01/retry" || req.query != "dry_run=true" {
		t.Fatalf("unexpected retry request: %+v", req)
	}
	if req.contentType != "application/json" {
		t.Fatalf("contentType=%q; want application/json", req.contentType)
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(req.body), &decoded); err != nil {
		t.Fatalf("decode body %q: %v", req.body, err)
	}
	if decoded["pool_id"] != "polp_01KE5Q8600YP1F1M7WM20HANKZ" ||
		decoded["profile_id"] != "prf_01KE5Q8600YP1F1M7WM20HANKZ" ||
		decoded["budget_id"] != "bud_01KE5Q8600YP1F1M7WM20HANKZ" ||
		decoded["priority"] != float64(25) {
		t.Fatalf("decoded=%#v", decoded)
	}
	resMap, ok := decoded["resources_override"].(map[string]any)
	if !ok || resMap["cpu_millis"] != float64(4000) || resMap["memory_bytes"] != float64(8589934592) || resMap["disk_bytes"] != float64(1073741824) {
		t.Fatalf("resources_override=%#v", decoded["resources_override"])
	}

	// Explicit zero values (--priority 0, --disk-bytes 0) are preserved while unset fields are omitted.
	if _, _, err := runCLI(t, []string{
		"job", "--pool-id", "polp_01KE5Q8600YP1F1M7WM20HANKZ", "retry", "job_01",
		"--endpoint", server.URL,
		"--priority", "0",
		"--disk-bytes", "0",
	}, ""); err != nil {
		t.Fatalf("job retry with zero values and leading flag: %v", err)
	}
	req = lastReq()
	decoded = nil
	if err := json.Unmarshal([]byte(req.body), &decoded); err != nil {
		t.Fatalf("decode body %q: %v", req.body, err)
	}
	if _, hasProfile := decoded["profile_id"]; hasProfile {
		t.Fatalf("unset profile_id should be omitted: %#v", decoded)
	}
	if decoded["priority"] != float64(0) {
		t.Fatalf("priority=%#v; want 0", decoded["priority"])
	}
	resMap, ok = decoded["resources_override"].(map[string]any)
	if !ok || resMap["disk_bytes"] != float64(0) {
		t.Fatalf("disk_bytes=%#v; want 0", decoded["resources_override"])
	}
	if _, hasCPU := resMap["cpu_millis"]; hasCPU {
		t.Fatalf("unset cpu_millis should be omitted: %#v", resMap)
	}
}

func TestJobRetryOverrideFlagValidation(t *testing.T) {
	isolateEnv(t)
	noRequestServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected HTTP request during CLI validation: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer noRequestServer.Close()

	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"job", "retry", "job_01", "--pool-id", "   ", "--endpoint", noRequestServer.URL}, "--pool-id must not be empty"},
		{[]string{"job", "retry", "job_01", "--profile-id", "", "--endpoint", noRequestServer.URL}, "--profile-id must not be empty"},
		{[]string{"job", "retry", "job_01", "--budget-id", " ", "--endpoint", noRequestServer.URL}, "--budget-id must not be empty"},
		{[]string{"job", "retry", "job_01", "--cpu-millis", "0", "--endpoint", noRequestServer.URL}, "--cpu-millis must be positive"},
		{[]string{"job", "retry", "job_01", "--cpu-millis", "-100", "--endpoint", noRequestServer.URL}, "--cpu-millis must be positive"},
		{[]string{"job", "retry", "job_01", "--memory-bytes", "0", "--endpoint", noRequestServer.URL}, "--memory-bytes must be positive"},
		{[]string{"job", "retry", "job_01", "--memory-bytes", "-1", "--endpoint", noRequestServer.URL}, "--memory-bytes must be positive"},
		{[]string{"job", "retry", "job_01", "--disk-bytes", "-1", "--endpoint", noRequestServer.URL}, "--disk-bytes must be non-negative"},
	} {
		_, _, err := runCLI(t, tc.args, "")
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v err = %v; want error containing %q", tc.args, err, tc.want)
		}
	}
}
