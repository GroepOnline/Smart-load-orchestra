package cliapp

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestProfileAndCacheStoreCLI(t *testing.T) {
	isolateEnv(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/control/profiles":
			_, _ = io.WriteString(w, `{"items":[{"id":"prf_01","cache_policy":"read_write","cache_store_id":"csh_01","timeout_sec":600,"service_templates":{"pg":{"image":"postgres@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","ports":[5432],"resources":{"cpu_millis":500,"memory_bytes":536870912}}}}]}`)
		case "/v1/control/cache-stores":
			_, _ = io.WriteString(w, `{"items":[{"id":"csh_01","endpoint":"https://r2.example.com","bucket":"cas","secret_ref":"sec_01","presign_ttl_sec":300,"namespace_policy":{"trusted":"t","untrusted":"u"}}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	out, _, err := runCLI(t, []string{"profile", "list", "--endpoint", srv.URL}, "")
	if err != nil {
		t.Fatalf("profile list: %v", err)
	}
	if !strings.Contains(out, "csh_01") || !strings.Contains(out, "pg") {
		t.Fatalf("unexpected profile list output:\n%s", out)
	}

	out, _, err = runCLI(t, []string{"cache-store", "list", "--endpoint", srv.URL}, "")
	if err != nil {
		t.Fatalf("cache-store list: %v", err)
	}
	if !strings.Contains(out, "csh_01") || !strings.Contains(out, "cas") {
		t.Fatalf("unexpected cache-store list output:\n%s", out)
	}
}

func TestJobCreateAndTemplateWithSidecarsAndOutputInputs(t *testing.T) {
	isolateEnv(t)
	upJob := "job_01J00000000000000000000001"
	img := "postgres@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	var gotQuery string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/control/jobs":
			gotQuery = r.URL.RawQuery
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &gotBody)
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `{"dry_run":true,"valid":true}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	_, _, err := runCLI(t, []string{
		"job", "create",
		"--endpoint", srv.URL,
		"--tenant-id", "t1",
		"--pool-id", "polp_01J00000000000000000000001",
		"--source-id", "src_01J00000000000000000000001",
		"--profile-id", "prf_01J00000000000000000000001",
		"--service-ref", "postgres",
		"--service", "redis=" + img + ",port=6379",
		"--output-input", upJob + ":image_digest=IMG_DIGEST:required",
		"--dry-run",
	}, "")
	if err != nil {
		t.Fatalf("job create --dry-run: %v", err)
	}
	if !strings.Contains(gotQuery, "dry_run=true") {
		t.Fatalf("expected dry_run=true query, got %q", gotQuery)
	}
	rawJSON, _ := json.Marshal(gotBody)
	var job struct {
		ServiceRefs []string                  `json:"service_refs"`
		Services    []domain.ServiceContainer `json:"services"`
		DependsOn   []domain.JobDependency    `json:"depends_on"`
	}
	if err := json.Unmarshal(rawJSON, &job); err != nil {
		t.Fatalf("unmarshal sent job: %v", err)
	}
	if len(job.ServiceRefs) != 1 || job.ServiceRefs[0] != "postgres" {
		t.Fatalf("service_refs = %v", job.ServiceRefs)
	}
	if len(job.Services) != 1 || job.Services[0].Name != "redis" || len(job.Services[0].Ports) != 1 || job.Services[0].Ports[0] != 6379 {
		t.Fatalf("services = %+v", job.Services)
	}
	if len(job.DependsOn) != 1 || job.DependsOn[0].JobID != upJob || len(job.DependsOn[0].OutputInputs) != 1 || job.DependsOn[0].OutputInputs[0].Env != "IMG_DIGEST" {
		t.Fatalf("depends_on = %+v", job.DependsOn)
	}
}

func TestJobAttemptsTableAndOverviewCacheWarmth(t *testing.T) {
	isolateEnv(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/telemetry/jobs/job_01/attempts":
			_, _ = io.WriteString(w, `{"items":[{"id":"att_01","state":"succeeded","measured_duration_ms":1200,"cache_telemetry":{"hits":9,"misses":1,"remote_hits":0,"remote_misses":0,"remote_latency_ms":15},"outputs":{"tag":"v1"}}]}`)
		case "/v1/telemetry/overview":
			_, _ = io.WriteString(w, `{"snapshot_cursor":"1700000000000","systems":3,"queued_jobs":2,"awaiting_approval_jobs":1,"active_sidecars":4,"cache_telemetry":{"hit_rate":0.85,"hits":17,"misses":3,"remote_hits":0,"remote_misses":0,"remote_download_bytes":2097152,"remote_upload_bytes":524288,"sample_attempts":5}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	out, _, err := runCLI(t, []string{"job", "attempts", "job_01", "--format", "table", "--endpoint", srv.URL}, "")
	if err != nil {
		t.Fatalf("job attempts --format table: %v", err)
	}
	for _, want := range []string{"ID", "STATE", "att_01", "succeeded", "hit=9 miss=1", "lat=15ms", "tag=v1"} {
		if !strings.Contains(out, want) {
			t.Fatalf("job attempts table missing %q:\n%s", want, out)
		}
	}

	ovOut, _, err := runCLI(t, []string{"overview", "--endpoint", srv.URL}, "")
	if err != nil {
		t.Fatalf("overview: %v", err)
	}
	for _, want := range []string{"ACTIVE_SIDECARS", "CACHE_HIT_RATE", "CACHE_DL", "CACHE_UL", "85.0%", "2.0MiB", "512.0KiB", "4"} {
		if !strings.Contains(ovOut, want) {
			t.Fatalf("overview table missing %q:\n%s", want, ovOut)
		}
	}
}
