package cliapp

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/execcmd"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestParseServiceAndOutputInputFlags(t *testing.T) {
	img := "redis@sha256:0000000000000000000000000000000000000000000000000000000000000001"
	svc, err := execcmd.ParseServiceFlag("redis=" + img + ",port=6379,tcp_port=6379,cpu=250,memory=134217728")
	if err != nil {
		t.Fatalf("ParseServiceFlag shorthand: %v", err)
	}
	if svc.Name != "redis" || svc.Image != img || len(svc.Ports) != 1 || svc.Ports[0] != 6379 {
		t.Fatalf("unexpected service: %+v", svc)
	}
	if svc.Readiness == nil || svc.Readiness.TCPPort != 6379 {
		t.Fatalf("unexpected readiness: %+v", svc.Readiness)
	}
	if svc.Resources == nil || svc.Resources.CPUMillis != 250 || svc.Resources.MemoryBytes != 134217728 {
		t.Fatalf("unexpected resources: %+v", svc.Resources)
	}

	jsonSvc, err := execcmd.ParseServiceFlag(`{"name":"pg","image":"` + img + `","ports":[5432]}`)
	if err != nil || jsonSvc.Name != "pg" || len(jsonSvc.Ports) != 1 || jsonSvc.Ports[0] != 5432 {
		t.Fatalf("ParseServiceFlag JSON = (%+v, %v)", jsonSvc, err)
	}

	for _, bad := range []string{"", "noequals", "a=", "=img", "a=img,unknown=1", "a=img,port=99999", "a=img,cpu=-1", `{"name":"only"}`} {
		if _, err := execcmd.ParseServiceFlag(bad); err == nil {
			t.Fatalf("ParseServiceFlag(%q) succeeded, want error", bad)
		}
	}

	upJob := "job_01J00000000000000000000001"
	binding, err := execcmd.ParseOutputInputFlag(upJob + ":sha=BUILD_SHA@build:required")
	if err != nil {
		t.Fatalf("ParseOutputInputFlag: %v", err)
	}
	if binding.JobID != upJob || binding.Input.Key != "sha" || binding.Input.Env != "BUILD_SHA" || binding.Input.NeedsJobID != "build" || !binding.Input.Required {
		t.Fatalf("unexpected binding: %+v", binding)
	}
	for _, bad := range []string{"", "bad-id:key", upJob + ":", upJob + ":k=:required", upJob + ":k@:required", upJob + ":k:bogus"} {
		if _, err := execcmd.ParseOutputInputFlag(bad); err == nil {
			t.Fatalf("ParseOutputInputFlag(%q) succeeded, want error", bad)
		}
	}
}

func TestJobCreateAndTemplateWithSidecarAndOutputFlags(t *testing.T) {
	isolateEnv(t)
	up1 := "job_01J00000000000000000000001"
	up2 := "job_01J00000000000000000000002"
	img := "redis@sha256:0000000000000000000000000000000000000000000000000000000000000001"

	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/control/jobs":
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &gotBody)
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"id":"job_01J00000000000000000000009","state":"queued"}`)
		case "/v1/control/whoami":
			_, _ = io.WriteString(w, `{"subject":"tenant-demo"}`)
		case "/v1/control/pools":
			_, _ = io.WriteString(w, `{"items":[{"id":"polp_01J00000000000000000000001"}]}`)
		case "/v1/control/profiles":
			_, _ = io.WriteString(w, `{"items":[{"id":"prf_01J00000000000000000000001"}]}`)
		case "/v1/control/sources":
			_, _ = io.WriteString(w, `{"items":[{"id":"src_01J00000000000000000000001","trust_tier":"trusted"}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	var stdout, stderr bytes.Buffer
	err := run([]string{
		"job", "create",
		"--endpoint", srv.URL,
		"--tenant-id", "t1",
		"--pool-id", "polp_01J00000000000000000000001",
		"--source-id", "src_01J00000000000000000000001",
		"--profile-id", "prf_01J00000000000000000000001",
		"--idempotency-key", "exec-flags-1",
		"--depends-on", up1 + ":allow_failure",
		"--service-ref", "postgres",
		"--service", "redis=" + img + ",port=6379",
		"--output-input", up1 + ":sha=BUILD_SHA:required",
		"--output-input", up2 + ":version@release",
	}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("job create err=%v stderr=%s", err, stderr.String())
	}

	rawRefs, _ := json.Marshal(gotBody["service_refs"])
	var refs []string
	_ = json.Unmarshal(rawRefs, &refs)
	if len(refs) != 1 || refs[0] != "postgres" {
		t.Fatalf("service_refs = %v, want [postgres]", refs)
	}

	rawSvcs, _ := json.Marshal(gotBody["services"])
	var svcs []domain.ServiceContainer
	_ = json.Unmarshal(rawSvcs, &svcs)
	if len(svcs) != 1 || svcs[0].Name != "redis" || len(svcs[0].Ports) != 1 || svcs[0].Ports[0] != 6379 {
		t.Fatalf("services = %+v", svcs)
	}

	rawDeps, _ := json.Marshal(gotBody["depends_on"])
	var deps []domain.JobDependency
	_ = json.Unmarshal(rawDeps, &deps)
	if len(deps) != 2 || !deps[0].AllowFailure || len(deps[0].OutputInputs) != 1 || deps[0].OutputInputs[0].Env != "BUILD_SHA" || !deps[0].OutputInputs[0].Required {
		t.Fatalf("deps[0] = %+v", deps)
	}
	if deps[1].JobID != up2 || len(deps[1].OutputInputs) != 1 || deps[1].OutputInputs[0].NeedsJobID != "release" {
		t.Fatalf("deps[1] = %+v", deps)
	}

	// Verify job template supports the same flags.
	stdout.Reset()
	stderr.Reset()
	err = run([]string{
		"job", "template",
		"--endpoint", srv.URL,
		"--service-ref", "postgres",
		"--service", "redis=" + img + ",port=6379",
		"--output-input", up1 + ":sha=BUILD_SHA:required",
	}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("job template err=%v stderr=%s", err, stderr.String())
	}
	for _, want := range []string{`"service_refs"`, `"postgres"`, `"services"`, `"redis"`, `"output_inputs"`, `"BUILD_SHA"`} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("job template output missing %q:\n%s", want, stdout.String())
		}
	}
}

func TestJobAttemptsTableRendersCacheTelemetryAndOutputs(t *testing.T) {
	isolateEnv(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"items":[{"id":"att_01","state":"succeeded","outcome_class":"success","system_id":"sys_01","cache_telemetry":{"hits":12,"misses":3,"remote_hits":8,"remote_misses":1,"remote_download_bytes":2048,"remote_upload_bytes":512,"remote_latency_ms":42},"outputs":{"image_tag":"v1.2.3","sha":"abcdef123456"}}],"next_cursor":"att_01"}`)
	}))
	defer srv.Close()

	out, _, err := runCLI(t, []string{"job", "attempts", "job_01", "--endpoint", srv.URL}, "")
	if err != nil {
		t.Fatalf("job attempts table: %v", err)
	}
	for _, want := range []string{
		"ID", "STATE", "OUTCOME", "SYSTEM", "CACHE", "OUTPUTS",
		"att_01", "succeeded", "success", "sys_01",
		"hit=12 miss=3 rhit=8 rmiss=1 dl=2048B ul=512B lat=42ms",
		"image_tag=v1.2.3,sha=abcdef123456",
		"Next cursor: att_01",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("job attempts table missing %q:\n%s", want, out)
		}
	}

	jsonOut, _, err := runCLI(t, []string{"job", "attempts", "job_01", "--json", "--endpoint", srv.URL}, "")
	if err != nil {
		t.Fatalf("job attempts --json: %v", err)
	}
	if !strings.Contains(jsonOut, `"remote_hits":8`) || !strings.Contains(jsonOut, `"image_tag":"v1.2.3"`) {
		t.Fatalf("job attempts --json unexpected:\n%s", jsonOut)
	}
}
