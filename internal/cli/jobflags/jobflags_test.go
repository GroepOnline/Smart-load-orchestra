package jobflags

import (
	"bytes"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestParseAndMergeServiceFlags(t *testing.T) {
	refs, err := MergeServiceRefs([]string{"redis"}, []string{"postgres"})
	if err != nil || len(refs) != 2 || refs[0] != "redis" || refs[1] != "postgres" {
		t.Fatalf("MergeServiceRefs = (%v, %v)", refs, err)
	}
	if _, err := MergeServiceRefs([]string{"redis"}, []string{"redis"}); err == nil {
		t.Fatal("expected duplicate service-ref error")
	}
	if _, err := ParseServiceRef("bad name"); err == nil {
		t.Fatal("expected whitespace service-ref error")
	}

	img := "postgres@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	svc, err := ParseService("pg=" + img + ",port=5432,env=POSTGRES_DB=app")
	if err != nil {
		t.Fatalf("ParseService shorthand: %v", err)
	}
	if svc.Name != "pg" || svc.Image != img || len(svc.Ports) != 1 || svc.Ports[0] != 5432 || svc.Env["POSTGRES_DB"] != "app" {
		t.Fatalf("unexpected shorthand svc: %+v", svc)
	}

	svcJSON, err := ParseService(`{"name":"cache","image":"` + img + `","ports":[6379]}`)
	if err != nil || svcJSON.Name != "cache" || len(svcJSON.Ports) != 1 {
		t.Fatalf("ParseService JSON = (%+v, %v)", svcJSON, err)
	}
	if _, err := ParseService("bad-format"); err == nil {
		t.Fatal("expected invalid service error")
	}
	if _, err := ParseService("pg=" + img + ",port=99999"); err == nil {
		t.Fatal("expected invalid port error")
	}
}

func TestParseAndApplyOutputInputs(t *testing.T) {
	up1 := "job_01J00000000000000000000001"
	up2 := "job_01J00000000000000000000002"

	deps, err := ApplyOutputInputs(
		[]domain.JobDependency{{JobID: up1}},
		[]string{up1 + ":image_tag=IMAGE_TAG:required", up2 + ":sha=BUILD_SHA"},
	)
	if err != nil {
		t.Fatalf("ApplyOutputInputs: %v", err)
	}
	if len(deps) != 2 {
		t.Fatalf("deps len = %d, want 2", len(deps))
	}
	if len(deps[0].OutputInputs) != 1 || deps[0].OutputInputs[0].Key != "image_tag" || deps[0].OutputInputs[0].Env != "IMAGE_TAG" || !deps[0].OutputInputs[0].Required {
		t.Fatalf("deps[0] = %+v", deps[0])
	}
	if deps[1].JobID != up2 || len(deps[1].OutputInputs) != 1 || deps[1].OutputInputs[0].Env != "BUILD_SHA" || deps[1].OutputInputs[0].Required {
		t.Fatalf("deps[1] = %+v", deps[1])
	}
	for _, bad := range []string{"", "not_a_job:k=V", up1 + ":missing_eq", up1 + ":=ENV"} {
		if _, err := ParseOutputInput(bad); err == nil {
			t.Fatalf("ParseOutputInput(%q) succeeded, want error", bad)
		}
	}
}

func TestWriteAttemptsTable(t *testing.T) {
	raw := `{
		"items": [
			{
				"id": "att_01",
				"state": "succeeded",
				"measured_duration_ms": 2500,
				"cache_telemetry": {
					"hits": 6,
					"misses": 2,
					"remote_hits": 2,
					"remote_misses": 0,
					"remote_download_bytes": 4096,
					"remote_upload_bytes": 1024,
					"remote_latency_ms": 42
				},
				"outputs": {"digest": "sha256:abc", "version": "1.2.3"}
			},
			{
				"id": "att_02",
				"state": "running"
			}
		],
		"next_cursor": "att_02"
	}`
	var out bytes.Buffer
	if err := WriteAttemptsTable(&out, []byte(raw)); err != nil {
		t.Fatalf("WriteAttemptsTable: %v", err)
	}
	text := out.String()
	for _, want := range []string{
		"ATTEMPT_ID", "STATE", "DURATION", "CACHE_HIT_RATIO", "REMOTE_LATENCY", "OUTPUTS",
		"att_01", "succeeded", "2.50s", "80.0% (8/10)", "42ms", "digest=sha256:abc,version=1.2.3",
		"att_02", "running", "next_cursor: att_02",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("attempts table missing %q:\n%s", want, text)
		}
	}
}
