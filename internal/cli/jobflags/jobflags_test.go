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

	mergedSvcs, err := MergeServices([]domain.ServiceContainer{svc}, []string{`{"name":"cache","image":"` + img + `","ports":[6379]}`})
	if err != nil || len(mergedSvcs) != 2 || mergedSvcs[0].Name != "pg" || mergedSvcs[1].Name != "cache" {
		t.Fatalf("MergeServices = (%+v, %v)", mergedSvcs, err)
	}
	if _, err := MergeServices([]domain.ServiceContainer{svc}, []string{"pg=" + img}); err == nil {
		t.Fatal("expected duplicate --service error")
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

func TestParseAndMergeDependsOnFlags(t *testing.T) {
	up1 := "job_01J00000000000000000000001"
	up2 := "job_01J00000000000000000000002"

	dep, err := ParseDependsOnFlag(up1 + ":allow_failure")
	if err != nil || dep.JobID != up1 || !dep.AllowFailure {
		t.Fatalf("ParseDependsOnFlag(allow_failure) = (%+v, %v)", dep, err)
	}
	dep, err = ParseDependsOnFlag(up2 + ":false")
	if err != nil || dep.JobID != up2 || dep.AllowFailure {
		t.Fatalf("ParseDependsOnFlag(false) = (%+v, %v)", dep, err)
	}
	for _, bad := range []string{"", "bad-id", up1 + ":unknown"} {
		if _, err := ParseDependsOnFlag(bad); err == nil {
			t.Fatalf("ParseDependsOnFlag(%q) succeeded, want error", bad)
		}
	}

	merged, err := MergeDependsOnFlags([]domain.JobDependency{{JobID: up1}}, []string{up2 + ":true"})
	if err != nil || len(merged) != 2 || !merged[1].AllowFailure {
		t.Fatalf("MergeDependsOnFlags = (%+v, %v)", merged, err)
	}
	if _, err := MergeDependsOnFlags([]domain.JobDependency{{JobID: up1}}, []string{up1}); err == nil {
		t.Fatal("expected duplicate --depends-on error")
	}
	if _, err := MergeDependsOnFlags([]domain.JobDependency{{JobID: "bad"}}, nil); err == nil {
		t.Fatal("expected invalid existing depends_on error")
	}
}

func TestApplyServiceFlagsToDoc(t *testing.T) {
	img := "postgres@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	doc := map[string]any{
		"service_refs": []string{"redis"},
		"services":     []map[string]any{{"name": "db", "image": img}},
	}
	if err := ApplyServiceFlagsToDoc(doc, []string{"postgres"}, []string{"cache=" + img + ",port=6379"}); err != nil {
		t.Fatalf("ApplyServiceFlagsToDoc: %v", err)
	}
	refs, ok := doc["service_refs"].([]string)
	if !ok || len(refs) != 2 || refs[0] != "redis" || refs[1] != "postgres" {
		t.Fatalf("service_refs = %#v", doc["service_refs"])
	}
	svcs, ok := doc["services"].([]domain.ServiceContainer)
	if !ok || len(svcs) != 2 || svcs[0].Name != "db" || svcs[1].Name != "cache" {
		t.Fatalf("services = %#v", doc["services"])
	}
	if err := ApplyServiceFlagsToDoc(doc, []string{"redis"}, nil); err == nil {
		t.Fatal("expected duplicate service_ref error")
	}
	if err := ApplyServiceFlagsToDoc(doc, nil, []string{"db=" + img}); err == nil {
		t.Fatal("expected duplicate service error")
	}
}
