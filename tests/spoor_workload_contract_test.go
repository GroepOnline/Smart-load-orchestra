package tests

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
)

func TestSpoorVertexAgentWorkloadPackSchemas(t *testing.T) {
	t.Parallel()

	validator, err := bootstrap.CompileSchemas("../schemas")
	if err != nil {
		t.Fatalf("compile schemas: %v", err)
	}

	packDir := filepath.Join("..", "configs", "workloads", "spoor-vertex-agent")
	cases := []struct {
		file       string
		schemaStem string
	}{
		{"execution-profile.json", "execution-profile"},
		{"source.json", "source"},
		{"schedule-cycle.json", "schedule"},
		{"schedule-builder.json", "schedule"},
		{"schedule-evolve.json", "schedule"},
		{"exclusive-lease-cycle.json", "exclusive-lease"},
		{"exclusive-lease-build.json", "exclusive-lease"},
		{"exclusive-lease-evolve.json", "exclusive-lease"},
	}

	tmpDir := t.TempDir()
	for _, tc := range cases {
		raw, err := os.ReadFile(filepath.Join(packDir, tc.file))
		if err != nil {
			t.Fatalf("read %s: %v", tc.file, err)
		}
		// Copy to a schema-stem filename so bootstrap.Validator matches the exact JSON schema.
		staged := filepath.Join(tmpDir, tc.schemaStem+".json")
		if err := os.WriteFile(staged, raw, 0o600); err != nil {
			t.Fatalf("stage %s: %v", tc.file, err)
		}
		if err := validator.ValidateFile(staged); err != nil {
			t.Errorf("%s failed %s schema validation: %v", tc.file, tc.schemaStem, err)
		}
	}
}

func TestSpoorVertexAgentWorkloadReferentialIntegrity(t *testing.T) {
	t.Parallel()

	packDir := filepath.Join("..", "configs", "workloads", "spoor-vertex-agent")

	var profile struct {
		ID string `json:"id"`
	}
	mustDecodeJSON(t, filepath.Join(packDir, "execution-profile.json"), &profile)

	var source struct {
		ID string `json:"id"`
	}
	mustDecodeJSON(t, filepath.Join(packDir, "source.json"), &source)

	leaseKeys := map[string]bool{}
	for _, f := range []string{"exclusive-lease-cycle.json", "exclusive-lease-build.json", "exclusive-lease-evolve.json"} {
		var lease struct {
			Key string `json:"key"`
		}
		mustDecodeJSON(t, filepath.Join(packDir, f), &lease)
		if !strings.HasPrefix(lease.Key, "worker:spoor-vertex-agent:") {
			t.Errorf("%s key %q must use worker:spoor-vertex-agent: prefix", f, lease.Key)
		}
		leaseKeys[lease.Key] = true
	}

	for _, f := range []string{"schedule-cycle.json", "schedule-builder.json", "schedule-evolve.json"} {
		var sched struct {
			Timezone      string `json:"timezone"`
			OverlapPolicy string `json:"overlap_policy"`
			JobTemplate   struct {
				ProfileID string         `json:"profile_id"`
				SourceID  string         `json:"source_id"`
				Impact    map[string]any `json:"impact"`
			} `json:"job_template"`
		}
		mustDecodeJSON(t, filepath.Join(packDir, f), &sched)
		if sched.Timezone != "Europe/Amsterdam" {
			t.Errorf("%s timezone = %q, want Europe/Amsterdam", f, sched.Timezone)
		}
		if sched.OverlapPolicy != "SKIP" {
			t.Errorf("%s overlap_policy = %q, want SKIP", f, sched.OverlapPolicy)
		}
		if sched.JobTemplate.ProfileID != profile.ID {
			t.Errorf("%s profile_id = %q, want %q", f, sched.JobTemplate.ProfileID, profile.ID)
		}
		if sched.JobTemplate.SourceID != source.ID {
			t.Errorf("%s source_id = %q, want %q", f, sched.JobTemplate.SourceID, source.ID)
		}
		if lk, _ := sched.JobTemplate.Impact["exclusive_lease_key"].(string); !leaseKeys[lk] {
			t.Errorf("%s exclusive_lease_key %q not declared in exclusive-lease fixtures", f, lk)
		}
	}
}

func mustDecodeJSON(t *testing.T, path string, dst any) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
}
