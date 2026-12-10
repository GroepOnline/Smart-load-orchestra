package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The canonical sanitized inventory fixtures under internal/bootstrap/testdata
// are synthetic example-org documents (see commit 1GR-1106), so reusing them
// as command inputs adds no unpublished data to this candidate.

const (
	testRouting = "../../internal/bootstrap/testdata/workflow-routing.json"
	testPolicy  = "../../internal/bootstrap/testdata/dynamic-ci-capacity-policy.json"
	testMapping = "../../internal/bootstrap/testdata/bootstrap-mapping.json"
	testAt      = "2026-01-05T00:00:00Z"
)

func TestImportCIRunnersDryRun(t *testing.T) {
	isolateEnv(t)
	stdout, _, err := runCLI(t, []string{
		"import-ci-runners", "--dry-run", "--at", testAt, testRouting, testPolicy, testMapping,
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout, "dry-run: "+testRouting+" + "+testPolicy+" + "+testMapping+" at "+testAt) {
		t.Errorf("output missing dry-run summary: %s", stdout)
	}
	for _, want := range []string{"7 pools, 4 systems, 4 execution_profiles, 7 rules", `"pools"`, `"systems"`, `"execution_profiles"`, `"rules"`} {
		if !strings.Contains(stdout, want) {
			t.Errorf("output missing %q:\n%s", want, stdout)
		}
	}
}

func TestImportCIRunnersJSONReport(t *testing.T) {
	isolateEnv(t)
	stdout, _, err := runCLI(t, []string{
		"import-ci-runners", "--dry-run", "--at", testAt, "--json", testRouting, testPolicy, testMapping,
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	var report struct {
		DryRun  bool   `json:"dry_run"`
		At      string `json:"at"`
		Pools   int    `json:"pools"`
		Systems int    `json:"systems"`
		Rules   int    `json:"rules"`
		Result  struct {
			Pools   []json.RawMessage `json:"pools"`
			Systems []json.RawMessage `json:"systems"`
			Rules   []json.RawMessage `json:"rules"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(stdout), &report); err != nil {
		t.Fatalf("report is not valid JSON: %v\n%s", err, stdout)
	}
	if !report.DryRun || report.At != testAt {
		t.Errorf("report dry_run/at = %v/%q", report.DryRun, report.At)
	}
	if report.Pools != 7 || report.Systems != 4 || report.Rules != 7 {
		t.Errorf("report counts = %d/%d/%d, want 7/4/7", report.Pools, report.Systems, report.Rules)
	}
	if len(report.Result.Pools) != 7 || len(report.Result.Systems) != 4 || len(report.Result.Rules) != 7 {
		t.Errorf("embedded result counts = %d/%d/%d, want 7/4/7",
			len(report.Result.Pools), len(report.Result.Systems), len(report.Result.Rules))
	}
}

func TestImportCIRunnersDeterministic(t *testing.T) {
	isolateEnv(t)
	args := []string{"import-ci-runners", "--dry-run", "--at", testAt, "--json", testRouting, testPolicy, testMapping}
	first, _, err := runCLI(t, args, "")
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := runCLI(t, args, "")
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Error("repeated dry-run imports produced different output")
	}
}

func TestImportCIRunnersStdinMapping(t *testing.T) {
	isolateEnv(t)
	mapping, err := os.ReadFile(testMapping)
	if err != nil {
		t.Fatal(err)
	}
	stdout, _, err := runCLI(t, []string{
		"import-ci-runners", "--dry-run", "--at", testAt, testRouting, testPolicy, "-",
	}, string(mapping))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout, `"rules"`) {
		t.Errorf("stdin import output missing entities: %s", stdout)
	}
}

func TestImportCIRunnersRejectsNonDryRun(t *testing.T) {
	isolateEnv(t)
	_, stderr, err := runCLI(t, []string{
		"import-ci-runners", "--at", testAt, testRouting, testPolicy, testMapping,
	}, "")
	if err == nil {
		t.Fatal("import without --dry-run succeeded; want error")
	}
	if !strings.Contains(stderr+err.Error(), "only supports --dry-run") {
		t.Errorf("error missing dry-run contract: %v", err)
	}
}

func TestImportCIRunnersRejectsBadArgs(t *testing.T) {
	isolateEnv(t)
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"too few documents", []string{"import-ci-runners", "--dry-run", "--at", testAt, testRouting, testPolicy}, "exactly three source documents"},
		{"too many documents", []string{"import-ci-runners", "--dry-run", "--at", testAt, testRouting, testPolicy, testMapping, testMapping}, "exactly three source documents"},
		{"missing --at", []string{"import-ci-runners", "--dry-run", testRouting, testPolicy, testMapping}, "--at is required"},
		{"non-UTC --at", []string{"import-ci-runners", "--dry-run", "--at", "2026-01-05T01:00:00+01:00", testRouting, testPolicy, testMapping}, "--at must be UTC"},
		{"invalid --at", []string{"import-ci-runners", "--dry-run", "--at", "not-a-time", testRouting, testPolicy, testMapping}, "RFC 3339"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, stderr, err := runCLI(t, tt.args, "")
			if err == nil {
				t.Fatalf("run(%v) succeeded; want error", tt.args)
			}
			if !strings.Contains(stderr+err.Error(), tt.want) {
				t.Errorf("error %v does not mention %q", err, tt.want)
			}
		})
	}
}

func TestImportCIRunnersRejectsTwoStdinSources(t *testing.T) {
	isolateEnv(t)
	_, _, err := runCLI(t, []string{
		"import-ci-runners", "--dry-run", "--at", testAt, "-", "-", testMapping,
	}, "")
	if err == nil {
		t.Fatal("import with two stdin sources succeeded; want error")
	}
	if !strings.Contains(err.Error(), "at most one source document may read from stdin") {
		t.Errorf("error %v does not carry the stdin contract", err)
	}
}

func TestImportCIRunnersSurfacesImportError(t *testing.T) {
	isolateEnv(t)
	dir := t.TempDir()
	broken := filepath.Join(dir, "broken-routing.json")
	if err := os.WriteFile(broken, []byte(`{not json`), 0o600); err != nil {
		t.Fatal(err)
	}
	_, _, err := runCLI(t, []string{
		"import-ci-runners", "--dry-run", "--at", testAt, broken, testPolicy, testMapping,
	}, "")
	if err == nil {
		t.Fatal("import of broken routing document succeeded; want error")
	}
	// The importer names the semantic source document, not the temp path.
	if !strings.Contains(err.Error(), "bootstrap import") || !strings.Contains(err.Error(), "workflow-routing.json") {
		t.Errorf("error %v does not carry the bootstrap diagnostic", err)
	}
}
