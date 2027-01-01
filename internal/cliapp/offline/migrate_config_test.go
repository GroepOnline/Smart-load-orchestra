package offline

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	migrateBootstrapPolicy = "../../../configs/bootstrap/platform-policy.json"
	migratePolicySchema    = "../../../schemas/platform-policy.schema.json"
	migrateJobSchema       = "../../../schemas/job.schema.json"
)

func bootstrapPolicy(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile(migrateBootstrapPolicy)
	if err != nil {
		t.Fatalf("read bootstrap policy fixture: %v", err)
	}
	if !strings.Contains(string(raw), `"schema_version": "1.0"`) {
		t.Fatalf("fixture without 1.0 schema_version: %s", raw)
	}
	return string(raw)
}

func TestMigrateConfigDryRunPass(t *testing.T) {
	isolateEnv(t)
	doc := writeTempJSON(t, bootstrapPolicy(t))
	out, _, err := runCLI(t, []string{"migrate-config", doc, "--schema", migratePolicySchema, "--dry-run"}, "")
	if err != nil {
		t.Fatalf("migrate-config dry-run failed: %v\n%s", err, out)
	}
	for _, want := range []string{
		"dry-run: " + doc + ": platform-policy schema_version 1.0 -> 1.0 (unchanged)",
		"valid: migrated platform-policy document conforms to " + migratePolicySchema,
	} {
		if !strings.Contains(out, want) {
			t.Errorf("migrate-config output missing %q:\n%s", want, out)
		}
	}
}

func TestMigrateConfigDryRunJSONReport(t *testing.T) {
	isolateEnv(t)
	doc := writeTempJSON(t, bootstrapPolicy(t))
	out, _, err := runCLI(t, []string{"migrate-config", doc, "--schema", migratePolicySchema, "--dry-run", "--json"}, "")
	if err != nil {
		t.Fatalf("migrate-config --json failed: %v\n%s", err, out)
	}
	var report migrateReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("report not parseable: %v\n%s", err, out)
	}
	if !report.DryRun || report.Kind != "platform-policy" || report.InputVersion != "1.0" ||
		report.TargetVersion != string(domain.SchemaV1) || report.Upgraded || !report.Valid || report.Errors != nil {
		t.Errorf("unexpected report: %+v", report)
	}
}

func TestMigrateConfigDryRunDeterministic(t *testing.T) {
	isolateEnv(t)
	doc := writeTempJSON(t, bootstrapPolicy(t))
	base := []string{"migrate-config", doc, "--schema", migratePolicySchema, "--dry-run"}
	for _, extra := range [][]string{nil, {"--json"}} {
		args := append(append([]string{}, base...), extra...)
		first, _, err := runCLI(t, args, "")
		if err != nil {
			t.Fatalf("first run failed: %v\n%s", err, first)
		}
		second, _, err := runCLI(t, args, "")
		if err != nil {
			t.Fatalf("second run failed: %v\n%s", err, second)
		}
		if first != second {
			t.Errorf("output not deterministic:\nfirst:  %q\nsecond: %q", first, second)
		}
	}
}

func TestMigrateConfigUpgradePath(t *testing.T) {
	isolateEnv(t)
	old := migrateUpgraderFactory
	migrateUpgraderFactory = func() *domain.EntityUpgrader {
		u := domain.NewEntityUpgrader()
		// Test-only edge: proves the command chains a registered step and
		// stamps the target version; no production edges exist to reuse.
		if err := u.Register(domain.KindPlatformPolicy, "0.9", "1.0",
			func(p json.RawMessage) (json.RawMessage, error) { return p, nil }); err != nil {
			t.Fatal(err)
		}
		return u
	}
	t.Cleanup(func() { migrateUpgraderFactory = old })
	doc := writeTempJSON(t, strings.Replace(bootstrapPolicy(t), `"schema_version": "1.0"`, `"schema_version": "0.9"`, 1))
	out, _, err := runCLI(t, []string{"migrate-config", doc, "--schema", migratePolicySchema, "--dry-run"}, "")
	if err != nil {
		t.Fatalf("migrate-config with registered edge failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "schema_version 0.9 -> 1.0 (upgraded)") {
		t.Errorf("upgrade output = %q; want upgraded marker", out)
	}
}

func TestMigrateConfigMissingMigrationPath(t *testing.T) {
	isolateEnv(t)
	for _, tc := range []struct {
		version string
		want    string
	}{
		{"2.0", "schema downgrades are forbidden"},
		{"0.9", "no upgrade path registered"},
		{"9.0", "schema downgrades are forbidden"},
	} {
		doc := writeTempJSON(t, strings.Replace(bootstrapPolicy(t), `"schema_version": "1.0"`, `"schema_version": "`+tc.version+`"`, 1))
		_, _, err := runCLI(t, []string{"migrate-config", doc, "--schema", migratePolicySchema, "--dry-run"}, "")
		if err == nil {
			t.Errorf("version %s: migrate-config succeeded; want missing-migration-path error", tc.version)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("version %s: error = %v; want containing %q", tc.version, err, tc.want)
		}
	}
}

func TestMigrateConfigValidationFailure(t *testing.T) {
	isolateEnv(t)
	doc := writeTempJSON(t, `{"id":"pol_00000000000000000000000000","schema_version":"1.0"}`)
	out, _, err := runCLI(t, []string{"migrate-config", doc, "--schema", migratePolicySchema, "--dry-run"}, "")
	if err == nil {
		t.Fatal("incomplete document validated successfully; want error")
	}
	if !strings.Contains(err.Error(), "validation failed") {
		t.Errorf("error = %v; want validation failed", err)
	}
	if !strings.Contains(out, "invalid: migrated platform-policy document does not conform") {
		t.Errorf("output = %q; want diagnostics", out)
	}
}

func TestMigrateConfigJSONValidationFailure(t *testing.T) {
	isolateEnv(t)
	doc := writeTempJSON(t, `{"id":"pol_00000000000000000000000000","schema_version":"1.0"}`)
	out, _, err := runCLI(t, []string{"migrate-config", doc, "--schema", migratePolicySchema, "--dry-run", "--json"}, "")
	if err == nil {
		t.Fatal("incomplete document with --json validated successfully; want non-zero error")
	}
	if !strings.Contains(err.Error(), "validation failed") {
		t.Errorf("error = %v; want validation failed", err)
	}
	var report migrateReport
	if uerr := json.Unmarshal([]byte(out), &report); uerr != nil {
		t.Fatalf("report not parseable: %v\n%s", uerr, out)
	}
	if !report.DryRun || report.Valid || len(report.Errors) == 0 {
		t.Errorf("unexpected failure report: %+v", report)
	}
}

func TestMigrateConfigKindOverride(t *testing.T) {
	isolateEnv(t)
	// An id-less document cannot derive a kind; --kind must carry it into the
	// pipeline (which then fails schema validation, not kind resolution).
	doc := writeTempJSON(t, `{"schema_version":"1.0"}`)
	_, _, err := runCLI(t, []string{"migrate-config", doc, "--schema", migrateJobSchema, "--dry-run", "--kind", "job"}, "")
	if err == nil || !strings.Contains(err.Error(), "validation failed") {
		t.Errorf("--kind override error = %v; want schema validation failure", err)
	}
	if _, _, err := runCLI(t, []string{"migrate-config", doc, "--schema", migrateJobSchema, "--dry-run"}, ""); err == nil ||
		!strings.Contains(err.Error(), "cannot derive entity kind") {
		t.Errorf("id-less document without --kind error = %v; want kind derivation failure", err)
	}
}

func TestMigrateConfigStdin(t *testing.T) {
	isolateEnv(t)
	out, _, err := runCLI(t, []string{"migrate-config", "-", "--schema", migratePolicySchema, "--dry-run"}, bootstrapPolicy(t))
	if err != nil {
		t.Fatalf("migrate-config from stdin failed: %v\n%s", err, out)
	}
	if !strings.Contains(out, "valid: migrated platform-policy document") {
		t.Errorf("stdin output = %q; want valid marker", out)
	}
}

func TestMigrateConfigHelp(t *testing.T) {
	isolateEnv(t)
	if _, _, err := runCLI(t, []string{"migrate-config", "-h"}, ""); err != nil {
		t.Errorf("migrate-config -h = %v; want nil", err)
	}
}

func TestMigrateConfigInputErrors(t *testing.T) {
	isolateEnv(t)
	doc := writeTempJSON(t, bootstrapPolicy(t))
	cases := []struct {
		name string
		args []string
		want string
	}{
		{"no dry-run", []string{"migrate-config", doc, "--schema", migratePolicySchema}, "only supports --dry-run"},
		{"no schema", []string{"migrate-config", doc, "--dry-run"}, "--schema is required"},
		{"extra args", []string{"migrate-config", doc, "extra", "--schema", migratePolicySchema, "--dry-run"}, "exactly one config file"},
		{"no args", []string{"migrate-config", "--dry-run"}, "exactly one config file"},
		{"malformed json", []string{"migrate-config", writeTempJSON(t, `{`), "--schema", migratePolicySchema, "--dry-run"}, "is not valid JSON"},
		{"non-object json", []string{"migrate-config", writeTempJSON(t, `[1,2]`), "--schema", migratePolicySchema, "--dry-run"}, "is not a JSON object"},
		{"unknown id prefix", []string{"migrate-config", writeTempJSON(t, `{"id":"zzz_01ARZ3NDEKTSV4RRFFQ69G5FAV","schema_version":"1.0"}`), "--schema", migratePolicySchema, "--dry-run"}, "unknown entity kind"},
		{"bogus --kind", []string{"migrate-config", doc, "--schema", migratePolicySchema, "--dry-run", "--kind", "bogus"}, "unknown entity kind"},
		{"missing doc", []string{"migrate-config", filepath.Join(t.TempDir(), "missing.json"), "--schema", migratePolicySchema, "--dry-run"}, "read "},
		{"missing schema", []string{"migrate-config", doc, "--schema", filepath.Join(t.TempDir(), "missing.schema.json"), "--dry-run"}, "compile schema"},
	}
	for _, tc := range cases {
		if _, _, err := runCLI(t, tc.args, ""); err == nil {
			t.Errorf("%s: migrate-config succeeded; want error containing %q", tc.name, tc.want)
		} else if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error = %v; want containing %q", tc.name, err, tc.want)
		}
	}
}
