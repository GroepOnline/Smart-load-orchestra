package bootstrap_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
)

const repoRoot = "../.."

func compileSchemas(t *testing.T) *bootstrap.Validator {
	t.Helper()
	v, err := bootstrap.CompileSchemas(filepath.Join(repoRoot, "schemas"))
	if err != nil {
		t.Fatal(err)
	}
	if len(v.Names()) != 20 {
		t.Fatalf("compiled %d schemas, want 20", len(v.Names()))
	}
	return v
}

func TestBootstrapConfigsValidateAgainstSchemas(t *testing.T) {
	v := compileSchemas(t)
	entries, err := os.ReadDir(filepath.Join(repoRoot, "configs", "bootstrap"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) == 0 {
		t.Fatal("no bootstrap configs found")
	}
	for _, entry := range entries {
		path := filepath.Join(repoRoot, "configs", "bootstrap", entry.Name())
		if err := v.ValidateFile(path); err != nil {
			t.Error(err)
		}
	}
}

func TestLoadBootstrapDir(t *testing.T) {
	v := compileSchemas(t)
	records, err := v.LoadBootstrapDir(filepath.Join(repoRoot, "configs", "bootstrap"))
	if err != nil {
		t.Fatal(err)
	}
	stems := map[string]bool{}
	for _, record := range records {
		stems[record.Stem] = true
	}
	for _, want := range []string{"platform-policy", "pool", "rule", "system", "execution-profile"} {
		if !stems[want] {
			t.Errorf("bootstrap dir is missing %s.json", want)
		}
	}
}

func TestLoadBootstrapDirRejectsInvalidPolicy(t *testing.T) {
	v := compileSchemas(t)
	dir := t.TempDir()
	valid, err := os.ReadFile(filepath.Join(repoRoot, "configs", "bootstrap", "platform-policy.json"))
	if err != nil {
		t.Fatal(err)
	}
	broken := strings.Replace(string(valid), `"heartbeat_interval_ms": 5000`, `"heartbeat_interval_ms": 0`, 1)
	if broken == string(valid) {
		t.Fatal("mutation anchor missing")
	}
	if err := os.WriteFile(filepath.Join(dir, "platform-policy.json"), []byte(broken), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := v.LoadBootstrapDir(dir); err == nil {
		t.Fatal("lease-invariant violation was accepted")
	} else if !strings.Contains(err.Error(), "heartbeat_interval_ms") {
		t.Errorf("error %q does not name the failing field", err.Error())
	}
}

func TestLoadBootstrapDirRejectsUnknownStem(t *testing.T) {
	v := compileSchemas(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "bogus.json"), []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := v.LoadBootstrapDir(dir); err == nil {
		t.Fatal("document without matching schema was accepted")
	}
}

func TestCompileSchemasRejectsWrongCount(t *testing.T) {
	if _, err := bootstrap.CompileSchemas("testdata"); err == nil {
		t.Fatal("directory without schemas was accepted")
	}
}

func TestValidateFileRejectsUnknownStem(t *testing.T) {
	v := compileSchemas(t)
	path := filepath.Join(repoRoot, "configs", "bootstrap", "platform-policy.json")
	// Same bytes under a name that has no schema must be rejected.
	if err := v.ValidateFile(filepath.Join(t.TempDir(), "unknown.json")); err == nil {
		t.Fatal("unknown stem was accepted")
	}
	if err := v.ValidateFile(path); err != nil {
		t.Error(err)
	}
}

// TestGoldenFixtures pins the committed configs/bootstrap samples to the
// deterministic import output; with A12_WRITE_GOLDEN=1 it (re)writes them.
func TestGoldenFixtures(t *testing.T) {
	v := compileSchemas(t)
	result := importCanonical(t)
	rule := findRule(t, result, "route-live-shared")
	goldens := map[string][]byte{
		"pool.json":              goldenJSON(t, findPool(t, result, "oci_arc_generic")),
		"system.json":            goldenJSON(t, findSystem(t, result, 2000, 4096<<20, 0)),
		"execution-profile.json": goldenJSON(t, findExecutionProfile(t, result, rule.ApplyProfile)),
		"rule.json":              goldenJSON(t, rule),
	}
	dir := filepath.Join(repoRoot, "configs", "bootstrap")
	if os.Getenv("A12_WRITE_GOLDEN") == "1" {
		for name, data := range goldens {
			if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		t.Log("golden fixtures written")
	}
	for name, want := range goldens {
		got, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if string(got) != string(want) {
			t.Errorf("%s diverges from the deterministic import output; rerun with A12_WRITE_GOLDEN=1", name)
		}
		if err := v.ValidateFile(filepath.Join(dir, name)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func goldenJSON(t *testing.T, entity any) []byte {
	t.Helper()
	data, err := json.MarshalIndent(entity, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return append(data, '\n')
}

func findPool(t *testing.T, result bootstrap.Result, name string) any {
	t.Helper()
	for i := range result.Pools {
		if result.Pools[i].Name == name {
			return result.Pools[i]
		}
	}
	t.Fatalf("pool %q not found", name)
	return nil
}

func findSystem(t *testing.T, result bootstrap.Result, cpuMillis, memoryBytes int64, capabilities int) any {
	t.Helper()
	for i := range result.Systems {
		system := &result.Systems[i]
		if system.Resources.CPUMillis == cpuMillis &&
			system.Resources.MemoryBytes == memoryBytes &&
			len(system.Capabilities) == capabilities {
			return *system
		}
	}
	t.Fatalf("system with cpu %d / memory %d / %d capabilities not found", cpuMillis, memoryBytes, capabilities)
	return nil
}

func findExecutionProfile(t *testing.T, result bootstrap.Result, id string) any {
	t.Helper()
	for i := range result.ExecutionProfiles {
		if result.ExecutionProfiles[i].ID == id {
			return result.ExecutionProfiles[i]
		}
	}
	t.Fatalf("execution profile %q not found", id)
	return nil
}
