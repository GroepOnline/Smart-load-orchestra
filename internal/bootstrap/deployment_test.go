package bootstrap_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
)

func copyDeploymentBootstrap(t *testing.T) string {
	t.Helper()
	src := filepath.Join(repoRoot, "configs", "bootstrap")
	dst := t.TempDir()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		raw, err := os.ReadFile(filepath.Join(src, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dst, entry.Name()), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dst
}

func loadDeploymentBootstrap(t *testing.T, dir string) ([]bootstrap.EntityRecord, error) {
	t.Helper()
	validator, err := bootstrap.CompileSchemas(filepath.Join(repoRoot, "schemas"))
	if err != nil {
		t.Fatal(err)
	}
	return validator.LoadBootstrapDir(dir)
}

func TestDeploymentContractAcceptsCanonicalBootstrap(t *testing.T) {
	records, err := loadDeploymentBootstrap(t, filepath.Join(repoRoot, "configs", "bootstrap"))
	if err != nil {
		t.Fatal(err)
	}
	if err := bootstrap.ValidateDeploymentContract(records); err != nil {
		t.Fatal(err)
	}
}

func TestDeploymentContractRejectsMissingSystemAdapterType(t *testing.T) {
	records, err := loadDeploymentBootstrap(t, filepath.Join(repoRoot, "configs", "bootstrap"))
	if err != nil {
		t.Fatal(err)
	}
	filtered := make([]bootstrap.EntityRecord, 0, len(records))
	for _, record := range records {
		if record.Stem != "adapter-type" {
			filtered = append(filtered, record)
		}
	}
	if err := bootstrap.ValidateDeploymentContract(filtered); err == nil || !strings.Contains(err.Error(), "adapter type") {
		t.Fatalf("err=%v; want missing adapter type rejection", err)
	}
}

func TestDeploymentContractRejectsEmptyControlEndpoints(t *testing.T) {
	dir := copyDeploymentBootstrap(t)
	path := filepath.Join(dir, "platform-policy.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	broken := strings.Replace(string(raw), `"control_endpoints": ["http://127.0.0.1:8080"]`, `"control_endpoints": []`, 1)
	if broken == string(raw) {
		t.Fatal("endpoint fixture anchor missing")
	}
	if err := os.WriteFile(path, []byte(broken), 0o600); err != nil {
		t.Fatal(err)
	}
	records, err := loadDeploymentBootstrap(t, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := bootstrap.ValidateDeploymentContract(records); err == nil || !strings.Contains(err.Error(), "control_endpoints") {
		t.Fatalf("err=%v; want control_endpoints rejection", err)
	}
}

func TestDeploymentContractRejectsBrokenProfileReference(t *testing.T) {
	dir := copyDeploymentBootstrap(t)
	path := filepath.Join(dir, "rule.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	broken := strings.Replace(string(raw), `"apply_profile": "prf_01KE5Q8600YP1F1M7WM20HANKA"`, `"apply_profile": "prf_01KE5Q8600YP1F1M7WM20HANKB"`, 1)
	if broken == string(raw) {
		t.Fatal("profile fixture anchor missing")
	}
	if err := os.WriteFile(path, []byte(broken), 0o600); err != nil {
		t.Fatal(err)
	}
	records, err := loadDeploymentBootstrap(t, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := bootstrap.ValidateDeploymentContract(records); err == nil || !strings.Contains(err.Error(), "missing execution profile") {
		t.Fatalf("err=%v; want missing execution profile rejection", err)
	}
}

func TestBootstrapRejectsHardcodedSecretWithoutPrintingIt(t *testing.T) {
	dir := copyDeploymentBootstrap(t)
	path := filepath.Join(dir, "platform-policy.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	secret := "ghp_" + strings.Repeat("0", 32)
	broken := strings.Replace(string(raw), `"schema_version": "1.0",`, `"schema_version": "1.0",`+"\n  \"token\": \""+secret+"\",", 1)
	if broken == string(raw) {
		t.Fatal("schema fixture anchor missing")
	}
	if err := os.WriteFile(path, []byte(broken), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = loadDeploymentBootstrap(t, dir)
	if err == nil || !strings.Contains(err.Error(), "hardcoded secret") {
		t.Fatalf("err=%v; want hardcoded secret rejection", err)
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatal("validation error echoed secret material")
	}
}

func TestBootstrapAcceptsVaultSecretReference(t *testing.T) {
	dir := copyDeploymentBootstrap(t)
	ref := `{
  "id": "sec_01ARZ3NDEKTSV4RRFFQ69G5FAV",
  "schema_version": "1.0",
  "revision": 1,
  "created_at": "2026-01-05T00:00:00Z",
  "updated_at": "2026-01-05T00:00:00Z",
  "provider": "vault",
  "external_uri": "vault://chefgroep/example-host/smart-orchestrator/node-jwt",
  "rotation_version": 1,
  "allowed_bindings": ["runner"]
}`
	if err := os.WriteFile(filepath.Join(dir, "secret-ref.json"), []byte(ref), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := loadDeploymentBootstrap(t, dir); err != nil {
		t.Fatal(err)
	}
}
