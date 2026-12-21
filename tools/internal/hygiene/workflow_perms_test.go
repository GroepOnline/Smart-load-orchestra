package hygiene

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckWorkflowPermissions(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()

	badWorkflows := map[string]string{
		"commented.yaml":             "name: Bad\non: push\npermissions: # comment\n  contents: write\njobs: {}\n",
		"flow.yml":                   "name: Bad\non: push\npermissions: { contents: write }\njobs: {}\n",
		"quoted_single.yml":          "name: Bad\non: push\npermissions:\n  contents: 'write'\njobs: {}\n",
		"quoted_double.yaml":         "name: Bad\non: push\npermissions:\n  contents: \"write\"\njobs: {}\n",
		"flow_quoted.yml":            "name: Bad\non: push\npermissions: { contents: 'write' }\njobs: {}\n",
		"write_all_quoted.yml":       "name: Bad\non: push\npermissions: 'write-all'\njobs: {}\n",
		"quoted_key_write_all.yml":   "name: Bad\non: push\n\"permissions\": write-all\njobs: {}\n",
		"single_quoted_key_map.yaml": "name: Bad\non: push\n'permissions':\n  contents: write\njobs: {}\n",
	}
	for name, body := range badWorkflows {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		var stderr bytes.Buffer
		if rc := CheckWorkflowPermissions([]string{p}, &stderr); rc != 1 {
			t.Errorf("%s: rc=%d, want 1 (stderr=%s)", name, rc, stderr.String())
		}
		if !strings.Contains(stderr.String(), "workflow-level write permissions") {
			t.Errorf("%s: unexpected stderr: %s", name, stderr.String())
		}
	}

	goodPath := filepath.Join(dir, "good.yml")
	goodBody := "name: Good\non: push\npermissions: {}\njobs:\n  release:\n    runs-on: ubuntu-latest\n    permissions:\n      contents: write\n    steps:\n      - run: echo ok\n"
	if err := os.WriteFile(goodPath, []byte(goodBody), 0o644); err != nil {
		t.Fatal(err)
	}
	var goodErr bytes.Buffer
	if rc := CheckWorkflowPermissions([]string{goodPath}, &goodErr); rc != 0 {
		t.Errorf("good workflow: rc=%d, want 0 (stderr=%s)", rc, goodErr.String())
	}

	readOnlyPath := filepath.Join(dir, "readonly.yml")
	if err := os.WriteFile(readOnlyPath, []byte("name: RO\non: push\npermissions:\n  contents: read\njobs: {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if rc := CheckWorkflowPermissions([]string{readOnlyPath}, &goodErr); rc != 0 {
		t.Errorf("readonly workflow: rc=%d, want 0", rc)
	}

	scalarPath := filepath.Join(dir, "scalar.yml")
	if err := os.WriteFile(scalarPath, []byte("just-a-scalar\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if rc := CheckWorkflowPermissions([]string{scalarPath}, &goodErr); rc != 0 {
		t.Errorf("scalar yaml: rc=%d, want 0", rc)
	}

	invalidPath := filepath.Join(dir, "invalid.yml")
	if err := os.WriteFile(invalidPath, []byte("permissions: [\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var invalidErr bytes.Buffer
	if rc := CheckWorkflowPermissions([]string{invalidPath}, &invalidErr); rc != 2 {
		t.Errorf("invalid yaml: rc=%d, want 2", rc)
	}

	var missingErr bytes.Buffer
	if rc := CheckWorkflowPermissions([]string{filepath.Join(dir, "does-not-exist.yml")}, &missingErr); rc != 2 {
		t.Errorf("missing file: rc=%d, want 2", rc)
	}

	// An invalid YAML file must not stop subsequent workflow files from being checked.
	firstBad := filepath.Join(dir, "flow.yml")
	secondBad := filepath.Join(dir, "quoted_single.yml")
	var multiErr bytes.Buffer
	if rc := CheckWorkflowPermissions([]string{firstBad, invalidPath, secondBad}, &multiErr); rc != 2 {
		t.Errorf("multi with invalid: rc=%d, want 2", rc)
	}
	for _, want := range []string{firstBad, invalidPath, secondBad} {
		if !strings.Contains(multiErr.String(), want) {
			t.Errorf("expected stderr to report %s, got:\n%s", want, multiErr.String())
		}
	}
}
