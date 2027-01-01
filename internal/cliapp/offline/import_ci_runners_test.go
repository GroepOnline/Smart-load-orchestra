package offline

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The canonical sanitized inventory fixtures under internal/bootstrap/testdata
// are synthetic example-org documents (see commit 1GR-1106), so reusing them
// as command inputs adds no unpublished data to this candidate.

const (
	testRouting = "../../../internal/bootstrap/testdata/workflow-routing.json"
	testPolicy  = "../../../internal/bootstrap/testdata/dynamic-ci-capacity-policy.json"
	testMapping = "../../../internal/bootstrap/testdata/bootstrap-mapping.json"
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

func TestImportCIRunnersConfigBundleOutput(t *testing.T) {
	isolateEnv(t)
	dir := t.TempDir()
	bundlePath := filepath.Join(dir, "config-bundle.json")
	stdout, _, err := runCLI(t, []string{
		"import-ci-runners", "--dry-run", "--at", testAt, "--config-bundle-output", bundlePath, testRouting, testPolicy, testMapping,
	}, "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout, "7 pools, 4 systems, 4 execution_profiles, 7 rules") {
		t.Errorf("bundle output changed the dry-run report: %s", stdout)
	}
	raw, err := os.ReadFile(bundlePath)
	if err != nil {
		t.Fatal(err)
	}
	var bundle struct {
		Resources []struct {
			ID string `json:"id"`
		} `json:"resources"`
	}
	if err := json.Unmarshal(raw, &bundle); err != nil {
		t.Fatalf("bundle is not valid JSON: %v\n%s", err, raw)
	}
	if len(bundle.Resources) != 25 {
		t.Fatalf("bundle resource count = %d, want 25", len(bundle.Resources))
	}
	wantPrefixes := []string{}
	wantPrefixes = append(wantPrefixes, repeatString("adt_", 3)...)
	wantPrefixes = append(wantPrefixes, repeatString("polp_", 7)...)
	wantPrefixes = append(wantPrefixes, repeatString("sys_", 4)...)
	wantPrefixes = append(wantPrefixes, repeatString("prf_", 4)...)
	wantPrefixes = append(wantPrefixes, repeatString("rul_", 7)...)
	for i, resource := range bundle.Resources {
		if !strings.HasPrefix(resource.ID, wantPrefixes[i]) {
			t.Errorf("resource %d id %q does not start with %q", i, resource.ID, wantPrefixes[i])
		}
	}
	info, err := os.Stat(bundlePath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Errorf("bundle output mode=%o, want 0600", info.Mode().Perm())
	}
	secondPath := filepath.Join(dir, "config-bundle-second.json")
	if _, _, err := runCLI(t, []string{
		"import-ci-runners", "--dry-run", "--at", testAt, "--config-bundle-output", secondPath, testRouting, testPolicy, testMapping,
	}, ""); err != nil {
		t.Fatal(err)
	}
	second, err := os.ReadFile(secondPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(second) != string(raw) {
		t.Error("repeated config bundle rendering differs")
	}
	if _, _, err := runCLI(t, []string{
		"import-ci-runners", "--dry-run", "--at", testAt, "--config-bundle-output", bundlePath, testRouting, testPolicy, testMapping,
	}, ""); err == nil || !strings.Contains(err.Error(), "create config bundle output") {
		t.Fatalf("existing bundle output was overwritten or errored unclearly: %v", err)
	}
}

func repeatString(value string, count int) []string {
	out := make([]string, count)
	for i := range out {
		out[i] = value
	}
	return out
}

func TestImportCIRunnersRejectsMissingOrConflictingMode(t *testing.T) {
	isolateEnv(t)
	_, stderr, err := runCLI(t, []string{
		"import-ci-runners", "--at", testAt, testRouting, testPolicy, testMapping,
	}, "")
	if err == nil {
		t.Fatal("import without --dry-run or --apply succeeded; want error")
	}
	if !strings.Contains(stderr+err.Error(), "requires either --dry-run or --apply") {
		t.Errorf("error missing mode contract: %v", err)
	}

	_, stderr, err = runCLI(t, []string{
		"import-ci-runners", "--dry-run", "--apply", "--at", testAt, testRouting, testPolicy, testMapping,
	}, "")
	if err == nil || !strings.Contains(stderr+err.Error(), "only one of --dry-run or --apply") {
		t.Errorf("expected conflict error for --dry-run + --apply, got %v", err)
	}
}

func TestImportCIRunnersApplySubmitsBundleWithIfMatch(t *testing.T) {
	isolateEnv(t)
	var gotExportCalls, gotImportCalls int
	var gotIfMatch string
	var gotBundle struct {
		Resources []json.RawMessage `json:"resources"`
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/config/export":
			gotExportCalls++
			w.Header().Set("ETag", `"rev-7"`)
			_, _ = w.Write([]byte(`{"resources":[]}`))
		case r.Method == http.MethodPut && r.URL.Path == "/v1/control/config/import":
			gotImportCalls++
			gotIfMatch = r.Header.Get("If-Match")
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &gotBundle)
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"id":"config-import","state":"accepted"}`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	stdout, stderr, err := runCLI(t, []string{
		"import-ci-runners", "--apply", "--endpoint", srv.URL, testRouting, testPolicy, testMapping,
	}, "")
	if err != nil {
		t.Fatalf("import-ci-runners --apply err=%v stderr=%s", err, stderr)
	}
	if gotExportCalls != 1 || gotImportCalls != 1 {
		t.Fatalf("calls export=%d import=%d, want 1/1", gotExportCalls, gotImportCalls)
	}
	if gotIfMatch != `"rev-7"` {
		t.Fatalf("If-Match = %q, want \"rev-7\"", gotIfMatch)
	}
	if len(gotBundle.Resources) != 25 {
		t.Fatalf("imported bundle resources = %d, want 25", len(gotBundle.Resources))
	}
	if !strings.Contains(stdout, `"accepted"`) {
		t.Fatalf("stdout missing accepted response: %s", stdout)
	}
}

func TestImportCIRunnersApplyPolicyRevisionFallbackAndIfMatchOverride(t *testing.T) {
	isolateEnv(t)
	var gotIfMatch string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/config/export":
			_, _ = w.Write([]byte(`{"resources":[{"id":"pol_00000000000000000000000000","revision":2}]}`))
		case r.Method == http.MethodPut && r.URL.Path == "/v1/control/config/import":
			gotIfMatch = r.Header.Get("If-Match")
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"id":"config-import","state":"accepted"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	if _, _, err := runCLI(t, []string{
		"import-ci-runners", "--apply", "--endpoint", srv.URL, "--at", testAt, testRouting, testPolicy, testMapping,
	}, ""); err != nil {
		t.Fatalf("fallback apply err=%v", err)
	}
	if gotIfMatch != `"rev-2"` {
		t.Fatalf("fallback If-Match = %q, want \"rev-2\"", gotIfMatch)
	}

	if _, _, err := runCLI(t, []string{
		"import-ci-runners", "--apply", "--endpoint", srv.URL, "--if-match", "rev-9", testRouting, testPolicy, testMapping,
	}, ""); err != nil {
		t.Fatalf("override apply err=%v", err)
	}
	if gotIfMatch != `"rev-9"` {
		t.Fatalf("override If-Match = %q, want \"rev-9\"", gotIfMatch)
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
