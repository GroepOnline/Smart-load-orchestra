package cliapp

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/cli/jobflags"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cli/jobgraph"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestParseDependsOnFlag(t *testing.T) {
	up1 := "job_01J00000000000000000000001"
	dep, err := jobflags.ParseDependsOnFlag(up1)
	if err != nil || dep.JobID != up1 || dep.AllowFailure {
		t.Fatalf("parse(%q) = (%+v, %v)", up1, dep, err)
	}
	dep, err = jobflags.ParseDependsOnFlag(up1 + ":allow_failure")
	if err != nil || dep.JobID != up1 || !dep.AllowFailure {
		t.Fatalf("parse(allow_failure) = (%+v, %v)", dep, err)
	}
	dep, err = jobflags.ParseDependsOnFlag(up1 + ":false")
	if err != nil || dep.JobID != up1 || dep.AllowFailure {
		t.Fatalf("parse(false) = (%+v, %v)", dep, err)
	}
	for _, bad := range []string{"", "not-a-job", up1 + ":maybe"} {
		if _, err := jobflags.ParseDependsOnFlag(bad); err == nil {
			t.Fatalf("parse(%q) succeeded, want error", bad)
		}
	}
}

func TestJobCreateWithDependsOnFlags(t *testing.T) {
	up1 := "job_01J00000000000000000000001"
	up2 := "job_01J00000000000000000000002"
	var gotMethod, gotPath, gotIdem string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotIdem = r.Header.Get("Idempotency-Key")
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &gotBody)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_01J00000000000000000000003","state":"queued"}`))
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
		"--idempotency-key", "cli-dep-create-1",
		"--depends-on", up1,
		"--depends-on", up2 + ":allow_failure",
	}, strings.NewReader(""), &stdout, &stderr)
	if err != nil {
		t.Fatalf("job create err=%v stderr=%s", err, stderr.String())
	}
	if gotMethod != http.MethodPost || gotPath != "/v1/control/jobs" || gotIdem != "cli-dep-create-1" {
		t.Fatalf("request = (%s %s idem=%q)", gotMethod, gotPath, gotIdem)
	}
	rawDeps, _ := json.Marshal(gotBody["depends_on"])
	var deps []domain.JobDependency
	if err := json.Unmarshal(rawDeps, &deps); err != nil {
		t.Fatalf("decode sent depends_on: %v", err)
	}
	if len(deps) != 2 || deps[0].JobID != up1 || deps[0].AllowFailure || deps[1].JobID != up2 || !deps[1].AllowFailure {
		t.Fatalf("sent depends_on = %+v", deps)
	}
}

func TestJobDepsInspectionCommand(t *testing.T) {
	up1 := "job_01J00000000000000000000001"
	up2 := "job_01J00000000000000000000002"
	mid := "job_01J00000000000000000000003"
	down := "job_01J00000000000000000000004"

	graph := jobgraph.Graph{
		RootJobID:       mid,
		Direction:       "both",
		MaxDepth:        4,
		MaxNodes:        100,
		IncludeTerminal: true,
		Nodes: []jobgraph.Node{
			{ID: up1, TenantID: "t1", Kind: "workload", State: "succeeded", Depth: -1},
			{ID: up2, TenantID: "t1", Kind: "workload", State: "failed", Depth: -1},
			{ID: mid, TenantID: "t1", Kind: "workload", State: "queued", Depth: 0},
			{ID: down, TenantID: "t1", Kind: "workload", State: "queued", Depth: 1},
		},
		Edges: []jobgraph.Edge{
			{FromJobID: up1, ToJobID: mid, AllowFailure: false, Status: "satisfied"},
			{FromJobID: up2, ToJobID: mid, AllowFailure: true, Status: "satisfied_allow_failure"},
			{FromJobID: mid, ToJobID: down, AllowFailure: false, Status: "waiting"},
		},
	}

	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Path != "/v1/control/jobs/"+mid+"/graph" {
			t.Errorf("unexpected path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(graph)
	}))
	defer srv.Close()

	// Text output (default table).
	var stdout, stderr bytes.Buffer
	if err := run([]string{"job", "deps", mid, "--endpoint", srv.URL}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("job deps text err=%v stderr=%s", err, stderr.String())
	}
	if calls != 1 {
		t.Fatalf("expected 1 graph HTTP request, got %d", calls)
	}
	out := stdout.String()
	for _, want := range []string{mid, up1, "status=satisfied", up2, "status=satisfied (allow_failure)", down} {
		if !strings.Contains(out, want) {
			t.Fatalf("job deps output missing %q:\n%s", want, out)
		}
	}

	// Backward-compatible --json output.
	calls = 0
	stdout.Reset()
	if err := run([]string{"job", "deps", mid, "--json", "--endpoint", srv.URL}, strings.NewReader(""), &stdout, &stderr); err != nil {
		t.Fatalf("job deps json err=%v", err)
	}
	if calls != 1 {
		t.Fatalf("expected 1 graph HTTP request for --json, got %d", calls)
	}
	var report jobgraph.DepsReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("decode json report: %v", err)
	}
	if report.JobID != mid || len(report.Upstream) != 2 || len(report.Downstream) != 1 || report.Downstream[0].JobID != down {
		t.Fatalf("unexpected report: %+v", report)
	}
}

func TestMergeDependsOnFlagsBounds(t *testing.T) {
	up1 := "job_01J00000000000000000000001"
	if _, err := mergeDependsOnFlags([]domain.JobDependency{{JobID: up1}}, []string{up1}); err == nil {
		t.Fatal("expected duplicate error when raw flag repeats existing dependency")
	}
	if _, err := mergeDependsOnFlags([]domain.JobDependency{{JobID: up1}, {JobID: up1}}, nil); err == nil {
		t.Fatal("expected duplicate error when existing dependencies contain duplicates")
	}
	if _, err := mergeDependsOnFlags([]domain.JobDependency{{JobID: "not-a-job"}}, nil); err == nil {
		t.Fatal("expected validation error when existing dependency has invalid job id")
	}
	tooManyExisting := make([]domain.JobDependency, domain.MaxJobDependencies+1)
	for i := range tooManyExisting {
		tooManyExisting[i] = domain.JobDependency{JobID: fmt.Sprintf("job_01J00000000000000000000%03d", i+1)}
	}
	if _, err := mergeDependsOnFlags(tooManyExisting, nil); err == nil || !strings.Contains(err.Error(), "too many --depends-on entries") {
		t.Fatalf("expected too many error when existing dependencies exceed MaxJobDependencies, got %v", err)
	}
	maxExisting := make([]domain.JobDependency, domain.MaxJobDependencies)
	for i := range maxExisting {
		maxExisting[i] = domain.JobDependency{JobID: fmt.Sprintf("job_01J00000000000000000000%03d", i+1)}
	}
	merged, err := mergeDependsOnFlags(maxExisting, nil)
	if err != nil || len(merged) != domain.MaxJobDependencies {
		t.Fatalf("expected exact MaxJobDependencies=%d to succeed, got len=%d err=%v", domain.MaxJobDependencies, len(merged), err)
	}
	if _, err := mergeDependsOnFlags(maxExisting, []string{fmt.Sprintf("job_01J00000000000000000000%03d", domain.MaxJobDependencies+1)}); err == nil || !strings.Contains(err.Error(), "too many --depends-on entries") {
		t.Fatalf("expected too many error when existing plus raw flags exceed MaxJobDependencies, got %v", err)
	}
}

func TestMergeDependsOnFlagsMaximumAndErrorPrecedence(t *testing.T) {
	makeID := func(i int) string { return fmt.Sprintf("job_01J%023d", i) }
	existing := make([]domain.JobDependency, 0, domain.MaxJobDependencies-1)
	for i := 1; i < domain.MaxJobDependencies; i++ {
		existing = append(existing, domain.JobDependency{JobID: makeID(i)})
	}
	last := makeID(domain.MaxJobDependencies)
	for _, tc := range []struct {
		name      string
		flags     []string
		wantError string
	}{
		{"at limit", []string{last + ":allow_failure"}, ""},
		{"over limit", []string{last, makeID(domain.MaxJobDependencies + 1)}, "too many --depends-on entries"},
		{"duplicate before limit", []string{last, last}, "duplicate --depends-on job"},
		{"invalid before limit", []string{last, "invalid"}, "invalid --depends-on"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := mergeDependsOnFlags(existing, tc.flags)
			if tc.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantError) || out != nil {
					t.Fatalf("got (%+v, %v), want nil and %q", out, err, tc.wantError)
				}
				return
			}
			if err != nil || len(out) != domain.MaxJobDependencies || out[len(out)-1].JobID != last || !out[len(out)-1].AllowFailure {
				t.Fatalf("got (%+v, %v), want valid max dependencies", out, err)
			}
		})
	}
}

func TestJobCreateFileIdempotencyKeyAndNullJSON(t *testing.T) {
	var gotHeaderKey string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeaderKey = r.Header.Get("Idempotency-Key")
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &gotBody)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"job_01J00000000000000000000009","state":"queued"}`))
	}))
	defer srv.Close()

	// File-supplied idempotency_key is sent in both header and body when --idempotency-key is omitted.
	var stdout, stderr bytes.Buffer
	filePayload := `{"tenant_id":"t1","pool_id":"polp_01J00000000000000000000001","source_id":"src_01J00000000000000000000001","profile_id":"prf_01J00000000000000000000001","idempotency_key":"file-idem-key-1"}`
	if err := run([]string{"job", "create", "--endpoint", srv.URL, "-f", "-"}, strings.NewReader(filePayload), &stdout, &stderr); err != nil {
		t.Fatalf("job create -f - err=%v stderr=%s", err, stderr.String())
	}
	if gotHeaderKey != "file-idem-key-1" || gotBody["idempotency_key"] != "file-idem-key-1" {
		t.Fatalf("idempotency mismatch: header=%q body=%v", gotHeaderKey, gotBody["idempotency_key"])
	}

	// Explicit --idempotency-key overrides the file-supplied key in both header and body.
	stdout.Reset()
	stderr.Reset()
	if err := run([]string{"job", "create", "--endpoint", srv.URL, "-f", "-", "--idempotency-key", "flag-override-key"}, strings.NewReader(filePayload), &stdout, &stderr); err != nil {
		t.Fatalf("job create -f - --idempotency-key err=%v stderr=%s", err, stderr.String())
	}
	if gotHeaderKey != "flag-override-key" || gotBody["idempotency_key"] != "flag-override-key" {
		t.Fatalf("override mismatch: header=%q body=%v", gotHeaderKey, gotBody["idempotency_key"])
	}

	// Top-level JSON null returns a clean error instead of panicking on a nil map.
	stdout.Reset()
	stderr.Reset()
	err := run([]string{"job", "create", "--endpoint", srv.URL, "-f", "-"}, strings.NewReader("null"), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "expected a JSON object") {
		t.Fatalf("job create -f - with null err=%v, want expected a JSON object error", err)
	}

	// File-supplied depends_on entries are validated for format and duplicates even without --depends-on flags.
	dupDepsPayload := `{"tenant_id":"t1","pool_id":"polp_01J00000000000000000000001","source_id":"src_01J00000000000000000000001","profile_id":"prf_01J00000000000000000000001","depends_on":[{"job_id":"job_01J00000000000000000000001"},{"job_id":"job_01J00000000000000000000001"}]}`
	if err := run([]string{"job", "create", "--endpoint", srv.URL, "-f", "-"}, strings.NewReader(dupDepsPayload), &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "duplicate depends_on") {
		t.Fatalf("job create -f - with duplicate depends_on err=%v, want duplicate error", err)
	}
	badDepsPayload := `{"tenant_id":"t1","pool_id":"polp_01J00000000000000000000001","source_id":"src_01J00000000000000000000001","profile_id":"prf_01J00000000000000000000001","depends_on":[{"job_id":"bad-id"}]}`
	if err := run([]string{"job", "create", "--endpoint", srv.URL, "-f", "-"}, strings.NewReader(badDepsPayload), &stdout, &stderr); err == nil || !strings.Contains(err.Error(), "invalid depends_on") {
		t.Fatalf("job create -f - with invalid depends_on err=%v, want invalid error", err)
	}
}

func TestJobCreateReplayHints(t *testing.T) {
	var (
		mu         sync.Mutex
		statusCode int
		lastKey    string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		code := statusCode
		lastKey = r.Header.Get("Idempotency-Key")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		if code >= 200 && code < 300 {
			_, _ = io.WriteString(w, `{"id":"job_01J00000000000000000000009","state":"queued"}`)
			return
		}
		_, _ = io.WriteString(w, `{"title":"Error","detail":"injected"}`)
	}))
	defer srv.Close()

	baseArgs := []string{
		"job", "create", "--endpoint", srv.URL,
		"--tenant-id", "t1",
		"--pool-id", "polp_01J00000000000000000000001",
		"--source-id", "src_01J00000000000000000000001",
		"--profile-id", "prf_01J00000000000000000000001",
	}

	// 500 with generated key emits replay hint.
	mu.Lock()
	statusCode = http.StatusInternalServerError
	mu.Unlock()
	var stdout, stderr bytes.Buffer
	err := run(baseArgs, strings.NewReader(""), &stdout, &stderr)
	mu.Lock()
	key := lastKey
	mu.Unlock()
	wantHint := "retry safely with --idempotency-key " + key
	if err == nil || !strings.Contains(err.Error(), "500") || !strings.Contains(err.Error(), wantHint) {
		t.Fatalf("500 generated-key err=%v, want 500 with %q", err, wantHint)
	}

	// 500 with --dry-run omits replay hint.
	err = run(append(append([]string(nil), baseArgs...), "--dry-run"), strings.NewReader(""), &stdout, &stderr)
	if err == nil || strings.Contains(err.Error(), "retry safely") {
		t.Fatalf("dry-run err=%v, want error without replay hint", err)
	}

	// 500 with explicit --idempotency-key omits replay hint.
	err = run(append(append([]string(nil), baseArgs...), "--idempotency-key", "explicit-job-k1"), strings.NewReader(""), &stdout, &stderr)
	if err == nil || strings.Contains(err.Error(), "retry safely") {
		t.Fatalf("explicit-key err=%v, want error without replay hint", err)
	}

	// 500 with file-supplied idempotency_key omits replay hint.
	fileWithKey := `{"tenant_id":"t1","pool_id":"polp_01J00000000000000000000001","source_id":"src_01J00000000000000000000001","profile_id":"prf_01J00000000000000000000001","idempotency_key":"file-key-1"}`
	err = run([]string{"job", "create", "--endpoint", srv.URL, "--file", "-"}, strings.NewReader(fileWithKey), &stdout, &stderr)
	if err == nil || strings.Contains(err.Error(), "retry safely") {
		t.Fatalf("file-key err=%v, want error without replay hint", err)
	}

	// 500 with --file without idempotency_key emits generated replay hint.
	fileNoKey := `{"tenant_id":"t1","pool_id":"polp_01J00000000000000000000001","source_id":"src_01J00000000000000000000001","profile_id":"prf_01J00000000000000000000001"}`
	err = run([]string{"job", "create", "--endpoint", srv.URL, "--file", "-"}, strings.NewReader(fileNoKey), &stdout, &stderr)
	mu.Lock()
	key = lastKey
	mu.Unlock()
	wantHint = "retry safely with --idempotency-key " + key
	if err == nil || !strings.Contains(err.Error(), wantHint) {
		t.Fatalf("file-without-key err=%v, want %q", err, wantHint)
	}

	// Transport failure with generated key emits replay hint; explicit key omits it.
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	closedArgs := append([]string{"job", "create", "--endpoint", closedURL}, baseArgs[4:]...)
	err = run(closedArgs, strings.NewReader(""), &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "retry safely with --idempotency-key cli-create-") {
		t.Fatalf("transport generated-key err=%v, want replay hint", err)
	}
	err = run(append(append([]string(nil), closedArgs...), "--idempotency-key", "explicit-tx-k1"), strings.NewReader(""), &stdout, &stderr)
	if err == nil || strings.Contains(err.Error(), "retry safely") {
		t.Fatalf("transport explicit-key err=%v, want error without replay hint", err)
	}

	// Stdout write failure after 201 with generated key emits replay hint; --dry-run omits it.
	mu.Lock()
	statusCode = http.StatusCreated
	mu.Unlock()
	errWrite := errors.New("stdout broken pipe")
	err = run(baseArgs, strings.NewReader(""), failingWriter{err: errWrite}, &stderr)
	mu.Lock()
	key = lastKey
	mu.Unlock()
	wantHint = "retry safely with --idempotency-key " + key
	if !errors.Is(err, errWrite) || !strings.Contains(err.Error(), wantHint) {
		t.Fatalf("stdout write err=%v, want wrapped %v with %q", err, errWrite, wantHint)
	}
	err = run(append(append([]string(nil), baseArgs...), "--dry-run"), strings.NewReader(""), failingWriter{err: errWrite}, &stderr)
	if !errors.Is(err, errWrite) || strings.Contains(err.Error(), "retry safely") {
		t.Fatalf("dry-run stdout write err=%v, want wrapped %v without replay hint", err, errWrite)
	}
}

func TestJobCreateFileAndInlineFlagsContract(t *testing.T) {
	const (
		depFile = "job_01J00000000000000000000001"
		depFlag = "job_01J00000000000000000000002"
	)
	var (
		mu         sync.Mutex
		called     atomic.Bool
		lastHeader string
		lastBody   map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called.Store(true)
		raw, _ := io.ReadAll(r.Body)
		var decoded map[string]any
		_ = json.Unmarshal(raw, &decoded)
		mu.Lock()
		lastHeader = r.Header.Get("Idempotency-Key")
		lastBody = decoded
		mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, `{"id":"job_01J00000000000000000000009","state":"queued"}`)
	}))
	defer srv.Close()

	baseFile := `{"tenant_id":"t1","pool_id":"polp_01J00000000000000000000001","source_id":"src_01J00000000000000000000001","profile_id":"prf_01J00000000000000000000001","idempotency_key":"file-key-1","depends_on":[{"job_id":"` + depFile + `"}]}`
	cases := []struct {
		name        string
		extraArgs   []string
		wantErrSubs []string
		wantCalled  bool
		wantIdem    string
		wantDeps    int
	}{
		{"reject-tenant-id", []string{"--tenant-id", "t2"}, []string{"cannot combine --file with inline flags", "--tenant-id"}, false, "", 0},
		{"reject-pool-id", []string{"--pool-id", "polp_01J00000000000000000000002"}, []string{"cannot combine --file with inline flags", "--pool-id"}, false, "", 0},
		{"reject-source-id", []string{"--source-id", "src_01J00000000000000000000002"}, []string{"cannot combine --file with inline flags", "--source-id"}, false, "", 0},
		{"reject-profile-id", []string{"--profile-id", "prf_01J00000000000000000000002"}, []string{"cannot combine --file with inline flags", "--profile-id"}, false, "", 0},
		{"reject-priority", []string{"--priority", "5"}, []string{"cannot combine --file with inline flags", "--priority"}, false, "", 0},
		{"reject-trust-tier", []string{"--trust-tier", "high"}, []string{"cannot combine --file with inline flags", "--trust-tier"}, false, "", 0},
		{"reject-handoff-mode", []string{"--handoff-mode", "cd"}, []string{"cannot combine --file with inline flags", "--handoff-mode"}, false, "", 0},
		{"reject-estimated-units", []string{"--estimated-units", "3"}, []string{"cannot combine --file with inline flags", "--estimated-units"}, false, "", 0},
		{"reject-budget-id", []string{"--budget-id", "bud_01J00000000000000000000001"}, []string{"cannot combine --file with inline flags", "--budget-id"}, false, "", 0},
		{"reject-multiple-inline-flags", []string{"--pool-id", "polp_01J00000000000000000000002", "--priority", "7"}, []string{"cannot combine --file with inline flags", "--pool-id", "--priority"}, false, "", 0},
		{"allow-explicit-idempotency-key", []string{"--idempotency-key", "flag-idem-1"}, nil, true, "flag-idem-1", 1},
		{"allow-depends-on", []string{"--depends-on", depFlag + ":allow_failure"}, nil, true, "file-key-1", 2},
		{"allow-idempotency-key-and-depends-on", []string{"--idempotency-key", "flag-idem-2", "--depends-on", depFlag}, nil, true, "flag-idem-2", 2},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			called.Store(false)
			var stdout, stderr bytes.Buffer
			args := append([]string{"job", "create", "--endpoint", srv.URL, "--file", "-"}, tc.extraArgs...)
			err := run(args, strings.NewReader(baseFile), &stdout, &stderr)
			if len(tc.wantErrSubs) > 0 {
				if err == nil {
					t.Fatalf("got nil error, want substrings %v", tc.wantErrSubs)
				}
				for _, sub := range tc.wantErrSubs {
					if !strings.Contains(err.Error(), sub) {
						t.Fatalf("err=%q, want substring %q", err.Error(), sub)
					}
				}
			} else if err != nil {
				t.Fatalf("unexpected err=%v (stderr=%s)", err, stderr.String())
			}
			if called.Load() != tc.wantCalled {
				t.Fatalf("HTTP called=%t, want %t", called.Load(), tc.wantCalled)
			}
			if tc.wantCalled {
				mu.Lock()
				gotHeader := lastHeader
				gotBody := lastBody
				mu.Unlock()
				if gotHeader != tc.wantIdem || gotBody["idempotency_key"] != tc.wantIdem {
					t.Fatalf("idempotency header=%q body=%v, want %q", gotHeader, gotBody["idempotency_key"], tc.wantIdem)
				}
				deps, _ := gotBody["depends_on"].([]any)
				if len(deps) != tc.wantDeps {
					t.Fatalf("depends_on count=%d, want %d (%v)", len(deps), tc.wantDeps, gotBody["depends_on"])
				}
			}
		})
	}
}

func TestTopLevelHelpListsJobCreate(t *testing.T) {
	isolateEnv(t)
	stdout, _, err := runCLI(t, []string{"--help"}, "")
	if err != nil {
		t.Fatalf("--help err=%v", err)
	}
	for line := range strings.SplitSeq(stdout, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "job ") {
			if !strings.Contains(line, "create") || !strings.Contains(line, "template") {
				t.Fatalf("job help line missing create/template: %q", line)
			}
			return
		}
	}
	t.Fatalf("job command line not found in --help:\n%s", stdout)
}

func TestJobCreateResolveDefaultsAndTemplate(t *testing.T) {
	isolateEnv(t)
	const (
		poolID    = "polp_01KE5Q86002G7PT7N53C4F5A0S"
		profileID = "prf_01KE5Q8600YP1F1M7WM20HANKA"
		sourceID  = "src_01KE5Q86002G7PT7N53C4F5A0S"
	)
	var postedBody map[string]any
	var postedDryRun string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/whoami":
			_, _ = w.Write([]byte(`{"subject":"bootstrap-operator","scopes":["control:write"]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/pools":
			_, _ = w.Write([]byte(`{"items":[{"id":"` + poolID + `","name":"oci_arc_generic"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/profiles":
			_, _ = w.Write([]byte(`{"items":[{"id":"` + profileID + `"}]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/control/sources":
			_, _ = w.Write([]byte(`{"items":[{"id":"` + sourceID + `","trust_tier":"standard"}]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/control/jobs":
			postedDryRun = r.URL.Query().Get("dry_run")
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &postedBody)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"job_01KE5Q86002G7PT7N53C4F5A0S","state":"queued"}`))
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	stdout, stderr, err := runCLI(t, []string{"job", "create", "--resolve-defaults", "--dry-run", "--endpoint", srv.URL}, "")
	if err != nil {
		t.Fatalf("job create --resolve-defaults --dry-run err=%v stderr=%s", err, stderr)
	}
	if postedDryRun != "true" || postedBody["tenant_id"] != "bootstrap-operator" ||
		postedBody["pool_id"] != poolID || postedBody["profile_id"] != profileID || postedBody["source_id"] != sourceID {
		t.Fatalf("unexpected resolved create request: dry_run=%q body=%+v", postedDryRun, postedBody)
	}
	if !strings.Contains(stdout, "job_01KE5Q86002G7PT7N53C4F5A0S") {
		t.Fatalf("unexpected stdout: %s", stdout)
	}

	// Reject combining --file and --resolve-defaults.
	if _, _, err := runCLI(t, []string{"job", "create", "--file", "-", "--resolve-defaults", "--endpoint", srv.URL}, `{}`); err == nil || !strings.Contains(err.Error(), "cannot combine --file with --resolve-defaults") {
		t.Fatalf("expected --file + --resolve-defaults error, got %v", err)
	}

	// job template outputs valid JobAdmission JSON.
	tplOut, tplErr, err := runCLI(t, []string{"job", "template", "--endpoint", srv.URL}, "")
	if err != nil {
		t.Fatalf("job template err=%v stderr=%s", err, tplErr)
	}
	var tpl map[string]any
	if err := json.Unmarshal([]byte(tplOut), &tpl); err != nil {
		t.Fatalf("job template invalid JSON: %v\n%s", err, tplOut)
	}
	if tpl["tenant_id"] != "bootstrap-operator" || tpl["pool_id"] != poolID ||
		tpl["profile_id"] != profileID || tpl["source_id"] != sourceID {
		t.Fatalf("unexpected job template: %+v", tpl)
	}
}
