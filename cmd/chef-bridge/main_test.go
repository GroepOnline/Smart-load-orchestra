package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

func mustControlClient(t *testing.T, timeout time.Duration) *httpclient.Client {
	t.Helper()
	client, err := bridgecontrol.NewControlClient(timeout)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

const (
	testRepo    = "org/repo"
	testHeadSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

func invoke(t *testing.T, args []string, stdin io.Reader) (int, string, string) {
	t.Helper()
	var out, errb bytes.Buffer
	code := run(args, stdin, &out, &errb)
	return code, out.String(), errb.String()
}

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func policyWith(mode string, percent int, selectors string) string {
	return policyWithVersion("1.1", mode, percent, selectors)
}

func policyWithVersion(version, mode string, percent int, selectors string) string {
	return fmt.Sprintf(`{"schema_version":%q,"dispatch_mode":%q,"canary_percent":%d,"selectors":%s}`,
		version, mode, percent, selectors)
}

func defaultSelectors() string {
	return `[{"name":"ci","repos":["org/repo"],"labels":["ci"],"label_mode":"all"}]`
}

func canaryPolicyPath(t *testing.T, mode string, percent int) string {
	t.Helper()
	return writeFile(t, "canary.json", policyWith(mode, percent, defaultSelectors()))
}

// deliveryWithBucket returns a deterministic delivery id whose bucket is
// below (wantIn) or at/above the given percent.
func deliveryWithBucket(t *testing.T, percent int, wantIn bool) string {
	t.Helper()
	for i := range 100000 {
		id := fmt.Sprintf("delivery-%d", i)
		if (bridgepolicy.BucketFor(testRepo, id) < percent) == wantIn {
			return id
		}
	}
	t.Fatalf("no delivery id found for percent=%d wantIn=%v", percent, wantIn)
	return ""
}

type routeResult struct {
	Repo       string `json:"repo"`
	DeliveryID string `json:"delivery_id"`
	Mode       string `json:"mode"`
	Selector   string `json:"selector"`
	Bucket     int    `json:"bucket"`
	Selected   bool   `json:"selected"`
	Reason     string `json:"reason"`
}

func decodeRoute(t *testing.T, stdout string) routeResult {
	t.Helper()
	var r routeResult
	if err := json.Unmarshal([]byte(stdout), &r); err != nil {
		t.Fatalf("route-check output is not JSON: %v\n%s", err, stdout)
	}
	return r
}

func TestRunDispatch(t *testing.T) {
	for _, tt := range []struct {
		name      string
		args      []string
		wantCode  int
		wantInOut string
	}{
		{"no args", nil, 1, "Usage"},
		{"unknown command", []string{"bogus"}, 1, "unknown command"},
		{"help", []string{"help"}, 0, "Usage"},
		{"dash h", []string{"-h"}, 0, "Usage"},
		{"dash dash help", []string{"--help"}, 0, "Usage"},
		{"version help flag", []string{"version", "-h"}, 0, "Usage"},
		{"init help flag", []string{"init", "-h"}, 0, "Usage"},
		{"version bad flag", []string{"version", "--bogus"}, 1, ""},
		{"version extra arg", []string{"version", "x"}, 1, "unexpected arguments"},
		{"dispatch-admission help", []string{"dispatch-admission", "-h"}, 0, "Usage"},
		{"dispatch-discovery help", []string{"dispatch-discovery", "-h"}, 0, "Usage"},
		{"dispatch-source-queue help", []string{"dispatch-source-queue", "-h"}, 0, "Usage"},
		{"poll-discovery help", []string{"poll-discovery", "-h"}, 0, "Usage"},
		{"serve-webhook help", []string{"serve-webhook", "-h"}, 0, "Usage"},
		{"publish-local-evidence help", []string{"publish-local-evidence", "-h"}, 0, "Usage"},
		{"project-parity-evidence help", []string{"project-parity-evidence", "-h"}, 0, "Usage"},
		{"audit-workload-catalog help", []string{"audit-workload-catalog", "-h"}, 0, "Usage"},
		{"audit-discovery-cohort help", []string{"audit-discovery-cohort", "-h"}, 0, "Usage"},
		{"repeat-shadow-measurement help", []string{"repeat-shadow-measurement", "-h"}, 0, "Usage"},
		{"parity-report help", []string{"parity-report", "-h"}, 0, "Usage"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			code, out, errb := invoke(t, tt.args, nil)
			if code != tt.wantCode {
				t.Fatalf("code = %d; want %d (stdout=%q stderr=%q)", code, tt.wantCode, out, errb)
			}
			combined := out + errb
			if tt.wantInOut != "" && !strings.Contains(combined, tt.wantInOut) {
				t.Fatalf("output missing %q: stdout=%q stderr=%q", tt.wantInOut, out, errb)
			}
		})
	}
}

func TestVersion(t *testing.T) {
	code, out, _ := invoke(t, []string{"version"}, nil)
	if code != 0 || !strings.Contains(out, "chef-bridge") {
		t.Fatalf("code=%d out=%q", code, out)
	}

	code, out, _ = invoke(t, []string{"version", "--json"}, nil)
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	var info versionInfo
	if err := json.Unmarshal([]byte(out), &info); err != nil {
		t.Fatalf("version --json not JSON: %v", err)
	}
	if info.Component != "chef-bridge" || info.Version == "" || info.Commit == "" || info.BuildDate == "" {
		t.Fatalf("incomplete version info: %+v", info)
	}
}

func TestBuildInfo(t *testing.T) {
	info := buildInfo()
	if info.Component != "chef-bridge" {
		t.Fatalf("component = %q", info.Component)
	}
}

func TestValidateCanary(t *testing.T) {
	valid := canaryPolicyPath(t, "canary", 25)
	code, out, _ := invoke(t, []string{"validate-canary", "--policy", valid}, nil)
	if code != 0 || !strings.Contains(out, "valid canary policy") {
		t.Fatalf("code=%d out=%q", code, out)
	}

	for _, tt := range []struct {
		name    string
		policy  string
		wantErr string
	}{
		{"missing file", filepath.Join(t.TempDir(), "nope.json"), "read canary policy"},
		{"malformed json", writeFile(t, "bad.json", "{"), "parse canary policy"},
		{"trailing data", writeFile(t, "trail.json", policyWith("live", 100, defaultSelectors())+" {}"), "trailing data"},
		{"unknown field", writeFile(t, "unk.json", `{"dispatch_mode":"live","canary_percent":100,"selectors":[{"name":"a"}],"bogus":1}`), "unknown field"},
		{"bad mode", writeFile(t, "mode.json", policyWith("bogus", 50, defaultSelectors())), "dispatch_mode"},
		{"empty mode", writeFile(t, "mode2.json", policyWith("", 50, defaultSelectors())), "dispatch_mode"},
		{"percent -1", writeFile(t, "p1.json", policyWith("live", -1, defaultSelectors())), "canary_percent"},
		{"percent 101", writeFile(t, "p2.json", policyWith("live", 101, defaultSelectors())), "canary_percent"},
		{"percent float", writeFile(t, "p3.json", `{"dispatch_mode":"live","canary_percent":12.5,"selectors":[{"name":"a"}]}`), "canary_percent"},
		{"percent string", writeFile(t, "p4.json", `{"dispatch_mode":"live","canary_percent":"50","selectors":[{"name":"a"}]}`), "canary_percent"},
		{"no selectors", writeFile(t, "s0.json", policyWith("live", 100, "[]")), "selectors"},
		{"missing selectors", writeFile(t, "s1.json", `{"dispatch_mode":"live","canary_percent":100}`), "selectors"},
		{"empty selector name", writeFile(t, "s2.json", policyWith("live", 100, `[{"name":"  ","repos":["a/b"]}]`)), "name"},
		{"dup selector names", writeFile(t, "s3.json", policyWith("live", 100, `[{"name":"a"},{"name":"a"}]`)), "duplicates"},
		{"bad label_mode", writeFile(t, "s4.json", policyWith("live", 100, `[{"name":"a","label_mode":"some"}]`)), "label_mode"},
		{"empty repo entry", writeFile(t, "s5.json", policyWith("live", 100, `[{"name":"a","repos":[" "]}]`)), "repos"},
		{"empty label entry", writeFile(t, "s6.json", policyWith("live", 100, `[{"name":"a","labels":[""]}]`)), "labels"},
		{"empty workflow entry", writeFile(t, "s8.json", policyWith("live", 100, `[{"name":"a","workflows":["  "]}]`)), "workflows"},
		{"empty job entry", writeFile(t, "s9.json", policyWith("live", 100, `[{"name":"a","jobs":[""]}]`)), "jobs"},
		{"bad schema_version", writeFile(t, "s7.json", `{"schema_version":"2.0","dispatch_mode":"live","canary_percent":100,"selectors":[{"name":"a"}]}`), "schema_version"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			code, _, errb := invoke(t, []string{"validate-canary", "--policy", tt.policy}, nil)
			if code == 0 {
				t.Fatalf("expected failure, got success (stderr=%q)", errb)
			}
			if tt.wantErr != "" && !strings.Contains(errb, tt.wantErr) {
				t.Fatalf("stderr %q missing %q", errb, tt.wantErr)
			}
		})
	}

	for _, args := range [][]string{
		{"validate-canary"},
		{"validate-canary", "extra"},
		{"validate-canary", "--bogus"},
	} {
		if code, _, _ := invoke(t, args, nil); code == 0 {
			t.Fatalf("validate-canary %v unexpectedly succeeded", args)
		}
	}
}

func TestCheckedInChefStatusCanaryPolicy(t *testing.T) {
	path := filepath.Join("..", "..", "configs", "canary", "chefgroep-status.json")
	policy, err := bridgepolicy.LoadCanaryPolicy(path)
	if err != nil {
		t.Fatalf("checked-in canary policy invalid: %v", err)
	}
	if policy.DispatchMode != bridgepolicy.ModeShadow {
		t.Fatalf("checked-in policy dispatch_mode = %q, want shadow", policy.DispatchMode)
	}
	if policy.CanaryPercent != 10 {
		t.Fatalf("checked-in policy canary_percent = %d, want 10", policy.CanaryPercent)
	}
	if len(policy.Selectors) != 1 {
		t.Fatalf("checked-in policy selectors = %d, want 1", len(policy.Selectors))
	}
	selector := policy.Selectors[0]
	if selector.Name != "chefgroep-status-oci" {
		t.Fatalf("selector name = %q", selector.Name)
	}
	if len(selector.Repos) != 1 || selector.Repos[0] != "GroepOnline/chefgroep-status" {
		t.Fatalf("selector repos = %#v", selector.Repos)
	}
	if len(selector.Labels) != 1 || selector.Labels[0] != "chefgroep-ci-oci" {
		t.Fatalf("selector labels = %#v", selector.Labels)
	}

	code, out, _ := invoke(t, []string{"validate-canary", "--policy", path}, nil)
	if code != 0 || !strings.Contains(out, "valid canary policy") {
		t.Fatalf("validate-canary checked-in policy code=%d out=%q", code, out)
	}

	if len(selector.Workflows) != 1 || selector.Workflows[0] != "ChefStatus CI" {
		t.Fatalf("selector workflows = %#v", selector.Workflows)
	}
	if len(selector.Jobs) != 2 || selector.Jobs[0] != "test-build" || selector.Jobs[1] != "migration-postgres-18" {
		t.Fatalf("selector jobs = %#v", selector.Jobs)
	}

	matched := policy.Decide(bridgepolicy.WebhookJob{
		Repo:       "groeponline/ChefGroep-Status",
		Labels:     []string{"CHEFGROEP-CI-OCI"},
		DeliveryID: "checked-in-policy",
		Workflow:   "ChefStatus CI",
		JobName:    "test-build",
	})
	if matched.Mode != string(bridgepolicy.ModeShadow) || matched.Selector != selector.Name {
		t.Fatalf("matching decision = %+v", matched)
	}
	unmatched := policy.Decide(bridgepolicy.WebhookJob{
		Repo:       "GroepOnline/other-repository",
		Labels:     []string{"chefgroep-ci-oci"},
		DeliveryID: "checked-in-policy",
	})
	if unmatched.Selector != "" || unmatched.Reason != "no_selector_match" {
		t.Fatalf("unmatched decision = %+v", unmatched)
	}
}

func TestWorkflowJobScopedSelector(t *testing.T) {
	policy := &bridgepolicy.CanaryPolicy{
		DispatchMode:  bridgepolicy.ModeCanary,
		CanaryPercent: 100,
		Selectors: []bridgepolicy.CanarySelector{{
			Name:      "scoped",
			Repos:     []string{testRepo},
			Labels:    []string{"ci"},
			Workflows: []string{"ChefStatus CI"},
			Jobs:      []string{"test-build", "migration-postgres-18"},
		}},
	}
	base := bridgepolicy.WebhookJob{
		Repo:           testRepo,
		Labels:         []string{"ci"},
		DeliveryID:     "scoped-1",
		Workflow:       "ChefStatus CI",
		JobName:        "test-build",
		HeadSHA:        testHeadSHA,
		CurrentHeadSHA: testHeadSHA,
	}
	if d := policy.Decide(base); !d.Selected || d.Selector != "scoped" {
		t.Fatalf("matching scoped job decision = %+v", d)
	}

	otherJob := base
	otherJob.JobName = "merge-queue-proof"
	if d := policy.Decide(otherJob); d.Selected || d.Reason != "no_selector_match" {
		t.Fatalf("wrong job decision = %+v", d)
	}

	otherWorkflow := base
	otherWorkflow.JobName = "test-build"
	otherWorkflow.Workflow = "Other CI"
	if d := policy.Decide(otherWorkflow); d.Selected || d.Reason != "no_selector_match" {
		t.Fatalf("wrong workflow decision = %+v", d)
	}

	missing := base
	missing.Workflow = ""
	missing.JobName = ""
	if d := policy.Decide(missing); d.Selected || d.Reason != "job_identity_missing" {
		t.Fatalf("missing identity decision = %+v", d)
	}
}

func TestBucketFor(t *testing.T) {
	first := bridgepolicy.BucketFor(testRepo, "delivery-1")
	for range 100 {
		if got := bridgepolicy.BucketFor(testRepo, "delivery-1"); got != first {
			t.Fatalf("bucket not deterministic: %d vs %d", got, first)
		}
	}
	seen := map[int]bool{}
	for i := range 2000 {
		b := bridgepolicy.BucketFor(testRepo, fmt.Sprintf("delivery-%d", i))
		if b < 0 || b >= 100 {
			t.Fatalf("bucket %d outside [0,100)", b)
		}
		seen[b] = true
	}
	if len(seen) < 50 {
		t.Fatalf("only %d distinct buckets over 2000 deliveries", len(seen))
	}
}

func TestSelectorMatching(t *testing.T) {
	sel := bridgepolicy.CanarySelector{Name: "s", Repos: []string{"Org/Repo"}, Labels: []string{"ci", "build"}, LabelMode: "all"}
	if !sel.MatchesRepo("org/repo") {
		t.Error("case-insensitive repo match failed")
	}
	if sel.MatchesRepo("other/repo") {
		t.Error("unexpected repo match")
	}
	if !sel.MatchesLabels([]string{"CI", "Build", "extra"}) {
		t.Error("all-mode label match failed")
	}
	if sel.MatchesLabels([]string{"ci"}) {
		t.Error("all-mode accepted missing label")
	}
	anySel := bridgepolicy.CanarySelector{Labels: []string{"a", "b"}, LabelMode: "any"}
	if !anySel.MatchesLabels([]string{"b"}) {
		t.Error("any-mode label match failed")
	}
	if anySel.MatchesLabels([]string{"c"}) {
		t.Error("any-mode accepted unrelated label")
	}
	wild := bridgepolicy.CanarySelector{}
	if !wild.MatchesRepo("anything") || !wild.MatchesLabels(nil) {
		t.Error("empty selector should match everything")
	}
}

func TestDecide(t *testing.T) {
	mk := func(mode bridgepolicy.DispatchMode, percent int) *bridgepolicy.CanaryPolicy {
		return &bridgepolicy.CanaryPolicy{
			DispatchMode:  mode,
			CanaryPercent: percent,
			Selectors:     []bridgepolicy.CanarySelector{{Name: "ci", Repos: []string{testRepo}}},
		}
	}
	inID := deliveryWithBucket(t, 50, true)
	outID := deliveryWithBucket(t, 50, false)

	for _, tt := range []struct {
		name     string
		mode     bridgepolicy.DispatchMode
		percent  int
		delivery string
		wantSel  bool
		wantName string
	}{
		{"live matched", bridgepolicy.ModeLive, 0, inID, true, "live_mode"},
		{"canary in slice", bridgepolicy.ModeCanary, 50, inID, true, "canary_bucket_selected"},
		{"canary out slice", bridgepolicy.ModeCanary, 50, outID, false, "canary_bucket_skipped"},
		{"shadow in slice", bridgepolicy.ModeShadow, 50, inID, true, "shadow_observe_selected"},
		{"shadow out slice", bridgepolicy.ModeShadow, 50, outID, false, "shadow_observe_skipped"},
		{"canary 0 percent", bridgepolicy.ModeCanary, 0, inID, false, "canary_bucket_skipped"},
		{"canary 100 percent", bridgepolicy.ModeCanary, 100, outID, true, "canary_bucket_selected"},
		{"shadow 100 percent", bridgepolicy.ModeShadow, 100, outID, true, "shadow_observe_selected"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d := mk(tt.mode, tt.percent).Decide(bridgepolicy.WebhookJob{Repo: testRepo, DeliveryID: tt.delivery, HeadSHA: testHeadSHA, CurrentHeadSHA: testHeadSHA})
			if d.Selected != tt.wantSel || d.Reason != tt.wantName || d.Selector != "ci" {
				t.Fatalf("decision = %+v; want selected=%v reason=%s", d, tt.wantSel, tt.wantName)
			}
			if d.Bucket != bridgepolicy.BucketFor(testRepo, tt.delivery) {
				t.Fatalf("bucket = %d", d.Bucket)
			}
		})
	}

	unmatched := mk(bridgepolicy.ModeLive, 100).Decide(bridgepolicy.WebhookJob{Repo: "other/repo", DeliveryID: "x"})
	if unmatched.Selected || unmatched.Selector != "" || unmatched.Reason != "no_selector_match" {
		t.Fatalf("unmatched decision = %+v", unmatched)
	}
}

func TestDecideBlocksStaleOrUnknownDeploymentHead(t *testing.T) {
	policy := &bridgepolicy.CanaryPolicy{
		DispatchMode:  bridgepolicy.ModeLive,
		CanaryPercent: 100,
		Selectors:     []bridgepolicy.CanarySelector{{Name: "ci", Repos: []string{testRepo}}},
	}
	for _, tt := range []struct {
		name string
		job  bridgepolicy.WebhookJob
		want string
	}{
		{name: "missing metadata", job: bridgepolicy.WebhookJob{Repo: testRepo, DeliveryID: "d1"}, want: "head_metadata_missing"},
		{name: "invalid metadata", job: bridgepolicy.WebhookJob{Repo: testRepo, DeliveryID: "d1", HeadSHA: "main", CurrentHeadSHA: "main"}, want: "head_metadata_invalid"},
		{name: "stale commit", job: bridgepolicy.WebhookJob{Repo: testRepo, DeliveryID: "d1", HeadSHA: strings.Repeat("a", 40), CurrentHeadSHA: strings.Repeat("b", 40)}, want: "stale_commit"},
		{name: "current head", job: bridgepolicy.WebhookJob{Repo: testRepo, DeliveryID: "d1", HeadSHA: testHeadSHA, CurrentHeadSHA: testHeadSHA}, want: "live_mode"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d := policy.Decide(tt.job)
			if d.Reason != tt.want {
				t.Fatalf("decision = %+v, want reason %q", d, tt.want)
			}
			if tt.want != "live_mode" && d.Selected {
				t.Fatalf("unsafe decision selected: %+v", d)
			}
		})
	}

	shadow := &bridgepolicy.CanaryPolicy{DispatchMode: bridgepolicy.ModeShadow, CanaryPercent: 100, Selectors: []bridgepolicy.CanarySelector{{Name: "ci", Repos: []string{testRepo}}}}
	if d := shadow.Decide(bridgepolicy.WebhookJob{Repo: testRepo, DeliveryID: "d1"}); !d.Selected {
		t.Fatalf("shadow observation must not require deployment freshness metadata: %+v", d)
	}
}

func TestRouteCheck(t *testing.T) {
	policy := canaryPolicyPath(t, "canary", 50)
	inID := deliveryWithBucket(t, 50, true)
	outID := deliveryWithBucket(t, 50, false)

	code, out, _ := invoke(t, []string{
		"route-check", "--policy", policy,
		"--repo", testRepo, "--labels", "ci,build", "--delivery-id", inID,
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	r := decodeRoute(t, out)
	if !r.Selected || r.Reason != "canary_bucket_selected" || r.Selector != "ci" || r.Bucket != bridgepolicy.BucketFor(testRepo, inID) {
		t.Fatalf("route result = %+v", r)
	}

	code, out, _ = invoke(t, []string{
		"route-check", "--policy", policy,
		"--repo", testRepo, "--labels", "ci", "--delivery-id", outID,
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	if r := decodeRoute(t, out); r.Selected || r.Reason != "canary_bucket_skipped" {
		t.Fatalf("route result = %+v", r)
	}

	// Unmatched repo.
	code, out, _ = invoke(t, []string{
		"route-check", "--policy", policy,
		"--repo", "other/repo", "--delivery-id", inID,
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	if r := decodeRoute(t, out); r.Selected || r.Reason != "no_selector_match" || r.Selector != "" {
		t.Fatalf("unmatched route result = %+v", r)
	}

	// Missing required inputs.
	for _, args := range [][]string{
		{"route-check"},
		{"route-check", "--policy", policy},
		{"route-check", "--policy", policy, "--repo", testRepo},
		{"route-check", "--delivery-id", "x"},
		{"route-check", "--policy", policy, "--repo", testRepo, "--delivery-id", "x", "extra"},
		{"route-check", "--policy", "/nonexistent", "--repo", testRepo, "--delivery-id", "x"},
	} {
		if code, _, _ := invoke(t, args, nil); code == 0 {
			t.Fatalf("route-check %v unexpectedly succeeded", args)
		}
	}
}

func TestRouteCheckPayload(t *testing.T) {
	policy := canaryPolicyPath(t, "live", 100)
	payload := writeFile(t, "payload.json", `{"repo":"org/repo","labels":["ci"],"delivery_id":"pay-1","head_sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","current_head_sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`)

	code, out, _ := invoke(t, []string{"route-check", "--policy", policy, "--payload", payload}, nil)
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	if r := decodeRoute(t, out); !r.Selected || r.DeliveryID != "pay-1" {
		t.Fatalf("payload route = %+v", r)
	}

	// Stdin payload plus flag overrides.
	stdin := strings.NewReader(`{"repository":{"full_name":"Org/Repo"},"labels":[{"name":"ci"}],"deliveryId":"gh-9","head_sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","current_head_sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}`)
	code, out, _ = invoke(t, []string{
		"route-check", "--policy", policy, "--payload", "-",
		"--repo", "other/repo", "--labels", "", "--delivery-id", "override-1",
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, stdin)
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	r := decodeRoute(t, out)
	if r.Repo != "other/repo" || r.DeliveryID != "override-1" || r.Selected {
		t.Fatalf("override route = %+v (want unmatched other/repo)", r)
	}

	// Payload errors.
	for _, tt := range []struct {
		name    string
		payload string
		stdin   string
	}{
		{"bad json", writeFile(t, "badp.json", "{"), ""},
		{"missing file", filepath.Join(t.TempDir(), "none.json"), ""},
		{"empty stdin", "-", ""},
		{"missing delivery", "-", `{"repo":"org/repo"}`},
		{"missing repo", "-", `{"delivery_id":"d1"}`},
		{"bad labels", "-", `{"repo":"org/repo","labels":{"x":1},"delivery_id":"d1"}`},
		{"bad repo type", "-", `{"repo":42,"delivery_id":"d1"}`},
		{"empty repo object", "-", `{"repo":{"full_name":""},"delivery_id":"d1"}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var in io.Reader
			if tt.stdin != "" || tt.payload == "-" {
				in = strings.NewReader(tt.stdin)
			}
			code, _, _ := invoke(t, []string{"route-check", "--policy", policy, "--payload", tt.payload}, in)
			if code == 0 {
				t.Fatal("expected failure")
			}
		})
	}
}

// dispatchRecorder captures requests for assertions.

func TestInitAndValidateCanary(t *testing.T) {
	dir := t.TempDir()
	code, out, errb := invoke(t, []string{
		"init",
		"--repo", "GroepOnline/sample-repo",
		"--labels", "self-hosted,linux",
		"--out-dir", dir,
	}, nil)
	if code != 0 || !strings.Contains(out, "canary-policy.json") || !strings.Contains(out, "bridge-webhook.json") {
		t.Fatalf("init failed: code=%d out=%q err=%q", code, out, errb)
	}
	policyPath := filepath.Join(dir, "canary-policy.json")
	code, out, errb = invoke(t, []string{"validate-canary", "--policy", policyPath}, nil)
	if code != 0 || !strings.Contains(out, "valid canary policy") {
		t.Fatalf("validate-canary failed on init output: code=%d out=%q err=%q", code, out, errb)
	}
}
