package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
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
	for i := 0; i < 100000; i++ {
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
	for i := 0; i < 100; i++ {
		if got := bridgepolicy.BucketFor(testRepo, "delivery-1"); got != first {
			t.Fatalf("bucket not deterministic: %d vs %d", got, first)
		}
	}
	seen := map[int]bool{}
	for i := 0; i < 2000; i++ {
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
type dispatchRecorder struct {
	requests       []recordedRequest
	policyRequests int
	status         int
	body           string
	controlMode    string
}

type recordedRequest struct {
	Method string
	Path   string
	Query  string
	Header http.Header
	Body   []byte
}

func newDispatchServer(t *testing.T, rec *dispatchRecorder) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/v1/control/policy") {
			rec.policyRequests++
			mode := rec.controlMode
			if mode == "" {
				mode = "shadow"
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"dispatch_mode":"` + mode + `"}`))
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
		}
		rec.requests = append(rec.requests, recordedRequest{
			Method: r.Method,
			Path:   r.URL.Path,
			Query:  r.URL.RawQuery,
			Header: r.Header.Clone(),
			Body:   body,
		})
		w.WriteHeader(rec.status)
		_, _ = w.Write([]byte(rec.body))
	}))
}

func TestDispatchDryRunSelected(t *testing.T) {
	policy := canaryPolicyPath(t, "live", 100)
	rec := &dispatchRecorder{status: http.StatusOK, body: `{"ok":true}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	t.Setenv(bridgecontrol.EnvAuthToken, "sekret-token-123")

	inID := deliveryWithBucket(t, 100, true)
	code, out, _ := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy, "--endpoint", server.URL,
		"--repo", testRepo, "--labels", "ci", "--delivery-id", inID,
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
		"--workflow", "ChefStatus CI", "--job", "test-build",
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d out=%q", code, out)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("expected 1 request, got %d", len(rec.requests))
	}
	req := rec.requests[0]
	if req.Method != http.MethodPost {
		t.Fatalf("method = %s", req.Method)
	}
	if !strings.Contains(req.Query, "dry_run=true") {
		t.Fatalf("query = %q missing dry_run=true", req.Query)
	}
	if got := req.Header.Get("User-Agent"); !strings.HasPrefix(got, "chefgroep-exec-bridge/") {
		t.Fatalf("User-Agent = %q", got)
	}
	if got := req.Header.Get("Idempotency-Key"); got != inID {
		t.Fatalf("Idempotency-Key = %q; want %q", got, inID)
	}
	if got := req.Header.Get("Authorization"); got != "Bearer sekret-token-123" {
		t.Fatalf("Authorization = %q", got)
	}
	if got := req.Header.Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q", got)
	}
	var body bridgecontrol.DispatchBody
	if err := json.Unmarshal(req.Body, &body); err != nil {
		t.Fatalf("request body not JSON: %v", err)
	}
	if body.Kind != bridgecontrol.DispatchKind || body.Repo != testRepo || body.DeliveryID != inID || body.Decision.Mode != "live" {
		t.Fatalf("dispatch body = %+v", body)
	}
	if body.HeadSHA != testHeadSHA || body.CurrentHeadSHA != testHeadSHA {
		t.Fatalf("dispatch body missing freshness evidence: %+v", body)
	}
	if body.Workflow != "ChefStatus CI" || body.JobName != "test-build" {
		t.Fatalf("dispatch body missing job identity evidence: %+v", body)
	}

	var report bridgecontrol.DispatchReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("report not JSON: %v\n%s", err, out)
	}
	if !report.Dispatched || report.HTTPStatus != 200 || report.DryRun != true || report.IdempotencyKey != inID {
		t.Fatalf("report = %+v", report)
	}
}

func TestDispatchDryRunUsesStableWorkflowIdentityWithoutDeliveryID(t *testing.T) {
	policy := canaryPolicyPath(t, "live", 100)
	rec := &dispatchRecorder{status: http.StatusOK, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", `,"current_head_sha":"`+testHeadSHA+`"`))

	code, out, _ := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy, "--endpoint", server.URL, "--payload", payload,
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d out=%q", code, out)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("expected 1 request, got %d", len(rec.requests))
	}
	want := "github-workflow-job:org/repo:123:456:2"
	if got := rec.requests[0].Header.Get("Idempotency-Key"); got != want {
		t.Fatalf("Idempotency-Key=%q want %q", got, want)
	}
	var report bridgecontrol.DispatchReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.IdempotencyKey != want {
		t.Fatalf("report idempotency=%q want %q", report.IdempotencyKey, want)
	}
}

func TestDispatchDryRunEndpointQueryMerge(t *testing.T) {
	t.Setenv(bridgecontrol.EnvAuthToken, "")
	policy := canaryPolicyPath(t, "live", 100)
	rec := &dispatchRecorder{status: http.StatusAccepted, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()

	code, _, _ := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy,
		"--endpoint", server.URL + "/v1/control/jobs?existing=1",
		"--repo", testRepo, "--labels", "ci", "--delivery-id", "q-1",
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("requests = %d", len(rec.requests))
	}
	q := rec.requests[0].Query
	if !strings.Contains(q, "dry_run=true") || !strings.Contains(q, "existing=1") {
		t.Fatalf("query = %q", q)
	}
	if got := rec.requests[0].Header.Get("Authorization"); got != "" {
		t.Fatalf("unexpected Authorization header %q", got)
	}
}

func TestDispatchDryRunEnvEndpoint(t *testing.T) {
	policy := canaryPolicyPath(t, "live", 100)
	rec := &dispatchRecorder{status: http.StatusOK, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	t.Setenv(bridgecontrol.EnvControlEndpoint, server.URL)
	t.Setenv(bridgecontrol.EnvAuthToken, "")

	code, _, _ := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy,
		"--repo", testRepo, "--labels", "ci", "--delivery-id", "env-1",
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("requests = %d", len(rec.requests))
	}
}

func TestDispatchDryRunGating(t *testing.T) {
	for _, tt := range []struct {
		name    string
		mode    string
		percent int
		inSlice bool
		wantReq bool
	}{
		{"live matched", "live", 0, true, true},
		{"canary in slice", "canary", 50, true, true},
		{"canary out slice", "canary", 50, false, false},
		{"canary zero percent", "canary", 0, true, false},
		{"canary full percent", "canary", 100, false, true},
		{"shadow in slice", "shadow", 50, true, false},
		{"shadow out slice", "shadow", 50, false, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			policy := canaryPolicyPath(t, tt.mode, tt.percent)
			rec := &dispatchRecorder{status: http.StatusOK, body: `{}`}
			server := newDispatchServer(t, rec)
			defer server.Close()
			delivery := "gate-delivery"
			if tt.percent > 0 && tt.percent < 100 {
				delivery = deliveryWithBucket(t, tt.percent, tt.inSlice)
			}
			code, out, _ := invoke(t, []string{
				"dispatch-dryrun", "--policy", policy, "--endpoint", server.URL,
				"--repo", testRepo, "--labels", "ci", "--delivery-id", delivery,
				"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
			}, nil)
			if code != 0 {
				t.Fatalf("code=%d out=%q", code, out)
			}
			if got := len(rec.requests) > 0; got != tt.wantReq {
				t.Fatalf("requests sent = %v; want %v", got, tt.wantReq)
			}
			var report bridgecontrol.DispatchReport
			if err := json.Unmarshal([]byte(out), &report); err != nil {
				t.Fatalf("report not JSON: %v", err)
			}
			if report.Dispatched != tt.wantReq || !report.DryRun {
				t.Fatalf("report = %+v", report)
			}
			if !tt.wantReq && report.DispatchReason == "" {
				t.Fatalf("missing dispatch_reason in %+v", report)
			}
		})
	}
}

func admissionSelectors(handoff string) string {
	return fmt.Sprintf(`[{"name":"ci","repos":["org/repo"],"labels":["ci"],"label_mode":"all","admission":{"tenant_id":"chefgroep","pool_id":"polp_01KE5Q86002G7PT7N53C4F5A0S","source_id":"src_01KE5Q8600YP1F1M7WM20HANKA","profile_id":"prf_01KE5Q8600YP1F1M7WM20HANKA","priority":10,"trust_tier":"untrusted_ephemeral_ci","handoff_mode":%q,"estimated_units":900,"budget_id":"bud_01KE5Q8600YP1F1M7WM20HANKA"}}]`, handoff)
}

func admissionPolicyPath(t *testing.T, mode, handoff string) string {
	t.Helper()
	return writeFile(t, "canary-admission.json", policyWithVersion("1.2", mode, 100, admissionSelectors(handoff)))
}

func workflowJobAdmissionPayload(action, status, extra string) string {
	if status == "" {
		status = action
	}
	return fmt.Sprintf(`{"action":%q,"repository":{"full_name":"org/repo"}%s,"workflow_job":{"id":456,"run_id":123,"run_attempt":2,"status":%q,"workflow_name":"CI","name":"test-build","labels":["ci"],"head_sha":"%s"}}`,
		action, extra, status, testHeadSHA)
}

func TestWorkflowJobConflictingIdentityFailsClosed(t *testing.T) {
	payload := workflowJobAdmissionPayload("queued", "", `,"run_id":999`)
	var j bridgepolicy.WebhookJob
	if err := json.Unmarshal([]byte(payload), &j); err == nil || !strings.Contains(err.Error(), "conflicting workflow_job run_id") {
		t.Fatalf("err=%v, want conflicting run_id rejection", err)
	}
}

func TestDispatchAdmissionSelectedShadowPostsCanonicalJob(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))

	code, out, errb := invoke(t, []string{
		"dispatch-admission", "--policy", policy, "--endpoint", server.URL + "/v1/control/jobs?existing=1",
		"--payload", payload,
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d stdout=%q stderr=%q", code, out, errb)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("requests=%d, want 1", len(rec.requests))
	}
	req := rec.requests[0]
	if req.Method != http.MethodPost || req.Path != "/v1/control/jobs" {
		t.Fatalf("request %s %s", req.Method, req.Path)
	}
	if strings.Contains(req.Query, "dry_run") || !strings.Contains(req.Query, "existing=1") || !strings.Contains(req.Query, "expected_dispatch_mode=shadow") {
		t.Fatalf("query=%q", req.Query)
	}
	wantKey := "github-workflow-job:org/repo:123:456:2"
	if got := req.Header.Get("Idempotency-Key"); got != wantKey {
		t.Fatalf("Idempotency-Key=%q want %q", got, wantKey)
	}
	var body bridgecontrol.ControlJobBody
	if err := json.Unmarshal(req.Body, &body); err != nil {
		t.Fatalf("canonical job body not JSON: %v", err)
	}
	if body.TenantID != "chefgroep" || body.PoolID != "polp_01KE5Q86002G7PT7N53C4F5A0S" || body.SourceID != "src_01KE5Q8600YP1F1M7WM20HANKA" || body.ProfileID != "prf_01KE5Q8600YP1F1M7WM20HANKA" {
		t.Fatalf("body ids=%+v", body)
	}
	if body.HandoffMode != "jit_ephemeral" || body.EstimatedUnits != 900 || body.Priority != 10 || body.TrustTier != "untrusted_ephemeral_ci" || body.BudgetID == nil || *body.BudgetID != "bud_01KE5Q8600YP1F1M7WM20HANKA" {
		t.Fatalf("body=%+v", body)
	}
	if body.IdempotencyKey != wantKey {
		t.Fatalf("body idempotency=%q want %q", body.IdempotencyKey, wantKey)
	}
	var envelope map[string]any
	if err := json.Unmarshal(req.Body, &envelope); err != nil {
		t.Fatal(err)
	}
	for _, serverOwned := range []string{"id", "schema_version", "revision", "created_at", "updated_at", "state"} {
		if _, present := envelope[serverOwned]; present {
			t.Fatalf("bridge must not own envelope field %s: %v", serverOwned, envelope)
		}
	}
	var report bridgecontrol.AdmissionReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("report not JSON: %v", err)
	}
	if !report.Posted || report.HTTPStatus != http.StatusCreated || report.JobID != "job_01KE5Q8600YP1F1M7WM20HANKA" || report.IdempotencyKey != wantKey {
		t.Fatalf("report=%+v", report)
	}
}

func TestDispatchAdmissionInvalidSuccessResponseFailsClosed(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))
	for _, body := range []string{`{}`, `{"id":"not-a-job-id"}`} {
		t.Run(body, func(t *testing.T) {
			rec := &dispatchRecorder{status: http.StatusCreated, body: body}
			server := newDispatchServer(t, rec)
			defer server.Close()
			code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", payload}, nil)
			if code != 1 {
				t.Fatalf("code=%d want 1 out=%q", code, out)
			}
			if len(rec.requests) != 1 {
				t.Fatalf("requests=%d, want 1", len(rec.requests))
			}
			var report bridgecontrol.AdmissionReport
			if err := json.Unmarshal([]byte(out), &report); err != nil {
				t.Fatal(err)
			}
			if !report.Posted || report.JobID != "" || report.AdmissionReason != "admission_response_invalid" {
				t.Fatalf("report=%+v", report)
			}
		})
	}
}

func TestDispatchAdmissionTruncatedSuccessIsUnverified(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))
	prefix := `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`
	rec := &dispatchRecorder{status: http.StatusCreated, body: prefix + strings.Repeat(" ", bridgecontrol.MaxResponseBodyBytes)}
	server := newDispatchServer(t, rec)
	defer server.Close()
	code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", payload}, nil)
	if code != 1 {
		t.Fatalf("code=%d want 1 out=%q", code, out)
	}
	var report bridgecontrol.AdmissionReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if !report.ResponseTruncated || report.JobID != "" || report.AdmissionReason != "admission_post_unverified" {
		t.Fatalf("report=%+v", report)
	}
}

func TestDispatchAdmissionServerRejectionIsFailClosed(t *testing.T) {
	var sawPOST atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/v1/control/policy") {
			_, _ = w.Write([]byte(`{"dispatch_mode":"shadow"}`))
			return
		}
		sawPOST.Store(true)
		http.Error(w, `{"code":"ERR_UNPROCESSABLE"}`, http.StatusUnprocessableEntity)
	}))
	defer server.Close()

	policy := admissionPolicyPath(t, string(bridgepolicy.ModeShadow), "jit_ephemeral")
	var stdout, stderr bytes.Buffer
	code := run([]string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", "-"}, strings.NewReader(workflowJobAdmissionPayload("queued", "", "")), &stdout, &stderr)
	if code == 0 {
		t.Fatalf("code=0 stderr=%s", stderr.String())
	}
	if !sawPOST.Load() {
		t.Fatal("expected canonical admission POST")
	}
	var report bridgecontrol.AdmissionReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("report json: %v (%q)", err, stdout.String())
	}
	if !report.Posted || report.HTTPStatus != http.StatusUnprocessableEntity || report.AdmissionReason != "admission_rejected" {
		t.Fatalf("report=%+v", report)
	}
}

func TestDispatchAdmissionTransportFailureDoesNotClaimPost(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/v1/control/policy") {
			_, _ = w.Write([]byte(`{"dispatch_mode":"shadow"}`))
			return
		}
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			t.Errorf("test response writer cannot hijack connection")
			return
		}
		conn, _, err := hijacker.Hijack()
		if err != nil {
			t.Errorf("hijack admission POST connection: %v", err)
			return
		}
		_ = conn.Close()
	}))
	defer server.Close()

	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))
	code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", payload}, nil)
	if code == 0 {
		t.Fatalf("code=0 stdout=%q", out)
	}
	var report bridgecontrol.AdmissionReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("report json: %v (%q)", err, out)
	}
	if report.Posted || report.AdmissionReason != "admission_post_unverified" {
		t.Fatalf("report=%+v", report)
	}
}

func TestDispatchAdmissionBaseEndpointUsesCanonicalJobsPath(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))

	code, out, errb := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", payload}, nil)
	if code != 0 {
		t.Fatalf("code=%d stdout=%q stderr=%q", code, out, errb)
	}
	if len(rec.requests) != 1 || rec.requests[0].Path != "/v1/control/jobs" {
		t.Fatalf("requests=%+v", rec.requests)
	}
}

func TestDispatchAdmissionRejectsDryRunEndpoint(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))

	code, _, errb := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL + "/v1/control/jobs?dry_run=true", "--payload", payload}, nil)
	if code == 0 {
		t.Fatal("expected dry_run endpoint rejection")
	}
	if len(rec.requests) != 0 {
		t.Fatal("dry_run endpoint must not receive admission POST")
	}
	if !strings.Contains(errb, "dry_run") {
		t.Fatalf("stderr=%q, want dry_run rejection", errb)
	}
}

func TestDispatchAdmissionSkipsNonQueuedLifecycle(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("completed", "", ""))

	code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", payload}, nil)
	if code != 0 {
		t.Fatalf("code=%d out=%q", code, out)
	}
	if len(rec.requests) != 0 {
		t.Fatal("non-queued lifecycle must not post admission")
	}
	var report bridgecontrol.AdmissionReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.Posted || report.AdmissionReason != "lifecycle_not_queued" {
		t.Fatalf("report=%+v", report)
	}
}

func TestDispatchAdmissionFailClosedInput(t *testing.T) {
	for _, tt := range []struct {
		name    string
		payload string
		want    string
	}{
		{"missing action", strings.Replace(workflowJobAdmissionPayload("queued", "", ""), `"action":"queued",`, ``, 1), "lifecycle_missing"},
		{"unsupported action", workflowJobAdmissionPayload("custom", "", ""), "lifecycle_invalid"},
		{"action status conflict", workflowJobAdmissionPayload("queued", "in_progress", ""), "lifecycle_conflict"},
		{"missing queued status", strings.Replace(workflowJobAdmissionPayload("queued", "", ""), `"status":"queued",`, ``, 1), "lifecycle_missing"},
		{"missing run identity", strings.Replace(workflowJobAdmissionPayload("queued", "", `,"delivery_id":"redelivery-1"`), `"run_id":123,`, `"run_id":0,`, 1), "run_identity_missing"},
		{"missing head sha", strings.Replace(workflowJobAdmissionPayload("queued", "", ""), `"head_sha":"`+testHeadSHA+`"`, `"head_sha":""`, 1), "run_identity_missing"},
		{"uppercase head sha", strings.Replace(workflowJobAdmissionPayload("queued", "", ""), testHeadSHA, strings.ToUpper(testHeadSHA), 1), "run_identity_missing"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
			rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
			server := newDispatchServer(t, rec)
			defer server.Close()
			payload := writeFile(t, "payload.json", tt.payload)
			code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", payload}, nil)
			if code == 0 {
				t.Fatalf("expected failure, stdout=%q", out)
			}
			if len(rec.requests) != 0 {
				t.Fatal("invalid input must not post admission")
			}
			var report bridgecontrol.AdmissionReport
			if err := json.Unmarshal([]byte(out), &report); err != nil {
				t.Fatal(err)
			}
			if report.Posted || report.AdmissionReason != tt.want {
				t.Fatalf("report=%+v want reason %q", report, tt.want)
			}
		})
	}
}

func TestDispatchAdmissionMappingAndShadowSafety(t *testing.T) {
	payloadJSON := workflowJobAdmissionPayload("queued", "", "")
	for _, tt := range []struct {
		name     string
		policy   string
		wantCode int
		reason   string
	}{
		{"mapping missing", canaryPolicyPath(t, "shadow", 100), 1, "admission_mapping_missing"},
		{"non ephemeral shadow", admissionPolicyPath(t, "shadow", "external-ci"), 1, "shadow_handoff_blocked"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
			server := newDispatchServer(t, rec)
			defer server.Close()
			payload := writeFile(t, "payload.json", payloadJSON)
			code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", tt.policy, "--endpoint", server.URL, "--payload", payload}, nil)
			if code != tt.wantCode {
				t.Fatalf("code=%d want %d out=%q", code, tt.wantCode, out)
			}
			if len(rec.requests) != 0 {
				t.Fatal("unsafe/unmapped admission must not post")
			}
			var report bridgecontrol.AdmissionReport
			if err := json.Unmarshal([]byte(out), &report); err != nil {
				t.Fatal(err)
			}
			if report.AdmissionReason != tt.reason {
				t.Fatalf("reason=%q want %q report=%+v", report.AdmissionReason, tt.reason, report)
			}
		})
	}
}

func TestDispatchAdmissionControlPolicyMismatchBlocksPost(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{"id":"job_01KE5Q8600YP1F1M7WM20HANKA"}`, controlMode: "live"}
	server := newDispatchServer(t, rec)
	defer server.Close()
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))

	code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL, "--payload", payload}, nil)
	if code == 0 {
		t.Fatalf("code=0 stdout=%q", out)
	}
	if len(rec.requests) != 0 {
		t.Fatalf("mismatched control policy received %d admission POSTs", len(rec.requests))
	}
	if rec.policyRequests != 1 {
		t.Fatalf("policy requests=%d, want exact preflight read", rec.policyRequests)
	}
	var report bridgecontrol.AdmissionReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.Posted || report.AdmissionReason != "control_policy_dispatch_mismatch" || report.ControlDispatchMode != "live" {
		t.Fatalf("report=%+v", report)
	}
}

func TestDispatchAdmissionCustomProxyWithoutCanonicalPathFailsClosed(t *testing.T) {
	policy := admissionPolicyPath(t, "shadow", "jit_ephemeral")
	rec := &dispatchRecorder{status: http.StatusCreated, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	payload := writeFile(t, "payload.json", workflowJobAdmissionPayload("queued", "", ""))

	code, out, _ := invoke(t, []string{"dispatch-admission", "--policy", policy, "--endpoint", server.URL + "/proxy/jobs", "--payload", payload}, nil)
	if code == 0 {
		t.Fatalf("code=0 stdout=%q", out)
	}
	if len(rec.requests) != 0 || rec.policyRequests != 0 {
		t.Fatalf("unverifiable proxy received traffic: posts=%+v policyReads=%d", rec.requests, rec.policyRequests)
	}
	var report bridgecontrol.AdmissionReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.AdmissionReason != "control_policy_endpoint_unverified" {
		t.Fatalf("report=%+v", report)
	}
}

func TestAdmissionEndpointRejectsConflictingExpectedDispatchMode(t *testing.T) {
	if _, err := bridgecontrol.AdmissionEndpointWithExpectedDispatchMode("http://control.example/v1/control/jobs?expected_dispatch_mode=live", bridgepolicy.ModeShadow); err == nil || !strings.Contains(err.Error(), "conflicts") {
		t.Fatalf("err=%v, want conflicting expected_dispatch_mode rejection", err)
	}
	got, err := bridgecontrol.AdmissionEndpointWithExpectedDispatchMode("http://control.example/v1/control/jobs?existing=1", bridgepolicy.ModeShadow)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "expected_dispatch_mode=shadow") || !strings.Contains(got, "existing=1") {
		t.Fatalf("endpoint=%q", got)
	}
}

func TestPostControlJSONDoesNotFollowRedirectWithToken(t *testing.T) {
	token := "redirect-secret-token"
	t.Setenv(bridgecontrol.EnvAuthToken, token)
	var redirectedHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectedHits.Add(1)
		if got := r.Header.Get("Authorization"); got != "" {
			t.Errorf("redirect target received Authorization header")
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer server.Close()

	resp, err := bridgecontrol.PostControlJSON(context.Background(), "test-redirect", server.URL, map[string]string{"probe": "true"}, "idem-redirect", mustControlClient(t, time.Second), io.Discard)
	if err != nil {
		t.Fatalf("redirect response should surface as response, not transport error: %v", err)
	}
	if resp.Status != http.StatusTemporaryRedirect {
		t.Fatalf("status=%d, want unfollowed 307", resp.Status)
	}
	if redirectedHits.Load() != 0 {
		t.Fatalf("redirect target received %d requests", redirectedHits.Load())
	}
}

func TestAdmissionPolicyValidation(t *testing.T) {
	valid := admissionSelectors("jit_ephemeral")
	for _, tt := range []struct {
		name      string
		version   string
		selectors string
		want      string
	}{
		{"valid v2", "1.2", valid, ""},
		{"admission requires v2", "1.1", valid, "requires schema_version"},
		{"bad pool", "1.2", strings.Replace(valid, "polp_01KE5Q86002G7PT7N53C4F5A0S", "pool-ci-ephemeral-x64", 1), "pool_id"},
		{"missing tenant", "1.2", strings.Replace(valid, `"tenant_id":"chefgroep"`, `"tenant_id":""`, 1), "tenant_id"},
		{"bad handoff", "1.2", strings.Replace(valid, `"handoff_mode":"jit_ephemeral"`, `"handoff_mode":"bogus"`, 1), "handoff_mode"},
		{"zero units", "1.2", strings.Replace(valid, `"estimated_units":900`, `"estimated_units":0`, 1), "estimated_units"},
		{"cd needs impact", "1.2", admissionSelectors("cd"), "canonical impact evidence"},
		{"bad budget", "1.2", strings.Replace(valid, "bud_01KE5Q8600YP1F1M7WM20HANKA", "budget-ci", 1), "budget_id"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			path := writeFile(t, "policy.json", policyWithVersion(tt.version, "shadow", 100, tt.selectors))
			_, err := bridgepolicy.LoadCanaryPolicy(path)
			if tt.want == "" {
				if err != nil {
					t.Fatalf("valid policy rejected: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err=%v want substring %q", err, tt.want)
			}
		})
	}
}

func TestWorkflowJobStableIdentityNormalization(t *testing.T) {
	var j bridgepolicy.WebhookJob
	payload := workflowJobAdmissionPayload("queued", "", `,"delivery_id":"redelivery-1"`)
	if err := json.Unmarshal([]byte(payload), &j); err != nil {
		t.Fatal(err)
	}
	if j.Action != "queued" || j.Status != "queued" || j.RunID != 123 || j.RunAttempt != 2 || j.WorkflowJobID != 456 {
		t.Fatalf("normalized identity=%+v", j)
	}
	j.DeliveryID = "first-delivery"
	first := bridgepolicy.RolloutIdentity(j)
	j.DeliveryID = "redelivered"
	if bridgepolicy.RolloutIdentity(j) != first {
		t.Fatalf("redelivery changed rollout identity: %q vs %q", first, bridgepolicy.RolloutIdentity(j))
	}
	if got := bridgecontrol.AdmissionIdempotencyKey(j); got != "github-workflow-job:org/repo:123:456:2" {
		t.Fatalf("idempotency key=%q", got)
	}
}

func TestDispatchRollbackToShadowWithinFailoverBudget(t *testing.T) {
	policyPath := filepath.Join(t.TempDir(), "canary.json")
	if err := os.WriteFile(policyPath, []byte(policyWith("live", 100, defaultSelectors())), 0o600); err != nil {
		t.Fatal(err)
	}
	rec := &dispatchRecorder{status: http.StatusOK, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	args := []string{
		"dispatch-dryrun", "--policy", policyPath, "--endpoint", server.URL,
		"--repo", testRepo, "--labels", "ci", "--delivery-id", "rollback-delivery",
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}
	if code, out, _ := invoke(t, args, nil); code != 0 {
		t.Fatalf("initial live dry-run code=%d out=%q", code, out)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("initial live dry-run requests=%d, want 1", len(rec.requests))
	}

	started := time.Now()
	if err := os.WriteFile(policyPath, []byte(policyWith("shadow", 100, defaultSelectors())), 0o600); err != nil {
		t.Fatal(err)
	}
	code, out, _ := invoke(t, args, nil)
	if code != 0 {
		t.Fatalf("shadow rollback dry-run code=%d out=%q", code, out)
	}
	rollbackDuration := time.Since(started)
	if rollbackDuration >= 15*time.Second {
		t.Fatalf("rollback took %s, outside the 15s failover budget", rollbackDuration)
	}
	if len(rec.requests) != 1 {
		t.Fatalf("rollback sent %d additional requests", len(rec.requests)-1)
	}
	var report bridgecontrol.DispatchReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("rollback report not JSON: %v", err)
	}
	if report.Dispatched || report.DispatchReason != "shadow_mode" {
		t.Fatalf("rollback report = %+v", report)
	}
}

func TestDispatchDryRunUnmatched(t *testing.T) {
	policy := canaryPolicyPath(t, "live", 100)
	rec := &dispatchRecorder{status: http.StatusOK, body: `{}`}
	server := newDispatchServer(t, rec)
	defer server.Close()

	code, out, _ := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy, "--endpoint", server.URL,
		"--repo", "other/repo", "--delivery-id", "u-1",
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	if len(rec.requests) != 0 {
		t.Fatal("unmatched delivery must not dispatch")
	}
	var report bridgecontrol.DispatchReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if report.Dispatched || report.DispatchReason != "no_selector_match" {
		t.Fatalf("report = %+v", report)
	}
}

func TestDispatchDryRunHTTPError(t *testing.T) {
	policy := canaryPolicyPath(t, "live", 100)
	token := "super-secret-token"
	rec := &dispatchRecorder{status: http.StatusInternalServerError, body: `{"error":"upstream echoed ` + token + `"}`}
	server := newDispatchServer(t, rec)
	defer server.Close()
	t.Setenv(bridgecontrol.EnvAuthToken, token)

	code, out, errb := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy, "--endpoint", server.URL,
		"--repo", testRepo, "--labels", "ci", "--delivery-id", "err-1",
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, nil)
	if code == 0 {
		t.Fatal("expected non-zero exit on HTTP 500")
	}
	if strings.Contains(out, token) || strings.Contains(errb, token) {
		t.Fatalf("token leaked: stdout=%q stderr=%q", out, errb)
	}
	var report bridgecontrol.DispatchReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("report not JSON: %v", err)
	}
	if report.HTTPStatus != 500 || !strings.Contains(report.ResponseBody, "[redacted]") {
		t.Fatalf("report = %+v", report)
	}
}

func TestDispatchDryRunTruncatedResponse(t *testing.T) {
	policy := canaryPolicyPath(t, "live", 100)
	big := strings.Repeat("x", bridgecontrol.MaxResponseBodyBytes+100)
	rec := &dispatchRecorder{status: http.StatusOK, body: big}
	server := newDispatchServer(t, rec)
	defer server.Close()

	code, out, _ := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy, "--endpoint", server.URL,
		"--repo", testRepo, "--labels", "ci", "--delivery-id", "big-1",
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, nil)
	if code != 0 {
		t.Fatalf("code=%d", code)
	}
	var report bridgecontrol.DispatchReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatal(err)
	}
	if !report.ResponseTruncated || len(report.ResponseBody) != bridgecontrol.MaxResponseBodyBytes {
		t.Fatalf("truncation flags wrong: truncated=%v len=%d", report.ResponseTruncated, len(report.ResponseBody))
	}
}

func TestDispatchDryRunTransportError(t *testing.T) {
	policy := canaryPolicyPath(t, "live", 100)
	token := "leak-check-token"
	t.Setenv(bridgecontrol.EnvAuthToken, token)

	// Port 1 is reserved and refuses connections.
	code, _, errb := invoke(t, []string{
		"dispatch-dryrun", "--policy", policy, "--endpoint", "http://127.0.0.1:1",
		"--repo", testRepo, "--labels", "ci", "--delivery-id", "net-1", "--timeout", "2s",
		"--head-sha", testHeadSHA, "--current-head-sha", testHeadSHA,
	}, nil)
	if code == 0 {
		t.Fatal("expected transport failure")
	}
	if strings.Contains(errb, token) {
		t.Fatalf("token leaked into stderr: %q", errb)
	}
}

func TestDispatchDryRunBadInputs(t *testing.T) {
	t.Setenv(bridgecontrol.EnvControlEndpoint, "")
	t.Setenv(bridgecontrol.EnvAuthToken, "")
	policy := canaryPolicyPath(t, "live", 100)
	for _, tt := range []struct {
		name string
		args []string
	}{
		{"no policy", []string{"dispatch-dryrun", "--endpoint", "http://x", "--repo", testRepo, "--delivery-id", "d"}},
		{"no endpoint", []string{"dispatch-dryrun", "--policy", policy, "--repo", testRepo, "--delivery-id", "d"}},
		{"bad scheme", []string{"dispatch-dryrun", "--policy", policy, "--endpoint", "ftp://x", "--repo", testRepo, "--delivery-id", "d"}},
		{"no host", []string{"dispatch-dryrun", "--policy", policy, "--endpoint", "http://", "--repo", testRepo, "--delivery-id", "d"}},
		{"unparseable url", []string{"dispatch-dryrun", "--policy", policy, "--endpoint", "http://[::1", "--repo", testRepo, "--delivery-id", "d"}},
		{"missing delivery", []string{"dispatch-dryrun", "--policy", policy, "--endpoint", "http://x", "--repo", testRepo}},
		{"extra arg", []string{"dispatch-dryrun", "--policy", policy, "--endpoint", "http://x", "--repo", testRepo, "--delivery-id", "d", "zzz"}},
		{"bad flag", []string{"dispatch-dryrun", "--bogus"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			code, _, _ := invoke(t, tt.args, nil)
			if code == 0 {
				t.Fatal("expected failure")
			}
		})
	}
}

func TestDispatchSkipReason(t *testing.T) {
	if got := bridgecontrol.DispatchSkipReason(bridgepolicy.RouteDecision{Reason: "canary_bucket_skipped"}, bridgepolicy.ModeCanary); got != "canary_bucket_skipped" {
		t.Fatalf("got %q", got)
	}
	if got := bridgecontrol.DispatchSkipReason(bridgepolicy.RouteDecision{Selected: true, Reason: "shadow_observe_selected"}, bridgepolicy.ModeShadow); got != "shadow_mode" {
		t.Fatalf("got %q", got)
	}
}

func TestRedact(t *testing.T) {
	if bridgecontrol.Redact("a b c", "") != "a b c" {
		t.Fatal("empty token must not alter text")
	}
	if got := bridgecontrol.Redact("token=abc123 end", "abc123"); got != "token=[redacted] end" {
		t.Fatalf("got %q", got)
	}
	for _, tt := range []struct {
		name string
		in   string
		want string
	}{
		{"http error form", `Post "https://user:secret@endpoint.example/v1/dispatch": dial tcp`, `Post "https://[redacted]@endpoint.example/v1/dispatch": dial tcp`},
		{"bare userinfo", "https://user:secret@host/path", "https://[redacted]@host/path"},
		{"no userinfo untouched", "https://endpoint.example/v1/dispatch", "https://endpoint.example/v1/dispatch"},
		{"token-only userinfo", "https://token@endpoint.example", "https://[redacted]@endpoint.example"},
		{"userinfo without password", "http://user@host/x", "http://[redacted]@host/x"},
		{"empty token still scrubs", "https://u:p@host", "https://[redacted]@host"},
	} {
		if got := bridgecontrol.Redact(tt.in, ""); got != tt.want {
			t.Errorf("%s: got %q want %q", tt.name, got, tt.want)
		}
		if got := bridgecontrol.RedactUserInfo(tt.in); got != tt.want {
			t.Errorf("%s (redactUserInfo): got %q want %q", tt.name, got, tt.want)
		}
	}
}

func TestSplitLabels(t *testing.T) {
	got := bridgepolicy.SplitLabels(" ci, build ,,test ")
	if len(got) != 3 || got[0] != "ci" || got[1] != "build" || got[2] != "test" {
		t.Fatalf("got %v", got)
	}
	if bridgepolicy.SplitLabels("") != nil {
		t.Fatal("empty input should yield nil")
	}
}

func TestDispatchURL(t *testing.T) {
	for _, tt := range []struct {
		in   string
		want string
	}{
		{"http://h:1/jobs", "http://h:1/jobs?dry_run=true"},
		{"http://h:1/jobs?a=1", "http://h:1/jobs?a=1&dry_run=true"},
		{"https://h:1/jobs?dry_run=false", "https://h:1/jobs?dry_run=true"},
	} {
		got, err := bridgecontrol.ControlEndpointURL(tt.in, true)
		if err != nil || got != tt.want {
			t.Fatalf("ControlEndpointURL(%q, true) = %q, %v; want %q", tt.in, got, err, tt.want)
		}
	}
	for _, bad := range []string{"", "ftp://x", "http://", "://nope", "not a url"} {
		if _, err := bridgecontrol.ControlEndpointURL(bad, true); err == nil {
			t.Fatalf("ControlEndpointURL(%q, true) unexpectedly succeeded", bad)
		}
	}
}

func TestWebhookJobUnmarshal(t *testing.T) {
	for _, tt := range []struct {
		name string
		json string
		want bridgepolicy.WebhookJob
	}{
		{"canonical", `{"repo":"a/b","labels":["x","y"],"delivery_id":"d","workflow":"CI","job":"test-build"}`, bridgepolicy.WebhookJob{Repo: "a/b", Labels: []string{"x", "y"}, DeliveryID: "d", Workflow: "CI", JobName: "test-build"}},
		{"github shape", `{"repository":{"full_name":"a/b"},"deliveryId":"d2","workflow_job":{"workflow_name":"ChefStatus CI","name":"migration-postgres-18","labels":["x"]}}`, bridgepolicy.WebhookJob{Repo: "a/b", Labels: []string{"x"}, DeliveryID: "d2", Workflow: "ChefStatus CI", JobName: "migration-postgres-18"}},
		{"repo object", `{"repo":{"full_name":"a/b"},"delivery_id":"d3"}`, bridgepolicy.WebhookJob{Repo: "a/b", DeliveryID: "d3"}},
		{"labels string", `{"repo":"a/b","labels":"solo","delivery_id":"d4"}`, bridgepolicy.WebhookJob{Repo: "a/b", Labels: []string{"solo"}, DeliveryID: "d4"}},
		{"labels null", `{"repo":"a/b","labels":null,"delivery_id":"d5"}`, bridgepolicy.WebhookJob{Repo: "a/b", DeliveryID: "d5"}},
		{"empty", `{}`, bridgepolicy.WebhookJob{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var j bridgepolicy.WebhookJob
			if err := json.Unmarshal([]byte(tt.json), &j); err != nil {
				t.Fatal(err)
			}
			if j.Repo != tt.want.Repo || j.DeliveryID != tt.want.DeliveryID || j.Workflow != tt.want.Workflow || j.JobName != tt.want.JobName {
				t.Fatalf("got %+v want %+v", j, tt.want)
			}
			if len(j.Labels) != len(tt.want.Labels) {
				t.Fatalf("labels = %v want %v", j.Labels, tt.want.Labels)
			}
			for i := range j.Labels {
				if j.Labels[i] != tt.want.Labels[i] {
					t.Fatalf("labels = %v want %v", j.Labels, tt.want.Labels)
				}
			}
		})
	}
}
