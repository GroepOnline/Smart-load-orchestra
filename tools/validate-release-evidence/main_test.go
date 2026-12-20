package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func loadWorkflowYAML(t *testing.T, relPath string) map[string]any {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("..", "..", relPath))
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	return doc
}

func TestTriggerScopeAndDraftGuards(t *testing.T) {
	wantTypes := []string{"opened", "synchronize", "reopened", "ready_for_review", "converted_to_draft"}
	for _, wf := range []string{".github/workflows/hygiene.yml", ".github/workflows/verify.yml"} {
		doc := loadWorkflowYAML(t, wf)
		onMap, ok := doc["on"].(map[string]any)
		if !ok {
			t.Fatalf("%s: missing on map", wf)
		}
		prMap, ok := onMap["pull_request"].(map[string]any)
		if !ok {
			t.Fatalf("%s: missing on.pull_request", wf)
		}
		rawTypes, _ := prMap["types"].([]any)
		if len(rawTypes) != len(wantTypes) {
			t.Fatalf("%s: types=%v want %v", wf, rawTypes, wantTypes)
		}
		for i, want := range wantTypes {
			if rawTypes[i] != want {
				t.Fatalf("%s: types[%d]=%v want %s", wf, i, rawTypes[i], want)
			}
		}
		conc, _ := doc["concurrency"].(map[string]any)
		if conc["cancel-in-progress"] != "${{ github.event_name == 'pull_request' }}" {
			t.Fatalf("%s: unexpected cancel-in-progress: %v", wf, conc["cancel-in-progress"])
		}
	}

	hygiene := loadWorkflowYAML(t, ".github/workflows/hygiene.yml")
	hJob := hygiene["jobs"].(map[string]any)["hygiene"].(map[string]any)
	if _, hasIf := hJob["if"]; hasIf {
		t.Fatal("hygiene job must not have an if condition")
	}
	firstStep := hJob["steps"].([]any)[0].(map[string]any)
	if firstStep["name"] != "Reject draft pull request" {
		t.Fatalf("unexpected first step: %v", firstStep["name"])
	}

	verify := loadWorkflowYAML(t, ".github/workflows/verify.yml")
	jobs := verify["jobs"].(map[string]any)
	if jobs["verify-cluster"].(map[string]any)["name"] != "verify-cluster" {
		t.Fatal("verify-cluster job name mismatch")
	}
	if jobs["verify-cluster-arm64"].(map[string]any)["name"] != "verify-cluster (arm64)" {
		t.Fatal("verify-cluster-arm64 job name mismatch")
	}
	const draftGuard = "${{ github.event_name != 'pull_request' || github.event.pull_request.draft == false }}"
	for _, key := range []string{"native-amd64", "native-arm64", "verify-cluster", "verify-cluster-arm64"} {
		if jobs[key].(map[string]any)["if"] != draftGuard {
			t.Fatalf("job %s missing draft guard", key)
		}
	}
}

func makePassingRunsJSONL(t *testing.T, sha string) string {
	t.Helper()
	var lines []string
	all := append(append([]string{}, verifyChecks...), "Structural hygiene")
	for i, name := range all {
		raw, err := json.Marshal(map[string]any{
			"id":         i + 1,
			"name":       name,
			"status":     "completed",
			"conclusion": "success",
			"head_sha":   sha,
			"app":        map[string]any{"slug": "github-actions"},
		})
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines, string(raw))
	}
	return strings.Join(lines, "\n") + "\n"
}

func TestCheckRunsValidation(t *testing.T) {
	passing := makePassingRunsJSONL(t, "candidate")
	var out, errOut bytes.Buffer
	if code := run([]string{"--target-sha", "candidate", "--check-runs"}, strings.NewReader(passing), &out, &errOut); code != 0 {
		t.Fatalf("expected 0, got %d: %s", code, errOut.String())
	}

	// Newer queued or failed check overrides earlier success.
	for _, tc := range []struct {
		status     string
		conclusion string
	}{
		{"queued", ""},
		{"completed", "failure"},
		{"completed", "skipped"},
	} {
		extra, _ := json.Marshal(map[string]any{
			"id":         999,
			"name":       "verify",
			"status":     tc.status,
			"conclusion": tc.conclusion,
			"head_sha":   "candidate",
			"app":        map[string]any{"slug": "github-actions"},
		})
		out.Reset()
		errOut.Reset()
		code := run([]string{"--target-sha", "candidate", "--check-runs"}, strings.NewReader(string(extra)+"\n"+passing), &out, &errOut)
		if code != 1 {
			t.Fatalf("status=%s conclusion=%s: expected 1, got %d", tc.status, tc.conclusion, code)
		}
	}

	// check-pending: queued -> 0, failed -> 1.
	queuedLine, _ := json.Marshal(map[string]any{
		"id": 999, "name": "verify", "status": "queued", "conclusion": "",
		"head_sha": "candidate", "app": map[string]any{"slug": "github-actions"},
	})
	if code := run([]string{"--target-sha", "candidate", "--check-pending"}, strings.NewReader(string(queuedLine)+"\n"+passing), &out, &errOut); code != 0 {
		t.Fatalf("check-pending with queued run: got %d, want 0", code)
	}
	failedLine, _ := json.Marshal(map[string]any{
		"id": 999, "name": "verify", "status": "completed", "conclusion": "failure",
		"head_sha": "candidate", "app": map[string]any{"slug": "github-actions"},
	})
	if code := run([]string{"--target-sha", "candidate", "--check-pending"}, strings.NewReader(string(failedLine)+"\n"+passing), &out, &errOut); code != 1 {
		t.Fatalf("check-pending with failed run: got %d, want 1", code)
	}
}

func TestEvidenceValidation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "evidence.json")
	writeEvidence := func(ev map[string]any) {
		raw, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	writeEvidence(map[string]any{
		"schema_version":  1,
		"sha":             "candidate",
		"run_id":          7,
		"profile":         "m4",
		"required_checks": verifyChecks,
	})
	var out, errOut bytes.Buffer
	if code := run([]string{"--target-sha", "candidate", "--evidence", path, "--run-id", "7", "--expected-profile", "m4"}, nil, &out, &errOut); code != 0 {
		t.Fatalf("valid evidence failed: %d %s", code, errOut.String())
	}
	if strings.TrimSpace(out.String()) != "m4" {
		t.Fatalf("stdout=%q want m4", out.String())
	}

	// Missing checks, wrong sha, lower profile, bad args.
	writeEvidence(map[string]any{
		"schema_version":  2,
		"sha":             "wrong",
		"run_id":          8,
		"profile":         "m2",
		"required_checks": verifyChecks[1:],
	})
	errOut.Reset()
	if code := run([]string{"--target-sha", "candidate", "--evidence", path, "--run-id", "7", "--expected-profile", "m4"}, nil, &out, &errOut); code != 1 {
		t.Fatalf("invalid evidence expected 1, got %d", code)
	}
	if code := run([]string{"--evidence", path}, nil, &out, &errOut); code != 2 {
		t.Fatalf("missing target-sha expected 2, got %d", code)
	}
	if code := run([]string{"--target-sha", "candidate", "--evidence", path}, nil, &out, &errOut); code != 2 {
		t.Fatalf("missing run-id expected 2, got %d", code)
	}
}

func TestReleaseWorkflowTopLevelPermissionsEmptyAndJobsSplit(t *testing.T) {
	doc := loadWorkflowYAML(t, ".github/workflows/release.yml")
	perms, ok := doc["permissions"].(map[string]any)
	if !ok || len(perms) != 0 {
		t.Fatalf("top-level permissions = %#v, want empty map", doc["permissions"])
	}
	jobs := doc["jobs"].(map[string]any)
	wantJobs := []string{"validate-and-build", "publish-github-release", "publish-oci-image"}
	if len(jobs) != len(wantJobs) {
		t.Fatalf("job count = %d, want %d (%v)", len(jobs), len(wantJobs), wantJobs)
	}
	for _, id := range wantJobs {
		if _, exists := jobs[id]; !exists {
			t.Fatalf("missing expected job %q", id)
		}
	}
	for _, jobID := range []string{"validate-and-build", "publish-github-release"} {
		runsOn, ok := jobs[jobID].(map[string]any)["runs-on"].(map[string]any)
		if !ok || runsOn["group"] != "chefgroep-ci-ephemeral" || runsOn["labels"] != "chefgroep-ci-oci" {
			t.Fatalf("job %s runs-on = %#v, want chefgroep-ci-ephemeral/chefgroep-ci-oci", jobID, jobs[jobID].(map[string]any)["runs-on"])
		}
	}
	ociRunsOn := jobs["publish-oci-image"].(map[string]any)["runs-on"].([]any)
	wantOCIRunsOn := []string{"self-hosted", "Linux", "X64", "slo-cluster"}
	if len(ociRunsOn) != len(wantOCIRunsOn) {
		t.Fatalf("publish-oci-image runs-on = %#v, want %v", ociRunsOn, wantOCIRunsOn)
	}
	for i, want := range wantOCIRunsOn {
		if ociRunsOn[i] != want {
			t.Fatalf("publish-oci-image runs-on[%d] = %#v, want %q", i, ociRunsOn[i], want)
		}
	}
}

func TestReleaseWorkflowLeastPrivilegeJobPermissionsAndDependencies(t *testing.T) {
	doc := loadWorkflowYAML(t, ".github/workflows/release.yml")
	jobs := doc["jobs"].(map[string]any)

	validate := jobs["validate-and-build"].(map[string]any)
	vPerms := validate["permissions"].(map[string]any)
	if len(vPerms) != 3 || vPerms["actions"] != "read" || vPerms["checks"] != "read" || vPerms["contents"] != "read" {
		t.Fatalf("validate-and-build permissions = %#v", vPerms)
	}
	vOutputs := validate["outputs"].(map[string]any)
	for _, key := range []string{"tag", "version", "target", "milestone_profile", "milestone_run_url"} {
		if _, ok := vOutputs[key]; !ok {
			t.Fatalf("validate-and-build missing output %q", key)
		}
	}
	if len(vOutputs) != 5 {
		t.Fatalf("validate-and-build outputs = %#v, want 5 keys", vOutputs)
	}

	ghPub := jobs["publish-github-release"].(map[string]any)
	if ghPub["needs"] != "validate-and-build" {
		t.Fatalf("publish-github-release needs = %#v, want validate-and-build", ghPub["needs"])
	}
	ghPerms := ghPub["permissions"].(map[string]any)
	if len(ghPerms) != 3 || ghPerms["contents"] != "write" || ghPerms["id-token"] != "write" || ghPerms["attestations"] != "write" {
		t.Fatalf("publish-github-release permissions = %#v", ghPerms)
	}
	if _, hasPackages := ghPerms["packages"]; hasPackages {
		t.Fatal("publish-github-release must not request packages permission")
	}

	ociPub := jobs["publish-oci-image"].(map[string]any)
	if ociPub["needs"] != "validate-and-build" {
		t.Fatalf("publish-oci-image needs = %#v, want validate-and-build", ociPub["needs"])
	}
	ociPerms := ociPub["permissions"].(map[string]any)
	if len(ociPerms) != 4 || ociPerms["contents"] != "read" || ociPerms["packages"] != "write" || ociPerms["id-token"] != "write" || ociPerms["attestations"] != "write" {
		t.Fatalf("publish-oci-image permissions = %#v", ociPerms)
	}
}

func TestReleaseWorkflowAllActionsAreFullSHAPinned(t *testing.T) {
	doc := loadWorkflowYAML(t, ".github/workflows/release.yml")
	jobs := doc["jobs"].(map[string]any)
	for jobID, rawJob := range jobs {
		job := rawJob.(map[string]any)
		for _, rawStep := range job["steps"].([]any) {
			step := rawStep.(map[string]any)
			uses, _ := step["uses"].(string)
			if uses == "" {
				continue
			}
			_, sha, ok := strings.Cut(uses, "@")
			if !ok || len(sha) != 40 {
				t.Fatalf("job %s step uses=%q is not pinned to a 40-char SHA", jobID, uses)
			}
			for _, ch := range sha {
				if (ch < '0' || ch > '9') && (ch < 'a' || ch > 'f') {
					t.Fatalf("job %s step uses=%q has non-hex SHA character %q", jobID, uses, ch)
				}
			}
		}
	}
}

func TestReleaseWorkflowPublishJobsVerifyChecksumsAndAttachAttestations(t *testing.T) {
	doc := loadWorkflowYAML(t, ".github/workflows/release.yml")
	jobs := doc["jobs"].(map[string]any)

	ghSteps := jobs["publish-github-release"].(map[string]any)["steps"].([]any)
	hasChecksumVerify := false
	var ghAttest map[string]any
	for _, raw := range ghSteps {
		step := raw.(map[string]any)
		if runScript, _ := step["run"].(string); strings.Contains(runScript, "sha256sum -c SHA256SUMS") {
			hasChecksumVerify = true
		}
		if uses, _ := step["uses"].(string); strings.HasPrefix(uses, "actions/attest-build-provenance@") {
			ghAttest = step
		}
	}
	if !hasChecksumVerify {
		t.Fatal("publish-github-release missing sha256sum -c SHA256SUMS verification")
	}
	if ghAttest == nil {
		t.Fatal("publish-github-release missing actions/attest-build-provenance step")
	}
	subjectPath, _ := ghAttest["with"].(map[string]any)["subject-path"].(string)
	for _, needle := range []string{"_linux_amd64.tar.gz", "_linux_arm64.tar.gz", "SHA256SUMS"} {
		if !strings.Contains(subjectPath, needle) {
			t.Fatalf("publish-github-release attest subject-path missing %q", needle)
		}
	}

	ociSteps := jobs["publish-oci-image"].(map[string]any)["steps"].([]any)
	var buildStep, ociAttest map[string]any
	for _, raw := range ociSteps {
		step := raw.(map[string]any)
		if step["id"] == "oci_publish" {
			buildStep = step
		}
		if uses, _ := step["uses"].(string); strings.HasPrefix(uses, "actions/attest-build-provenance@") {
			ociAttest = step
		}
	}
	if buildStep == nil {
		t.Fatal("publish-oci-image missing oci_publish step")
	}
	runScript, _ := buildStep["run"].(string)
	for _, needle := range []string{"--provenance=mode=max", "--sbom=true", "--metadata-file"} {
		if !strings.Contains(runScript, needle) {
			t.Fatalf("oci_publish run script missing %q", needle)
		}
	}
	if ociAttest == nil {
		t.Fatal("publish-oci-image missing actions/attest-build-provenance step")
	}
	if ociAttest["if"] != "steps.oci_publish.outputs.built == 'true'" {
		t.Fatalf("publish-oci-image attest if = %#v", ociAttest["if"])
	}
	ociWith := ociAttest["with"].(map[string]any)
	if _, ok := ociWith["subject-name"]; !ok {
		t.Fatal("publish-oci-image attest missing subject-name")
	}
	if _, ok := ociWith["subject-digest"]; !ok {
		t.Fatal("publish-oci-image attest missing subject-digest")
	}
}
