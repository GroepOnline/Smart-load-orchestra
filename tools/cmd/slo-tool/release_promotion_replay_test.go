package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// Recover #372's published-retry invariant on the active release workflow.
func TestReleasePromotionRetryPreservesPublishedState(t *testing.T) {
	t.Parallel()
	wf := loadWorkflowMap(t, ".github/workflows/release.yml")
	steps := jobSteps(t, workflowJobs(t, wf)["publish-github-release"])
	script := findStep(t, steps, "Publish verified GitHub release")["run"].(string)
	const tag = "v0.20.0-m4"
	for _, tc := range []struct {
		name, view, pages string
		wantError         string
		writes            int
	}{
		{"published", "false", "", "", 0}, {"draft", "true", "", "", 1},
		{"published via fallback", "fail", `[[{"tag_name":"v9","draft":true}],[{"tag_name":"v0.20.0-m4","draft":false}]]`, "", 0},
		{"draft via fallback", "fail", `[[{"tag_name":"v0.20.0-m4","draft":true}]]`, "", 1},
		{"unknown state", "unknown", "", "unexpected draft state", 0}, {"ambiguous matching tags", "fail", `[[{"tag_name":"v0.20.0-m4","draft":true},{"tag_name":"v0.20.0-m4","draft":false}]]`, "release draft state is unavailable or ambiguous", 0},
		{"no exact tag", "fail", `[[{"tag_name":"v0.20.1-m4","draft":true}]]`, "release draft state is unavailable or ambiguous", 0}, {"metadata unavailable", "fail", "fail", "fixture: release listing unavailable", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			tmp := t.TempDir()
			stub := filepath.Join(tmp, "gh")
			calls := filepath.Join(tmp, "writes")
			writeExecutableFile(t, stub, []byte(`#!/bin/bash
set -euo pipefail
case "$1" in
 release)
   [[ "$3" == "$TAG" ]]
   case "$2" in
     view) [[ "$VIEW" != fail ]] || exit 1; printf '%s\n' "$VIEW" ;;
     edit) [[ "$4" == --draft=false ]]; echo edit >> "$WRITES" ;;
     *) exit 98 ;;
   esac ;;
 api)
   [[ "$*" == "api --paginate --slurp repos/$GITHUB_REPOSITORY/releases?per_page=100" ]]
   [[ "$PAGES" != fail ]] || { echo "fixture: release listing unavailable" >&2; exit 1; }
   printf '%s\n' "$PAGES" ;;
 *) exit 99 ;;
esac
`))
			cmd := exec.Command("bash", "-eu", "-o", "pipefail", "-c", script)
			cmd.Env = append(os.Environ(), "PATH="+tmp+":"+os.Getenv("PATH"), "TAG="+tag, "GITHUB_REPOSITORY=Fixture/Repo", "VIEW="+tc.view, "PAGES="+tc.pages, "WRITES="+calls)
			out, err := cmd.CombinedOutput()
			if (err == nil) != (tc.wantError == "") || (tc.wantError != "" && !strings.Contains(string(out), tc.wantError)) {
				t.Fatalf("outcome %v: %s", err, out)
			}
			data, err := os.ReadFile(calls)
			if err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			if got := strings.Count(string(data), "edit\n"); got != tc.writes {
				t.Fatalf("release writes %d, want %d", got, tc.writes)
			}
		})
	}
}

func TestReleaseDeployWorkflowNoTargetFailsClosed(t *testing.T) {
	t.Parallel()
	wf := loadWorkflowMap(t, ".github/workflows/release.yml")
	jobs := workflowJobs(t, wf)

	stageScript := findStep(t, jobSteps(t, jobs["stage-m4-release"]), "Assemble manifest and execute staging blue-green rollout")["run"].(string)
	tmp := t.TempDir()
	stub := filepath.Join(tmp, "slo-tool")
	writeExecutableFile(t, stub, []byte("#!/bin/bash\nset -euo pipefail\nexit 0\n"))
	ghOut := filepath.Join(tmp, "github_output")
	ghSummary := filepath.Join(tmp, "summary.md")

	cmd := exec.Command("bash", "-eu", "-o", "pipefail", "-c", stageScript)
	cmd.Dir = tmp
	cmd.Env = append(os.Environ(),
		"PATH="+tmp+":"+os.Getenv("PATH"),
		"GITHUB_REPOSITORY=GroepOnline/Smart-load-orchestra",
		"GITHUB_OUTPUT="+ghOut,
		"GITHUB_STEP_SUMMARY="+ghSummary,
		"TAG=v0.40.0-m4",
		"VERSION=0.40.0-m4",
		"TARGET=1111111111111111111111111111111111111111",
		"LEGACY_RETRY=false",
		"STAGING_SSH_TARGET=",
		"STAGING_PROBE_HOST=",
		"STAGING_LIVE_PROBE_URL=",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("stage-m4-release dry-run plan failed: %v\n%s", err, out)
	}
	outBytes, err := os.ReadFile(ghOut)
	if err != nil {
		t.Fatalf("read GITHUB_OUTPUT: %v", err)
	}
	if strings.TrimSpace(string(outBytes)) != "staging_verified=false" {
		t.Fatalf("stage-m4-release without target wrote %q, want staging_verified=false", string(outBytes))
	}

	prodScript := findStep(t, jobSteps(t, jobs["promote-production"]), "Promote attested images to production")["run"].(string)
	prodCmd := exec.Command("bash", "-eu", "-o", "pipefail", "-c", prodScript)
	prodCmd.Dir = tmp
	prodCmd.Env = append(os.Environ(),
		"PATH="+tmp+":"+os.Getenv("PATH"),
		"GITHUB_REPOSITORY=GroepOnline/Smart-load-orchestra",
		"GITHUB_STEP_SUMMARY="+ghSummary,
		"LEGACY_RETRY=false",
		"PROD_SSH_TARGET=",
		"PROD_PROBE_HOST=",
		"PROD_LIVE_PROBE_URL=",
	)
	prodOut, prodErr := prodCmd.CombinedOutput()
	if prodErr == nil {
		t.Fatalf("promote-production without target must fail closed; output:\n%s", prodOut)
	}
	if strings.Contains(string(prodOut), "production_admission=true") || !strings.Contains(string(prodOut), "production_admission=false") {
		t.Fatalf("promote-production without target must report production_admission=false and never true; output:\n%s", prodOut)
	}
}
