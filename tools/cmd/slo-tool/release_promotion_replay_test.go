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
