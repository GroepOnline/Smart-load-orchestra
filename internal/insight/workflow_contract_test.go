package insight

import (
	"os"
	"strings"
	"testing"
)

// TestErrorToInsightWorkflowContract guards the embedded collector contract
// that the Go unit tests cannot execute directly.
func TestErrorToInsightWorkflowContract(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("../../.github/workflows/error-to-insight.yml")
	if err != nil {
		t.Fatal(err)
	}
	workflow := string(raw)
	for _, want := range []string{
		"--token-env GH_TOKEN",
		"- Milestone verification",
		`slimmed["jobs"] = run["jobs"]`,
		`slimmed["steps"] = [slim_step(step) for step in job.get("steps", [])]`,
		`"status": "completed"`,
		`"failure", "timed_out", "startup_failure", "action_required"`,
	} {
		if !strings.Contains(workflow, want) {
			t.Errorf("error-to-insight workflow missing contract fragment %q", want)
		}
	}
}
