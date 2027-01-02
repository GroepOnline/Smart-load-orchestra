package outputs

import "testing"

func TestContainsUnsupportedGitHubRef(t *testing.T) {
	allowed := []string{
		`echo "ver=1.2.3" >> "$GITHUB_OUTPUT"`,
		`echo "ver=1.2.3" >> "${GITHUB_OUTPUT}"`,
		`echo "## Summary" >> "$GITHUB_STEP_SUMMARY"`,
		`printf "| a | b |\n" >> "${GITHUB_STEP_SUMMARY}"`,
		`echo "k=v" >> "$GITHUB_OUTPUT" && echo "ok" >> "$GITHUB_STEP_SUMMARY"`,
	}
	for _, script := range allowed {
		if ContainsUnsupportedGitHubRef(script) {
			t.Errorf("ContainsUnsupportedGitHubRef(%q) = true, want false", script)
		}
	}

	rejected := []string{
		`echo "FOO=bar" >> "$GITHUB_ENV"`,
		`echo "/bin" >> "${GITHUB_PATH}"`,
		`echo "$GITHUB_STEP_SUMMARY_EXTRA"`,
		`echo "${GITHUB_STEP_SUMMARY:-fallback}"`,
		`echo "$GITHUB_TOKEN"`,
	}
	for _, script := range rejected {
		if !ContainsUnsupportedGitHubRef(script) {
			t.Errorf("ContainsUnsupportedGitHubRef(%q) = false, want true", script)
		}
	}
}
