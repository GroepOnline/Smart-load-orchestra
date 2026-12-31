// Package sync implements event-driven Linear and Notion synchronization helpers
// for the sync-linear-notion GitHub Actions workflow.
package sync

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"regexp"
	"slices"
	"strings"
)

var linearIDRe = regexp.MustCompile(`(?i)\b1GR-\d+\b`)

// SanitizeOutput strips C0/C1 control characters and DEL while preserving normal Unicode.
func SanitizeOutput(value string) string {
	var b strings.Builder
	b.Grow(len(value))
	for _, r := range value {
		if r >= ' ' && r != 0x7f && (r < 0x80 || r > 0x9f) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// EscapeWorkflowCommand percent-escapes %, CR, and LF for GitHub ::workflow commands.
func EscapeWorkflowCommand(value string) string {
	r := strings.NewReplacer("%", "%25", "\r", "%0D", "\n", "%0A")
	return r.Replace(value)
}

func appendLine(path, line string) error {
	if path == "" {
		return nil
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600) //nolint:gosec // internal sync tool appends to configured metadata file
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	_, err = fmt.Fprintln(f, line)
	return err
}

func extractUniqueLinearIDs(haystack string) []string {
	matches := linearIDRe.FindAllString(haystack, -1)
	seen := make(map[string]struct{}, len(matches))
	ids := make([]string, 0, len(matches))
	for _, m := range matches {
		upper := strings.ToUpper(m)
		if _, dup := seen[upper]; !dup {
			seen[upper] = struct{}{}
			ids = append(ids, upper)
		}
	}
	slices.Sort(ids)
	return ids
}

func firstLine(s string) string {
	if idx := strings.IndexAny(s, "\r\n"); idx >= 0 {
		return s[:idx]
	}
	return s
}

func stringField(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return s
}

// RunMeta extracts event summary, URL, and sorted unique 1GR-xxxx IDs into GITHUB_OUTPUT.
func RunMeta(eventName, eventPath, githubSHA, githubOutput string, stderr io.Writer) int {
	raw, err := os.ReadFile(eventPath) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "sync-meta: read event: %v\n", err)
		return 1
	}
	var ev map[string]any
	if err := json.Unmarshal(raw, &ev); err != nil {
		_, _ = fmt.Fprintf(stderr, "sync-meta: decode event: %v\n", err)
		return 1
	}

	var summary, eventURL, haystack string
	if eventName == "pull_request" {
		pr, _ := ev["pull_request"].(map[string]any)
		action := stringField(ev, "action")
		merged, _ := pr["merged"].(bool)
		state := action
		if action == "closed" && merged {
			state = "merged"
		}
		title := stringField(pr, "title")
		eventURL = stringField(pr, "html_url")
		head, _ := pr["head"].(map[string]any)
		ref := stringField(head, "ref")
		summary = fmt.Sprintf("PR #%v (%s): %s", pr["number"], state, title)
		haystack = fmt.Sprintf("%s %s %s", title, ref, stringField(pr, "body"))
	} else {
		head, _ := ev["head_commit"].(map[string]any)
		title := firstLine(stringField(head, "message"))
		eventURL = stringField(head, "url")
		if eventURL == "" {
			eventURL = stringField(ev, "compare")
		}
		shortSHA := githubSHA
		if len(shortSHA) > 7 {
			shortSHA = shortSHA[:7]
		}
		summary = fmt.Sprintf("Push to main (%s): %s", shortSHA, title)
		rawCommits, _ := ev["commits"].([]any)
		msgs := make([]string, 0, len(rawCommits)+1)
		for _, rc := range rawCommits {
			if c, ok := rc.(map[string]any); ok {
				msgs = append(msgs, stringField(c, "message"))
			}
		}
		msgs = append(msgs, title)
		haystack = strings.Join(msgs, " ")
	}

	ids := extractUniqueLinearIDs(haystack)
	lines := []string{
		"summary=" + SanitizeOutput(summary),
		"url=" + SanitizeOutput(eventURL),
		"issue_ids=" + SanitizeOutput(strings.Join(ids, ",")),
	}
	if err := appendLine(githubOutput, strings.Join(lines, "\n")); err != nil {
		_, _ = fmt.Fprintf(stderr, "sync-meta: write output: %v\n", err)
		return 1
	}
	return 0
}
