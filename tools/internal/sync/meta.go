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

// ReleaseMetaConfig configures release metadata extraction for post-promotion sync.
type ReleaseMetaConfig struct {
	ReleaseTag   string
	CommitSHA    string
	ReleaseURL   string
	OCIImage     string
	OCIDigest    string
	GitHubOutput string
}

type eventMeta struct {
	summary        string
	eventURL       string
	issueIDs       []string
	eventType      string
	prState        string
	commitSHA      string
	releaseTag     string
	idempotencyKey string
}

func shortSHA(sha string) string {
	sha = strings.TrimSpace(sha)
	if len(sha) > 7 {
		return sha[:7]
	}
	return sha
}

func buildIdempotencyKey(eventType, prNumber, prState, commitSHA, releaseTag string) string {
	switch eventType {
	case "pull_request":
		parts := []string{"slo-sync", "pr", prNumber, prState}
		if sha := shortSHA(commitSHA); sha != "" {
			parts = append(parts, sha)
		}
		return strings.Join(parts, ":")
	case "release":
		return "slo-sync:release:" + strings.TrimSpace(releaseTag)
	default:
		sha := strings.TrimSpace(commitSHA)
		if sha == "" {
			return "slo-sync:push:unknown"
		}
		return "slo-sync:push:" + sha
	}
}

func writeEventMeta(githubOutput string, m eventMeta) error {
	lines := []string{
		"summary=" + SanitizeOutput(m.summary),
		"url=" + SanitizeOutput(m.eventURL),
		"issue_ids=" + SanitizeOutput(strings.Join(m.issueIDs, ",")),
		"event_type=" + SanitizeOutput(m.eventType),
		"pr_state=" + SanitizeOutput(m.prState),
		"commit_sha=" + SanitizeOutput(m.commitSHA),
		"release_tag=" + SanitizeOutput(m.releaseTag),
		"idempotency_key=" + SanitizeOutput(m.idempotencyKey),
	}
	return appendLine(githubOutput, strings.Join(lines, "\n"))
}

func extractPullRequestMeta(ev map[string]any, githubSHA string) eventMeta {
	pr, _ := ev["pull_request"].(map[string]any)
	action := stringField(ev, "action")
	merged, _ := pr["merged"].(bool)
	state := action
	if action == "closed" && merged {
		state = "merged"
	}
	title := stringField(pr, "title")
	eventURL := stringField(pr, "html_url")
	head, _ := pr["head"].(map[string]any)
	ref := stringField(head, "ref")
	commitSHA := stringField(head, "sha")
	if commitSHA == "" {
		commitSHA = githubSHA
	}
	prNum := fmt.Sprintf("%v", pr["number"])
	haystack := fmt.Sprintf("%s %s %s", title, ref, stringField(pr, "body"))
	return eventMeta{
		summary:        fmt.Sprintf("PR #%s (%s): %s", prNum, state, title),
		eventURL:       eventURL,
		issueIDs:       extractUniqueLinearIDs(haystack),
		eventType:      "pull_request",
		prState:        state,
		commitSHA:      commitSHA,
		idempotencyKey: buildIdempotencyKey("pull_request", prNum, state, commitSHA, ""),
	}
}

func extractReleaseEventMeta(ev map[string]any, githubSHA string) eventMeta {
	rel, _ := ev["release"].(map[string]any)
	tag := stringField(rel, "tag_name")
	eventURL := stringField(rel, "html_url")
	commitSHA := githubSHA
	if commitSHA == "" {
		commitSHA = stringField(rel, "target_commitish")
	}
	haystack := fmt.Sprintf("%s %s %s", tag, stringField(rel, "name"), stringField(rel, "body"))
	return eventMeta{
		summary:        fmt.Sprintf("Release %s (%s)", tag, shortSHA(commitSHA)),
		eventURL:       eventURL,
		issueIDs:       extractUniqueLinearIDs(haystack),
		eventType:      "release",
		commitSHA:      commitSHA,
		releaseTag:     tag,
		idempotencyKey: buildIdempotencyKey("release", "", "", commitSHA, tag),
	}
}

func extractPushMeta(ev map[string]any, githubSHA string) eventMeta {
	head, _ := ev["head_commit"].(map[string]any)
	title := firstLine(stringField(head, "message"))
	eventURL := stringField(head, "url")
	if eventURL == "" {
		eventURL = stringField(ev, "compare")
	}
	commitSHA := stringField(head, "id")
	if commitSHA == "" {
		commitSHA = githubSHA
	}
	rawCommits, _ := ev["commits"].([]any)
	msgs := make([]string, 0, len(rawCommits)+1)
	for _, rc := range rawCommits {
		if c, ok := rc.(map[string]any); ok {
			msgs = append(msgs, stringField(c, "message"))
		}
	}
	msgs = append(msgs, title)
	return eventMeta{
		summary:        fmt.Sprintf("Push to main (%s): %s", shortSHA(commitSHA), title),
		eventURL:       eventURL,
		issueIDs:       extractUniqueLinearIDs(strings.Join(msgs, " ")),
		eventType:      "push",
		commitSHA:      commitSHA,
		idempotencyKey: buildIdempotencyKey("push", "", "", commitSHA, ""),
	}
}

// RunMeta extracts structured lifecycle metadata and sorted unique 1GR-xxxx IDs into GITHUB_OUTPUT.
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

	var meta eventMeta
	switch eventName {
	case "pull_request":
		meta = extractPullRequestMeta(ev, githubSHA)
	case "release":
		meta = extractReleaseEventMeta(ev, githubSHA)
	default:
		meta = extractPushMeta(ev, githubSHA)
	}

	if err := writeEventMeta(githubOutput, meta); err != nil {
		_, _ = fmt.Fprintf(stderr, "sync-meta: write output: %v\n", err)
		return 1
	}
	return 0
}

// RunReleaseMeta extracts release lifecycle metadata and unique 1GR-xxxx IDs from commit messages.
func RunReleaseMeta(cfg ReleaseMetaConfig, commits io.Reader, stderr io.Writer) int {
	tag := strings.TrimSpace(cfg.ReleaseTag)
	if tag == "" {
		_, _ = fmt.Fprintln(stderr, "sync-meta: release tag is required")
		return 2
	}
	var commitText string
	if commits != nil {
		raw, err := io.ReadAll(io.LimitReader(commits, 4*1024*1024))
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "sync-meta: read commits: %v\n", err)
			return 1
		}
		commitText = string(raw)
	}
	summary := fmt.Sprintf("Release %s promoted to production (%s)", tag, shortSHA(cfg.CommitSHA))
	if digest := strings.TrimSpace(cfg.OCIDigest); digest != "" {
		if img := strings.TrimSpace(cfg.OCIImage); img != "" {
			summary = fmt.Sprintf("Release %s promoted to production (%s, %s@%s)", tag, shortSHA(cfg.CommitSHA), img, digest)
		} else {
			summary = fmt.Sprintf("Release %s promoted to production (%s, %s)", tag, shortSHA(cfg.CommitSHA), digest)
		}
	}
	meta := eventMeta{
		summary:        summary,
		eventURL:       strings.TrimSpace(cfg.ReleaseURL),
		issueIDs:       extractUniqueLinearIDs(tag + "\n" + commitText),
		eventType:      "release",
		commitSHA:      strings.TrimSpace(cfg.CommitSHA),
		releaseTag:     tag,
		idempotencyKey: buildIdempotencyKey("release", "", "", cfg.CommitSHA, tag),
	}
	if err := writeEventMeta(cfg.GitHubOutput, meta); err != nil {
		_, _ = fmt.Fprintf(stderr, "sync-meta: write output: %v\n", err)
		return 1
	}
	return 0
}
