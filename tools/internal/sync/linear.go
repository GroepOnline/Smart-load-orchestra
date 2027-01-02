package sync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	// DefaultLinearEndpoint is the Linear GraphQL API endpoint.
	DefaultLinearEndpoint = "https://api.linear.app/graphql"
	linearUserAgent       = "chefgroep-exec-sync-linear/1.0"
	maxLinearCommentPages = 20

	linearIssueQuery = `query($id: String!) {
  issue(id: $id) {
    id
    identifier
    state { id name type }
    team {
      id
      states(first: 50) {
        nodes { id name type }
      }
    }
    comments(first: 100) {
      nodes { body }
      pageInfo { hasNextPage endCursor }
    }
  }
}`

	linearIssueCommentsPageQuery = `query($id: String!, $after: String) {
  issue(id: $id) {
    comments(first: 100, after: $after) {
      nodes { body }
      pageInfo { hasNextPage endCursor }
    }
  }
}`

	linearCommentCreateMutation = `mutation($issueId: String!, $body: String!) {
  commentCreate(input: { issueId: $issueId, body: $body }) { success }
}`

	linearIssueUpdateMutation = `mutation($id: String!, $stateId: String!) {
  issueUpdate(id: $id, input: { stateId: $stateId }) { success }
}`
)

// LinearConfig configures the Linear status comment and workflow state sync step.
type LinearConfig struct {
	APIKey          string
	Summary         string
	EventURL        string
	IssueIDs        string
	EventType       string
	PRState         string
	CommitSHA       string
	ReleaseTag      string
	OCIDigest       string
	IdempotencyKey  string
	ReleasePromoted bool
	StateInProgress string
	StateInReview   string
	StateMerged     string
	StateDone       string
	GitHubOutput    string
	StepSummary     string
	Endpoint        string
	RetryDelay      time.Duration
	Client          *http.Client
}

type linearWorkflowState struct {
	ID   string
	Name string
	Type string
}

type linearIssueDetails struct {
	ID         string
	Identifier string
	State      linearWorkflowState
	TeamStates []linearWorkflowState
	Comments   []string
}

func truncate(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen]
}

func callLinearGQL(ctx context.Context, client *http.Client, endpoint, apiKey, query string, variables map[string]any) (map[string]any, error) {
	body, err := json.Marshal(map[string]any{
		"query":     query,
		"variables": variables,
	})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", apiKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", linearUserAgent)

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, truncate(string(raw), 300))
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, err
	}
	if errs, ok := parsed["errors"].([]any); ok && len(errs) > 0 {
		parts := make([]string, 0, len(errs))
		for _, e := range errs {
			if m, ok := e.(map[string]any); ok {
				parts = append(parts, stringField(m, "message"))
			}
		}
		return nil, errors.New(truncate(strings.Join(parts, " "), 300))
	}
	return parsed, nil
}

func queryLinearWithRetry(ctx context.Context, client *http.Client, endpoint, apiKey, query string, variables map[string]any, delay time.Duration) (map[string]any, error) {
	// Bounded retry (2 attempts) ONLY for read-only queries; mutations are never retried.
	var lastErr error
	for attempt := 1; attempt <= 2; attempt++ {
		res, err := callLinearGQL(ctx, client, endpoint, apiKey, query, variables)
		if err == nil {
			return res, nil
		}
		lastErr = err
		if attempt == 1 && delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return nil, lastErr
}

func parseLinearWorkflowState(m map[string]any) linearWorkflowState {
	if m == nil {
		return linearWorkflowState{}
	}
	return linearWorkflowState{
		ID:   stringField(m, "id"),
		Name: stringField(m, "name"),
		Type: stringField(m, "type"),
	}
}

func extractCommentPage(commentsMap map[string]any) ([]string, bool, string) {
	if commentsMap == nil {
		return nil, false, ""
	}
	rawNodes, _ := commentsMap["nodes"].([]any)
	bodies := make([]string, 0, len(rawNodes))
	for _, rn := range rawNodes {
		if m, ok := rn.(map[string]any); ok {
			if body := stringField(m, "body"); body != "" {
				bodies = append(bodies, body)
			}
		}
	}
	pageInfo, _ := commentsMap["pageInfo"].(map[string]any)
	hasNext, _ := pageInfo["hasNextPage"].(bool)
	endCursor := stringField(pageInfo, "endCursor")
	return bodies, hasNext, endCursor
}

func parseLinearIssue(issue map[string]any) (*linearIssueDetails, bool, string) {
	details := &linearIssueDetails{
		ID:         stringField(issue, "id"),
		Identifier: stringField(issue, "identifier"),
	}
	if stateMap, ok := issue["state"].(map[string]any); ok {
		details.State = parseLinearWorkflowState(stateMap)
	}
	if teamMap, ok := issue["team"].(map[string]any); ok {
		if statesMap, ok := teamMap["states"].(map[string]any); ok {
			if nodes, ok := statesMap["nodes"].([]any); ok {
				for _, rn := range nodes {
					if sm, ok := rn.(map[string]any); ok {
						st := parseLinearWorkflowState(sm)
						if st.ID != "" {
							details.TeamStates = append(details.TeamStates, st)
						}
					}
				}
			}
		}
	}
	commentsMap, _ := issue["comments"].(map[string]any)
	bodies, hasNext, endCursor := extractCommentPage(commentsMap)
	details.Comments = bodies
	return details, hasNext, endCursor
}

func fetchLinearIssueDetails(ctx context.Context, client *http.Client, endpoint, apiKey, ident string, delay time.Duration) (*linearIssueDetails, error) {
	res, err := queryLinearWithRetry(ctx, client, endpoint, apiKey, linearIssueQuery, map[string]any{"id": ident}, delay)
	if err != nil {
		return nil, err
	}
	data, _ := res["data"].(map[string]any)
	issue, _ := data["issue"].(map[string]any)
	if issue == nil || stringField(issue, "id") == "" {
		return nil, nil
	}
	details, hasNext, cursor := parseLinearIssue(issue)
	for page := 1; hasNext && cursor != "" && page < maxLinearCommentPages; page++ {
		nextRes, err := queryLinearWithRetry(
			ctx, client, endpoint, apiKey,
			linearIssueCommentsPageQuery,
			map[string]any{"id": details.ID, "after": cursor},
			delay,
		)
		if err != nil {
			return nil, err
		}
		nextData, _ := nextRes["data"].(map[string]any)
		nextIssue, _ := nextData["issue"].(map[string]any)
		nextComments, _ := nextIssue["comments"].(map[string]any)
		more, moreNext, nextCursor := extractCommentPage(nextComments)
		details.Comments = append(details.Comments, more...)
		hasNext, cursor = moreNext, nextCursor
	}
	return details, nil
}

func linearCommentMarker(key string) string {
	return fmt.Sprintf("<!-- slo-sync-key:%s -->", key)
}

func buildLinearCommentBody(cfg LinearConfig) string {
	var b strings.Builder
	fmt.Fprintf(&b, "**GitHub Auto-Sync (`Smart-load-orchestra`):** [%s](%s)", cfg.Summary, cfg.EventURL)
	if tag := strings.TrimSpace(cfg.ReleaseTag); tag != "" && !strings.Contains(cfg.Summary, tag) {
		fmt.Fprintf(&b, "\n- Release: `%s`", tag)
	}
	if digest := strings.TrimSpace(cfg.OCIDigest); digest != "" && !strings.Contains(cfg.Summary, digest) {
		fmt.Fprintf(&b, "\n- OCI Digest: `%s`", digest)
	}
	if key := strings.TrimSpace(cfg.IdempotencyKey); key != "" {
		fmt.Fprintf(&b, "\n\n%s", linearCommentMarker(key))
	}
	return b.String()
}

func linearHasCommentMarker(comments []string, key, eventURL string) bool {
	key = strings.TrimSpace(key)
	eventURL = strings.TrimSpace(eventURL)
	marker := ""
	if key != "" {
		marker = linearCommentMarker(key)
	}
	for _, body := range comments {
		if marker != "" && (strings.Contains(body, marker) || strings.Contains(body, key)) {
			return true
		}
		if marker == "" && eventURL != "" && strings.Contains(body, eventURL) {
			return true
		}
	}
	return false
}

func isCompletedOrDoneState(st linearWorkflowState) bool {
	return strings.EqualFold(st.Type, "completed") || strings.EqualFold(strings.TrimSpace(st.Name), "Done")
}

func desiredStateSpec(cfg LinearConfig) (name, fallbackType string) {
	switch strings.ToLower(strings.TrimSpace(cfg.EventType)) {
	case "release":
		if !cfg.ReleasePromoted {
			return "", ""
		}
		return strings.TrimSpace(cfg.StateDone), "completed"
	case "pull_request":
		switch strings.ToLower(strings.TrimSpace(cfg.PRState)) {
		case "opened":
			return strings.TrimSpace(cfg.StateInProgress), "started"
		case "ready_for_review":
			return strings.TrimSpace(cfg.StateInReview), "started"
		default:
			return "", ""
		}
	case "push":
		return strings.TrimSpace(cfg.StateMerged), ""
	default:
		return "", ""
	}
}

func findTeamState(states []linearWorkflowState, targetName, fallbackType string) *linearWorkflowState {
	if targetName != "" {
		for i := range states {
			if strings.EqualFold(strings.TrimSpace(states[i].Name), targetName) {
				return &states[i]
			}
		}
		return nil
	}
	if fallbackType != "" {
		for i := range states {
			if strings.EqualFold(strings.TrimSpace(states[i].Type), fallbackType) {
				return &states[i]
			}
		}
	}
	return nil
}

func canTransitionLinearState(issue *linearIssueDetails, resolved *linearWorkflowState, targetName, fallbackType string, isVerifiedRelease bool) bool {
	if !isVerifiedRelease && isCompletedOrDoneState(*resolved) {
		return false
	}
	if strings.EqualFold(resolved.Type, "canceled") || issue.State.ID == resolved.ID {
		return false
	}
	if !isVerifiedRelease && (strings.EqualFold(issue.State.Type, "completed") || strings.EqualFold(issue.State.Type, "canceled")) {
		return false
	}
	return !(targetName == "" && strings.EqualFold(fallbackType, "started") && strings.EqualFold(issue.State.Type, "started"))
}

func resolveTargetLinearState(cfg LinearConfig, issue *linearIssueDetails) *linearWorkflowState {
	if issue == nil || len(issue.TeamStates) == 0 {
		return nil
	}
	targetName, fallbackType := desiredStateSpec(cfg)
	if targetName == "" && fallbackType == "" {
		return nil
	}
	resolved := findTeamState(issue.TeamStates, targetName, fallbackType)
	if resolved == nil || resolved.ID == "" {
		return nil
	}
	isVerifiedRelease := strings.EqualFold(strings.TrimSpace(cfg.EventType), "release") && cfg.ReleasePromoted
	if !canTransitionLinearState(issue, resolved, targetName, fallbackType, isVerifiedRelease) {
		return nil
	}
	return resolved
}

func recordLinearFailure(cfg LinearConfig, stdout io.Writer, ident string, err error) {
	_ = appendLine(cfg.StepSummary, fmt.Sprintf("- `%s`: GEFAALD — `%s`", ident, truncate(err.Error(), 200)))
	_, _ = fmt.Fprintf(stdout, "::warning title=Linear sync::%s\n", EscapeWorkflowCommand(fmt.Sprintf("%s gefaald: %s", ident, truncate(err.Error(), 300))))
}

func syncSingleLinearIssue(ctx context.Context, client *http.Client, endpoint string, delay time.Duration, cfg LinearConfig, ident string, stdout io.Writer) (posted, skipped, transitioned, failed bool) {
	issue, err := fetchLinearIssueDetails(ctx, client, endpoint, cfg.APIKey, ident, delay)
	if err != nil {
		recordLinearFailure(cfg, stdout, ident, err)
		return false, false, false, true
	}
	if issue == nil {
		_ = appendLine(cfg.StepSummary, fmt.Sprintf("- `%s`: niet gevonden in Linear (overgeslagen)", ident))
		return false, false, false, false
	}

	if linearHasCommentMarker(issue.Comments, cfg.IdempotencyKey, cfg.EventURL) {
		skipped = true
		_ = appendLine(cfg.StepSummary, fmt.Sprintf("- `%s`: comment al aanwezig (idempotent overgeslagen)", ident))
	} else {
		commentBody := buildLinearCommentBody(cfg)
		_, err = callLinearGQL(
			ctx, client, endpoint, cfg.APIKey,
			linearCommentCreateMutation,
			map[string]any{"issueId": issue.ID, "body": commentBody},
		)
		if err != nil {
			recordLinearFailure(cfg, stdout, ident, err)
			return false, false, false, true
		}
		posted = true
		_ = appendLine(cfg.StepSummary, fmt.Sprintf("- `%s`: comment geplaatst", ident))
	}

	targetState := resolveTargetLinearState(cfg, issue)
	if targetState != nil {
		_, err = callLinearGQL(
			ctx, client, endpoint, cfg.APIKey,
			linearIssueUpdateMutation,
			map[string]any{"id": issue.ID, "stateId": targetState.ID},
		)
		if err != nil {
			recordLinearFailure(cfg, stdout, ident, err)
			return posted, skipped, false, true
		}
		transitioned = true
		_ = appendLine(cfg.StepSummary, fmt.Sprintf("- `%s`: status bijgewerkt naar `%s`", ident, targetState.Name))
	}
	return posted, skipped, transitioned, false
}

// RunLinear posts deduplicated status comments and applies workflow state transitions to Linear issues.
func RunLinear(ctx context.Context, cfg LinearConfig, stdout, stderr io.Writer) int {
	endpoint := cfg.Endpoint
	if endpoint == "" {
		endpoint = DefaultLinearEndpoint
	}
	client := cfg.Client
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	delay := cfg.RetryDelay
	if delay == 0 {
		delay = 3 * time.Second
	}

	_ = appendLine(cfg.StepSummary, "### Linear sync")
	var posted, skipped, transitioned, failed []string

	for ident := range strings.SplitSeq(cfg.IssueIDs, ",") {
		ident = strings.TrimSpace(ident)
		if ident == "" {
			continue
		}
		wasPosted, wasSkipped, wasTransitioned, wasFailed := syncSingleLinearIssue(ctx, client, endpoint, delay, cfg, ident, stdout)
		if wasPosted {
			posted = append(posted, ident)
		}
		if wasSkipped {
			skipped = append(skipped, ident)
		}
		if wasTransitioned {
			transitioned = append(transitioned, ident)
		}
		if wasFailed {
			failed = append(failed, ident)
		}
	}

	outLines := strings.Join([]string{
		"linear_posted=" + strings.Join(posted, ","),
		"linear_skipped=" + strings.Join(skipped, ","),
		"linear_transitioned=" + strings.Join(transitioned, ","),
		"linear_failed=" + strings.Join(failed, ","),
	}, "\n")
	if err := appendLine(cfg.GitHubOutput, outLines); err != nil {
		_, _ = fmt.Fprintf(stderr, "sync-linear: write output: %v\n", err)
		return 1
	}
	if len(failed) > 0 {
		return 1
	}
	return 0
}
