package insight

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
)

const (
	linearOpenIssuesQuery = `query($teamId: ID!, $after: String) {
  team(id: $teamId) {
    issues(first: 50, after: $after, filter: { state: { type: { nin: ["completed", "canceled"] } } }) {
      nodes { id number identifier title description }
      pageInfo { hasNextPage endCursor }
    }
  }
}`
	linearIssueCommentsQuery = `query($issueId: String!, $after: String) {
  issue(id: $issueId) {
    comments(first: 100, after: $after) {
      nodes { body }
      pageInfo { hasNextPage endCursor }
    }
  }
}`
	linearCreateIssueMutation = `mutation($input: IssueCreateInput!) {
  issueCreate(input: $input) {
    success
    issue { id number identifier }
  }
}`
	linearCreateCommentMutation = `mutation($input: CommentCreateInput!) {
  commentCreate(input: $input) {
    success
    comment { id }
  }
}`
)

// LinearTracker implements [IssueTracker] against a dynamically configured
// Linear GraphQL endpoint and team ID.
type LinearTracker struct {
	client           httpDoer
	endpoint         string
	token            string
	authScheme       string
	teamID           string
	projectID        string
	labelIDs         []string
	maxResponseBytes int64

	mu         sync.Mutex
	idByNumber map[int]string
}

// NewLinearTracker builds a Linear GraphQL tracker for an operator-supplied
// endpoint and team ID.
func NewLinearTracker(cfg ConnectorConfig) (*LinearTracker, error) {
	endpoint, err := validateConnectorEndpoint(cfg.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("linear tracker: %w", err)
	}
	teamID := strings.TrimSpace(cfg.TeamID)
	if teamID == "" || strings.ContainsAny(teamID, "\r\n\x00") {
		return nil, errors.New("linear tracker requires a valid team_id")
	}
	token := strings.TrimSpace(cfg.Token)
	if token == "" {
		return nil, errors.New("linear tracker requires a token")
	}
	client, err := newConnectorHTTPClient(cfg.Version, cfg.Timeout)
	if err != nil {
		return nil, fmt.Errorf("linear tracker: %w", err)
	}
	scheme := strings.TrimSpace(cfg.AuthScheme)
	if scheme == "" {
		scheme = "Bearer"
	}
	return &LinearTracker{
		client:           client,
		endpoint:         endpoint,
		token:            token,
		authScheme:       scheme,
		teamID:           teamID,
		projectID:        strings.TrimSpace(cfg.ProjectID),
		labelIDs:         append([]string(nil), cfg.LabelIDs...),
		maxResponseBytes: defaultResponseBytes,
		idByNumber:       make(map[int]string),
	}, nil
}

// ListOpen returns open issues in the configured Linear team.
func (t *LinearTracker) ListOpen(ctx context.Context, _ string) ([]ExistingIssue, error) {
	var (
		out   []ExistingIssue
		after any
	)
	for page := 1; page <= defaultIssuePageLimit; page++ {
		vars := map[string]any{"teamId": t.teamID, "after": after}
		var resp struct {
			Team *struct {
				Issues struct {
					Nodes []struct {
						ID          string `json:"id"`
						Number      int    `json:"number"`
						Identifier  string `json:"identifier"`
						Title       string `json:"title"`
						Description string `json:"description"`
					} `json:"nodes"`
					PageInfo struct {
						HasNextPage bool   `json:"hasNextPage"`
						EndCursor   string `json:"endCursor"`
					} `json:"pageInfo"`
				} `json:"issues"`
			} `json:"team"`
		}
		if err := t.graphql(ctx, linearOpenIssuesQuery, vars, &resp); err != nil {
			return nil, err
		}
		if resp.Team == nil {
			return nil, errors.New("linear tracker: configured team not found")
		}
		t.mu.Lock()
		for _, node := range resp.Team.Issues.Nodes {
			if node.Number <= 0 || node.ID == "" {
				continue
			}
			t.idByNumber[node.Number] = node.ID
			out = append(out, ExistingIssue{
				Number: node.Number,
				Title:  node.Title,
				Body:   node.Description,
			})
		}
		t.mu.Unlock()
		if !resp.Team.Issues.PageInfo.HasNextPage || resp.Team.Issues.PageInfo.EndCursor == "" {
			return out, nil
		}
		after = resp.Team.Issues.PageInfo.EndCursor
	}
	return nil, errors.New("linear tracker: open issues exceed pagination limit")
}

// ListComments returns comment bodies for an issue previously returned by ListOpen or CreateIssue.
func (t *LinearTracker) ListComments(ctx context.Context, number int) ([]string, error) {
	issueID, err := t.resolveIssueID(number)
	if err != nil {
		return nil, err
	}
	var (
		bodies []string
		after  any
	)
	for page := 1; page <= defaultIssuePageLimit; page++ {
		var resp struct {
			Issue *struct {
				Comments struct {
					Nodes []struct {
						Body string `json:"body"`
					} `json:"nodes"`
					PageInfo struct {
						HasNextPage bool   `json:"hasNextPage"`
						EndCursor   string `json:"endCursor"`
					} `json:"pageInfo"`
				} `json:"comments"`
			} `json:"issue"`
		}
		vars := map[string]any{"issueId": issueID, "after": after}
		if err := t.graphql(ctx, linearIssueCommentsQuery, vars, &resp); err != nil {
			return nil, err
		}
		if resp.Issue == nil {
			return nil, fmt.Errorf("linear tracker: issue #%d not found", number)
		}
		for _, c := range resp.Issue.Comments.Nodes {
			bodies = append(bodies, c.Body)
		}
		if !resp.Issue.Comments.PageInfo.HasNextPage || resp.Issue.Comments.PageInfo.EndCursor == "" {
			return bodies, nil
		}
		after = resp.Issue.Comments.PageInfo.EndCursor
	}
	return nil, errors.New("linear tracker: issue comments exceed pagination limit")
}

// CreateIssue opens an issue in the configured Linear team and returns its number.
func (t *LinearTracker) CreateIssue(ctx context.Context, title, body string, _ []string) (int, error) {
	if strings.TrimSpace(title) == "" {
		return 0, errors.New("linear tracker: issue title is required")
	}
	input := map[string]any{
		"teamId":      t.teamID,
		"title":       title,
		"description": body,
	}
	if t.projectID != "" {
		input["projectId"] = t.projectID
	}
	if len(t.labelIDs) > 0 {
		input["labelIds"] = t.labelIDs
	}
	var resp struct {
		IssueCreate struct {
			Success bool `json:"success"`
			Issue   *struct {
				ID     string `json:"id"`
				Number int    `json:"number"`
			} `json:"issue"`
		} `json:"issueCreate"`
	}
	if err := t.graphql(ctx, linearCreateIssueMutation, map[string]any{"input": input}, &resp); err != nil {
		return 0, err
	}
	if !resp.IssueCreate.Success || resp.IssueCreate.Issue == nil || resp.IssueCreate.Issue.Number <= 0 || resp.IssueCreate.Issue.ID == "" {
		return 0, errors.New("linear tracker: issueCreate did not return a valid issue")
	}
	t.mu.Lock()
	t.idByNumber[resp.IssueCreate.Issue.Number] = resp.IssueCreate.Issue.ID
	t.mu.Unlock()
	return resp.IssueCreate.Issue.Number, nil
}

// CreateComment appends a comment to a tracked Linear issue.
func (t *LinearTracker) CreateComment(ctx context.Context, number int, body string) (int64, error) {
	issueID, err := t.resolveIssueID(number)
	if err != nil {
		return 0, err
	}
	var resp struct {
		CommentCreate struct {
			Success bool `json:"success"`
			Comment *struct {
				ID string `json:"id"`
			} `json:"comment"`
		} `json:"commentCreate"`
	}
	input := map[string]any{"issueId": issueID, "body": body}
	if err := t.graphql(ctx, linearCreateCommentMutation, map[string]any{"input": input}, &resp); err != nil {
		return 0, err
	}
	if !resp.CommentCreate.Success || resp.CommentCreate.Comment == nil || resp.CommentCreate.Comment.ID == "" {
		return 0, errors.New("linear tracker: commentCreate did not succeed")
	}
	return 1, nil
}

func (t *LinearTracker) resolveIssueID(number int) (string, error) {
	if number <= 0 {
		return "", errors.New("linear tracker: issue number must be positive")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	id := t.idByNumber[number]
	if id == "" {
		return "", fmt.Errorf("linear tracker: unknown issue number %d", number)
	}
	return id, nil
}

func (t *LinearTracker) graphql(ctx context.Context, query string, variables map[string]any, target any) error {
	payload, err := json.Marshal(map[string]any{"query": query, "variables": variables})
	if err != nil {
		return fmt.Errorf("linear tracker: encode request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.endpoint, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("linear tracker: build request: %s", redactConnectorSecret(err.Error(), t.token))
	}
	if strings.EqualFold(t.authScheme, "none") {
		req.Header.Set("Authorization", t.token)
	} else {
		req.Header.Set("Authorization", t.authScheme+" "+t.token)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := t.client.Do(req)
	if err != nil {
		return fmt.Errorf("linear tracker: request failed: %s", redactConnectorSecret(err.Error(), t.token))
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, t.maxResponseBytes))
	if err != nil {
		return fmt.Errorf("linear tracker: read response: %s", redactConnectorSecret(err.Error(), t.token))
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return &APIError{
			Method:     http.MethodPost,
			Path:       "/graphql",
			StatusCode: resp.StatusCode,
			Body:       redactConnectorSecret(errorSnippet(raw), t.token),
		}
	}
	var envelope struct {
		Data   json.RawMessage `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return fmt.Errorf("linear tracker: decode response: %w", err)
	}
	if len(envelope.Errors) > 0 {
		return fmt.Errorf("linear tracker: graphql error: %s", redactConnectorSecret(envelope.Errors[0].Message, t.token))
	}
	if target != nil && len(bytes.TrimSpace(envelope.Data)) > 0 {
		if err := json.Unmarshal(envelope.Data, target); err != nil {
			return fmt.Errorf("linear tracker: decode data: %w", err)
		}
	}
	return nil
}
