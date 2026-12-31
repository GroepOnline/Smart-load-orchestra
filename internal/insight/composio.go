package insight

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
)

// ComposioTracker implements [IssueTracker] by dispatching dynamically
// configured action slugs to an operator-supplied Composio action endpoint.
type ComposioTracker struct {
	client             httpDoer
	endpoint           string
	token              string
	authHeader         string
	authScheme         string
	connectedAccountID string
	entityID           string
	listAction         string
	listCommentsAction string
	createAction       string
	commentAction      string
	targetParams       map[string]any
	maxResponseBytes   int64

	mu         sync.Mutex
	nextNumber int
	idByNumber map[int]string
	numberByID map[string]int
}

// NewComposioTracker constructs a dynamic Composio action tracker connector.
func NewComposioTracker(cfg ConnectorConfig) (*ComposioTracker, error) {
	endpoint, err := validateConnectorEndpoint(cfg.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("composio tracker: %w", err)
	}
	token := strings.TrimSpace(cfg.Token)
	if token == "" {
		return nil, errors.New("composio tracker requires a token")
	}
	listAction := strings.TrimSpace(cfg.ListAction)
	listCommentsAction := strings.TrimSpace(cfg.ListCommentsAction)
	createAction := strings.TrimSpace(cfg.CreateAction)
	commentAction := strings.TrimSpace(cfg.CommentAction)
	if listAction == "" || listCommentsAction == "" || createAction == "" || commentAction == "" {
		return nil, errors.New("composio tracker requires list_action, list_comments_action, create_action, and comment_action")
	}
	client, err := newConnectorHTTPClient(cfg.Version, cfg.Timeout)
	if err != nil {
		return nil, fmt.Errorf("composio tracker: %w", err)
	}
	authHeader := strings.TrimSpace(cfg.AuthHeader)
	if authHeader == "" {
		authHeader = "Authorization"
	}
	authScheme := strings.TrimSpace(cfg.AuthScheme)
	if authScheme == "" && strings.EqualFold(authHeader, "Authorization") {
		authScheme = "Bearer"
	}
	var targetParams map[string]any
	if len(cfg.TargetParams) > 0 {
		targetParams = make(map[string]any, len(cfg.TargetParams))
		maps.Copy(targetParams, cfg.TargetParams)
	}
	return &ComposioTracker{
		client:             client,
		endpoint:           endpoint,
		token:              token,
		authHeader:         authHeader,
		authScheme:         authScheme,
		connectedAccountID: strings.TrimSpace(cfg.ConnectedAccountID),
		entityID:           strings.TrimSpace(cfg.EntityID),
		listAction:         listAction,
		listCommentsAction: listCommentsAction,
		createAction:       createAction,
		commentAction:      commentAction,
		targetParams:       targetParams,
		maxResponseBytes:   defaultResponseBytes,
		idByNumber:         make(map[int]string),
		numberByID:         make(map[string]int),
	}, nil
}

// ListOpen executes the configured list_action and indexes open issues.
func (t *ComposioTracker) ListOpen(ctx context.Context, label string) ([]ExistingIssue, error) {
	input := t.baseInput()
	if trimmed := strings.TrimSpace(label); trimmed != "" {
		input["label"] = trimmed
	}
	var data struct {
		Issues []struct {
			ID     string `json:"id"`
			Number int    `json:"number"`
			Title  string `json:"title"`
			Body   string `json:"body"`
		} `json:"issues"`
	}
	if err := t.execute(ctx, t.listAction, input, &data); err != nil {
		return nil, err
	}
	out := make([]ExistingIssue, 0, len(data.Issues))
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, issue := range data.Issues {
		if issue.ID == "" {
			continue
		}
		num := t.registerLocked(issue.Number, issue.ID)
		out = append(out, ExistingIssue{Number: num, Title: issue.Title, Body: issue.Body})
	}
	return out, nil
}

// ListComments executes the configured list_comments_action for a tracked issue.
func (t *ComposioTracker) ListComments(ctx context.Context, number int) ([]string, error) {
	issueID, err := t.resolveIssueID(number)
	if err != nil {
		return nil, err
	}
	input := t.baseInput()
	input["issue_id"] = issueID
	var data struct {
		Comments []struct {
			Body string `json:"body"`
		} `json:"comments"`
	}
	if err := t.execute(ctx, t.listCommentsAction, input, &data); err != nil {
		return nil, err
	}
	bodies := make([]string, 0, len(data.Comments))
	for _, c := range data.Comments {
		bodies = append(bodies, c.Body)
	}
	return bodies, nil
}

// CreateIssue executes the configured create_action and returns a tracked issue number.
func (t *ComposioTracker) CreateIssue(ctx context.Context, title, body string, labels []string) (int, error) {
	if strings.TrimSpace(title) == "" {
		return 0, errors.New("composio tracker: issue title is required")
	}
	input := t.baseInput()
	input["title"] = title
	input["body"] = body
	if len(labels) > 0 {
		input["labels"] = labels
	}
	var data struct {
		ID     string `json:"id"`
		Number int    `json:"number"`
	}
	if err := t.execute(ctx, t.createAction, input, &data); err != nil {
		return 0, err
	}
	if data.ID == "" {
		return 0, errors.New("composio tracker: create_action response missing issue id")
	}
	t.mu.Lock()
	num := t.registerLocked(data.Number, data.ID)
	t.mu.Unlock()
	return num, nil
}

// CreateComment executes the configured comment_action for a tracked issue.
func (t *ComposioTracker) CreateComment(ctx context.Context, number int, body string) (int64, error) {
	issueID, err := t.resolveIssueID(number)
	if err != nil {
		return 0, err
	}
	input := t.baseInput()
	input["issue_id"] = issueID
	input["body"] = body
	var data struct {
		ID json.RawMessage `json:"id"`
	}
	if err := t.execute(ctx, t.commentAction, input, &data); err != nil {
		return 0, err
	}
	return parseComposioCommentID(data.ID), nil
}

func parseComposioCommentID(raw json.RawMessage) int64 {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return 1
	}
	var str string
	if err := json.Unmarshal(raw, &str); err == nil {
		trimmed = strings.TrimSpace(str)
	}
	if parsed, err := strconv.ParseInt(trimmed, 10, 64); err == nil && parsed > 0 {
		return parsed
	}
	// Non-numeric opaque comment IDs (e.g. UUIDs) use sentinel 1 to satisfy IssueTracker's int64 return type.
	return 1
}

func (t *ComposioTracker) baseInput() map[string]any {
	out := make(map[string]any, len(t.targetParams)+4)
	maps.Copy(out, t.targetParams)
	return out
}

func (t *ComposioTracker) registerLocked(number int, id string) int {
	if existingNum, ok := t.numberByID[id]; ok {
		return existingNum
	}
	if number > 0 && t.idByNumber[number] == "" {
		t.idByNumber[number] = id
		t.numberByID[id] = number
		if number > t.nextNumber {
			t.nextNumber = number
		}
		return number
	}
	t.nextNumber++
	for t.idByNumber[t.nextNumber] != "" {
		t.nextNumber++
	}
	t.idByNumber[t.nextNumber] = id
	t.numberByID[id] = t.nextNumber
	return t.nextNumber
}

func (t *ComposioTracker) resolveIssueID(number int) (string, error) {
	if number <= 0 {
		return "", errors.New("composio tracker: issue number must be positive")
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	id := t.idByNumber[number]
	if id == "" {
		return "", fmt.Errorf("composio tracker: unknown issue number %d", number)
	}
	return id, nil
}

func (t *ComposioTracker) execute(ctx context.Context, action string, input map[string]any, target any) error {
	reqBody := map[string]any{
		"action": action,
		"input":  input,
	}
	if t.connectedAccountID != "" {
		reqBody["connected_account_id"] = t.connectedAccountID
	}
	if t.entityID != "" {
		reqBody["entity_id"] = t.entityID
	}
	encoded, err := json.Marshal(reqBody)
	if err != nil {
		return fmt.Errorf("composio tracker: encode %s request: %w", action, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.endpoint, bytes.NewReader(encoded))
	if err != nil {
		return fmt.Errorf("composio tracker: build %s request: %s", action, redactConnectorSecret(err.Error(), t.token))
	}
	if t.authScheme != "" && !strings.EqualFold(t.authScheme, "none") {
		req.Header.Set(t.authHeader, t.authScheme+" "+t.token)
	} else {
		req.Header.Set(t.authHeader, t.token)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := t.client.Do(req)
	if err != nil {
		return fmt.Errorf("composio tracker: %s failed: %s", action, redactConnectorSecret(err.Error(), t.token))
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, t.maxResponseBytes))
	if err != nil {
		return fmt.Errorf("composio tracker: read %s response: %s", action, redactConnectorSecret(err.Error(), t.token))
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return &APIError{
			Method:     http.MethodPost,
			Path:       action,
			StatusCode: resp.StatusCode,
			Body:       redactConnectorSecret(errorSnippet(raw), t.token),
		}
	}
	return t.decodeResponse(action, raw, target)
}

func (t *ComposioTracker) decodeResponse(action string, raw []byte, target any) error {
	var envelope struct {
		Successful *bool           `json:"successful"`
		Error      string          `json:"error"`
		Data       json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return fmt.Errorf("composio tracker: decode %s response: %w", action, err)
	}
	if envelope.Successful != nil && !*envelope.Successful {
		return fmt.Errorf("composio tracker: %s rejected: %s", action, redactConnectorSecret(envelope.Error, t.token))
	}
	if envelope.Error != "" {
		return fmt.Errorf("composio tracker: %s error: %s", action, redactConnectorSecret(envelope.Error, t.token))
	}
	payload := envelope.Data
	if len(bytes.TrimSpace(payload)) == 0 {
		payload = raw
	}
	if target != nil && len(bytes.TrimSpace(payload)) > 0 {
		if err := json.Unmarshal(payload, target); err != nil {
			return fmt.Errorf("composio tracker: decode %s data: %w", action, err)
		}
	}
	return nil
}
