package insight

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
)

// ComposioTracker implements [IssueTracker] by executing allowlisted Composio
// workflow actions dynamically configured via [TrackerConfig].
type ComposioTracker struct {
	client           httpDoer
	endpoint         string
	token            string
	authMode         AuthMode
	toolkit          string
	createAction     string
	commentAction    string
	listAction       string
	entityID         string
	maxResponseBytes int64

	mu      sync.Mutex
	nextNum int
	numToID map[int]string
	idToNum map[string]int
}

// NewComposioTracker builds a fail-closed Composio action tracker.
func NewComposioTracker(cfg TrackerConfig) (*ComposioTracker, error) {
	if strings.TrimSpace(cfg.Token) == "" {
		return nil, errors.New("composio tracker requires a token")
	}
	createAction := strings.TrimSpace(cfg.Action)
	if createAction == "" {
		return nil, errors.New("composio tracker requires action")
	}
	endpoint, err := validateTrackerEndpoint("composio", cfg.Endpoint)
	if err != nil {
		return nil, err
	}
	authMode, err := normalizeAuthMode(cfg.AuthMode)
	if err != nil {
		return nil, err
	}
	client, err := newConnectorHTTPClient("insight-composio", cfg.Version, cfg.Timeout)
	if err != nil {
		return nil, err
	}
	return &ComposioTracker{
		client:           client,
		endpoint:         endpoint,
		token:            strings.TrimSpace(cfg.Token),
		authMode:         authMode,
		toolkit:          strings.TrimSpace(cfg.Toolkit),
		createAction:     createAction,
		commentAction:    strings.TrimSpace(cfg.CommentAction),
		listAction:       strings.TrimSpace(cfg.ListAction),
		entityID:         strings.TrimSpace(cfg.EntityID),
		maxResponseBytes: defaultResponseBytes,
		nextNum:          1,
		numToID:          make(map[int]string),
		idToNum:          make(map[string]int),
	}, nil
}

// ExternalID returns the provider-native execution/item ID for a local number.
func (t *ComposioTracker) ExternalID(number int) string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.numToID[number]
}

func (t *ComposioTracker) registerID(extID string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	if extID != "" {
		if num, ok := t.idToNum[extID]; ok {
			return num
		}
	}
	num := t.nextNum
	t.nextNum++
	if extID == "" {
		extID = fmt.Sprintf("composio-%s-%d", t.createAction, num)
	}
	t.idToNum[extID] = num
	t.numToID[num] = extID
	return num
}

func (t *ComposioTracker) lookupID(number int) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	id, ok := t.numToID[number]
	if !ok || id == "" {
		return "", fmt.Errorf("composio tracker: unknown issue reference #%d", number)
	}
	return id, nil
}

// ListOpen queries open items via list_action if configured; when no list_action
// is configured, it returns an empty slice so create actions can proceed.
func (t *ComposioTracker) ListOpen(ctx context.Context, label string) ([]ExistingIssue, error) {
	if t.listAction == "" {
		return nil, nil
	}
	var resp struct {
		Data struct {
			Items []struct {
				ID    string `json:"id"`
				Title string `json:"title"`
				Body  string `json:"body"`
			} `json:"items"`
		} `json:"data"`
	}
	input := map[string]any{"label": label}
	if err := t.execute(ctx, t.listAction, input, &resp); err != nil {
		return nil, err
	}
	issues := make([]ExistingIssue, 0, len(resp.Data.Items))
	for _, item := range resp.Data.Items {
		if strings.TrimSpace(item.ID) == "" {
			continue
		}
		num := t.registerID(item.ID)
		issues = append(issues, ExistingIssue{
			Number:     num,
			ExternalID: item.ID,
			Title:      item.Title,
			Body:       item.Body,
		})
	}
	return issues, nil
}

// ListComments returns no prior comments for Composio actions unless embedded in issue body.
func (t *ComposioTracker) ListComments(_ context.Context, number int) ([]string, error) {
	if _, err := t.lookupID(number); err != nil {
		return nil, err
	}
	return nil, nil
}

// CreateIssue executes the configured Composio create action.
func (t *ComposioTracker) CreateIssue(ctx context.Context, title, body string, labels []string) (int, error) {
	if strings.TrimSpace(title) == "" {
		return 0, errors.New("issue title is required")
	}
	input := map[string]any{
		"title":  title,
		"body":   body,
		"labels": labels,
	}
	var resp struct {
		Successful bool   `json:"successful"`
		ID         string `json:"id"`
		Data       struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := t.execute(ctx, t.createAction, input, &resp); err != nil {
		return 0, err
	}
	extID := strings.TrimSpace(resp.Data.ID)
	if extID == "" {
		extID = strings.TrimSpace(resp.ID)
	}
	return t.registerID(extID), nil
}

// CreateComment executes the configured Composio comment action.
func (t *ComposioTracker) CreateComment(ctx context.Context, number int, body string) (int64, error) {
	extID, err := t.lookupID(number)
	if err != nil {
		return 0, err
	}
	action := t.commentAction
	if action == "" {
		return 0, errors.New("composio tracker requires comment_action to post recurrence comments")
	}
	input := map[string]any{
		"issue_id": extID,
		"body":     body,
	}
	if err := t.execute(ctx, action, input, nil); err != nil {
		return 0, err
	}
	return int64(number), nil
}

func (t *ComposioTracker) execute(ctx context.Context, action string, input map[string]any, output any) error {
	targetURL := fmt.Sprintf("%s/%s/execute", t.endpoint, url.PathEscape(action))
	payloadMap := map[string]any{"input": input}
	if t.entityID != "" {
		payloadMap["entityId"] = t.entityID
	}
	if t.toolkit != "" {
		payloadMap["toolkit"] = t.toolkit
	}
	encoded, err := json.Marshal(payloadMap)
	if err != nil {
		return fmt.Errorf("encode composio request: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(encoded))
	if err != nil {
		return fmt.Errorf("build composio request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if t.authMode == AuthModeAPIKey {
		req.Header.Set("x-api-key", t.token)
	} else {
		req.Header.Set("Authorization", "Bearer "+t.token)
	}
	resp, err := t.client.Do(req)
	if err != nil {
		return fmt.Errorf("composio request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(resp.Body, t.maxResponseBytes))
	if err != nil {
		return fmt.Errorf("read composio response: %w", err)
	}
	if resp.StatusCode == http.StatusUnauthorized {
		return errors.New("composio_auth_failed: unauthorized (401)")
	}
	if resp.StatusCode == http.StatusForbidden {
		return errors.New("composio_scope_denied: forbidden (403)")
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("composio_upstream_error: status %d", resp.StatusCode)
	}
	if output != nil && len(bytes.TrimSpace(data)) > 0 {
		if err := json.Unmarshal(data, output); err != nil {
			return fmt.Errorf("decode composio response: %w", err)
		}
	}
	return nil
}
