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
)

// LinearConfig configures the Linear status comment sync step.
type LinearConfig struct {
	APIKey       string
	Summary      string
	EventURL     string
	IssueIDs     string
	GitHubOutput string
	StepSummary  string
	Endpoint     string
	RetryDelay   time.Duration
	Client       *http.Client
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

// RunLinear posts status comments to Linear issues and records partial outcomes.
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
	posted := make([]string, 0)
	failed := make([]string, 0)

	for _, ident := range strings.Split(cfg.IssueIDs, ",") {
		ident = strings.TrimSpace(ident)
		if ident == "" {
			continue
		}
		res, err := queryLinearWithRetry(
			ctx, client, endpoint, cfg.APIKey,
			"query($id: String!) { issue(id: $id) { id identifier } }",
			map[string]any{"id": ident},
			delay,
		)
		if err != nil {
			failed = append(failed, ident)
			_ = appendLine(cfg.StepSummary, fmt.Sprintf("- `%s`: GEFAALD — `%s`", ident, truncate(err.Error(), 200)))
			_, _ = fmt.Fprintf(stdout, "::warning title=Linear sync::%s\n", EscapeWorkflowCommand(fmt.Sprintf("%s gefaald: %s", ident, truncate(err.Error(), 300))))
			continue
		}
		data, _ := res["data"].(map[string]any)
		issue, _ := data["issue"].(map[string]any)
		if issue == nil || stringField(issue, "id") == "" {
			_ = appendLine(cfg.StepSummary, fmt.Sprintf("- `%s`: niet gevonden in Linear (overgeslagen)", ident))
			continue
		}
		commentBody := fmt.Sprintf("**GitHub Auto-Sync (`Smart-load-orchestra`):** [%s](%s)", cfg.Summary, cfg.EventURL)
		_, err = callLinearGQL(
			ctx, client, endpoint, cfg.APIKey,
			"mutation($issueId: String!, $body: String!) { commentCreate(input: { issueId: $issueId, body: $body }) { success } }",
			map[string]any{"issueId": stringField(issue, "id"), "body": commentBody},
		)
		if err != nil {
			failed = append(failed, ident)
			_ = appendLine(cfg.StepSummary, fmt.Sprintf("- `%s`: GEFAALD — `%s`", ident, truncate(err.Error(), 200)))
			_, _ = fmt.Fprintf(stdout, "::warning title=Linear sync::%s\n", EscapeWorkflowCommand(fmt.Sprintf("%s gefaald: %s", ident, truncate(err.Error(), 300))))
			continue
		}
		posted = append(posted, ident)
		_ = appendLine(cfg.StepSummary, fmt.Sprintf("- `%s`: comment geplaatst", ident))
	}

	outLines := fmt.Sprintf("linear_posted=%s\nlinear_failed=%s", strings.Join(posted, ","), strings.Join(failed, ","))
	if err := appendLine(cfg.GitHubOutput, outLines); err != nil {
		_, _ = fmt.Fprintf(stderr, "sync-linear: write output: %v\n", err)
		return 1
	}
	if len(failed) > 0 {
		return 1
	}
	return 0
}
