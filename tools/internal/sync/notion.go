package sync

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	// DefaultNotionBaseURL is the Notion REST API origin.
	DefaultNotionBaseURL = "https://api.notion.com"
	notionVersion        = "2022-06-28"
	notionUserAgent      = "chefgroep-exec-sync-notion/1.0"
)

var notionHTTPStatusHints = map[int]string{
	401: "NOTION_TOKEN is ongeldig of ingetrokken",
	403: "integratie mist schrijfrechten",
	404: "integratie is niet gedeeld met deze pagina (Notion antwoordt 404 voor objecten zonder toegang)",
	429: "rate limit",
}

// NotionConfig configures the Notion changelog append sync step.
type NotionConfig struct {
	Token        string
	PageID       string
	Summary      string
	EventURL     string
	IssueIDs     string
	GitHubOutput string
	StepSummary  string
	BaseURL      string
	RetryDelay   time.Duration
	Now          func() time.Time
	Client       *http.Client
}

type notionHTTPError struct {
	code   int
	detail string
}

func (e *notionHTTPError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.code, e.detail)
}

func callNotion(ctx context.Context, client *http.Client, method, reqURL, token string, payload any) ([]byte, error) {
	var bodyReader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		bodyReader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, reqURL, bodyReader)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Notion-Version", notionVersion)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", notionUserAgent)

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
		return nil, &notionHTTPError{code: resp.StatusCode, detail: truncate(string(raw), 500)}
	}
	return raw, nil
}

func preflightNotionWithRetry(ctx context.Context, client *http.Client, reqURL, token string, delay time.Duration) error {
	// Bounded retry (2 attempts) ONLY for read-only preflight GET on network errors.
	// HTTP status errors fail immediately; PATCH append is never retried.
	var lastErr error
	for attempt := 1; attempt <= 2; attempt++ {
		_, err := callNotion(ctx, client, http.MethodGet, reqURL, token, nil)
		if err == nil {
			return nil
		}
		if _, ok := errors.AsType[*notionHTTPError](err); ok {
			return err
		}
		lastErr = err
		if attempt == 1 && delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return lastErr
}

func reportNotionError(err error, pageID string, stdout, stderr io.Writer) int {
	if he, ok := errors.AsType[*notionHTTPError](err); ok {
		hint, found := notionHTTPStatusHints[he.code]
		if !found {
			hint = "onverwachte Notion-respons"
		}
		msg := fmt.Sprintf("%d %s | page=%s | %s", he.code, hint, pageID, he.detail)
		_, _ = fmt.Fprintf(stdout, "::error title=Notion sync failed::%s\n", EscapeWorkflowCommand(msg))
		return 1
	}
	_, _ = fmt.Fprintf(stderr, "sync-notion: %v\n", err)
	return 1
}

// RunNotion performs the read-only preflight GET and appends a compact changelog bullet.
func RunNotion(ctx context.Context, cfg NotionConfig, stdout, stderr io.Writer) int {
	base := strings.TrimRight(cfg.BaseURL, "/")
	if base == "" {
		base = DefaultNotionBaseURL
	}
	client := cfg.Client
	if client == nil {
		client = &http.Client{Timeout: 20 * time.Second}
	}
	delay := cfg.RetryDelay
	if delay == 0 {
		delay = 3 * time.Second
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = clock.Now
	}

	pageURL := fmt.Sprintf("%s/v1/pages/%s", base, cfg.PageID)
	if err := preflightNotionWithRetry(ctx, client, pageURL, cfg.Token, delay); err != nil {
		return reportNotionError(err, cfg.PageID, stdout, stderr)
	}

	ts := nowFn().UTC().Format("2006-01-02 15:04 UTC")
	issues := ""
	if cfg.IssueIDs != "" {
		issues = fmt.Sprintf(" [%s]", cfg.IssueIDs)
	}
	payload := map[string]any{
		"children": []any{
			map[string]any{
				"object": "block",
				"type":   "bulleted_list_item",
				"bulleted_list_item": map[string]any{
					"rich_text": []any{
						map[string]any{"type": "text", "text": map[string]any{"content": fmt.Sprintf("[Auto-Sync %s]%s ", ts, issues)}},
						map[string]any{"type": "text", "text": map[string]any{"content": cfg.Summary, "link": map[string]any{"url": cfg.EventURL}}},
					},
				},
			},
		},
	}

	blocksURL := fmt.Sprintf("%s/v1/blocks/%s/children", base, cfg.PageID)
	if _, err := callNotion(ctx, client, http.MethodPatch, blocksURL, cfg.Token, payload); err != nil {
		return reportNotionError(err, cfg.PageID, stdout, stderr)
	}
	if err := appendLine(cfg.GitHubOutput, "notion_appended=1"); err != nil {
		_, _ = fmt.Fprintf(stderr, "sync-notion: write output: %v\n", err)
		return 1
	}
	if cfg.StepSummary != "" {
		_ = appendLine(cfg.StepSummary, "### Notion sync\n"+fmt.Sprintf("- Changelog-regel geplaatst op SPEC-BUILD-EXEC-01 (%s)", ts))
	}
	_, _ = fmt.Fprintf(stdout, "appended changelog entry for %s\n", cfg.EventURL)
	return 0
}
