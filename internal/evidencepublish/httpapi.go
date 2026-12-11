package evidencepublish

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

const maxAPIResponseBytes = 4 << 20

type apiDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// APIClient is the bounded read-only control/telemetry HTTP client used by
// the evidence projection command. The token is only sent as a bearer header
// and is never included in errors.
type APIClient struct {
	base   string
	token  string
	client apiDoer
}

func validAPIBase(raw string) bool {
	parsed, err := url.Parse(strings.TrimSuffix(raw, "/"))
	if err != nil {
		return false
	}
	return parsed.Hostname() != "" && (parsed.Scheme == "http" || parsed.Scheme == "https") && parsed.User == nil && parsed.RawQuery == "" && parsed.Fragment == ""
}

// NewAPIClient constructs a bounded read-only API client. Token may be empty
// for loopback test planes.
func NewAPIClient(baseURL, token, version string, timeout time.Duration) (*APIClient, error) {
	base := strings.TrimSuffix(baseURL, "/")
	if !validAPIBase(base) {
		return nil, errors.New("evidence API client requires a valid HTTP(S) base URL without userinfo or query")
	}
	if timeout <= 0 {
		return nil, errors.New("evidence API client timeout must be positive")
	}
	hc, err := httpclient.New("evidence-publisher", version)
	if err != nil {
		return nil, err
	}
	hc.Timeout = timeout
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &APIClient{base: base, token: token, client: hc}, nil
}

func (c *APIClient) getJSON(ctx context.Context, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path, nil)
	if err != nil {
		return fmt.Errorf("build GET %s request: %w", path, err)
	}
	req.Header.Set("Accept", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		message := err.Error()
		if c.token != "" {
			message = strings.ReplaceAll(message, c.token, "[redacted]")
		}
		return fmt.Errorf("GET %s: %s", path, message)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxAPIResponseBytes))
	if err != nil {
		return fmt.Errorf("read GET %s response: %w", path, err)
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		snippet := string(raw)
		if len(snippet) > 1024 {
			snippet = snippet[:1024]
		}
		if c.token != "" {
			snippet = strings.ReplaceAll(snippet, c.token, "[redacted]")
		}
		return fmt.Errorf("GET %s: status %d: %s", path, resp.StatusCode, snippet)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("decode GET %s response: %w", path, err)
	}
	return nil
}

// GetJob implements ControlPlane against GET /v1/control/jobs/{id}.
func (c *APIClient) GetJob(ctx context.Context, jobID string) (domain.Job, error) {
	var job domain.Job
	if strings.TrimSpace(jobID) == "" {
		return job, errors.New("job id is required")
	}
	if err := c.getJSON(ctx, "/v1/control/jobs/"+url.PathEscape(jobID), &job); err != nil {
		return job, err
	}
	return job, nil
}

// EventPage is one telemetry event page. Cursor semantics are the canonical
// exclusive event id cursor exposed by telemetry.
type EventPage struct {
	Items      []domain.Event `json:"items"`
	NextCursor *string        `json:"next_cursor"`
}

// ListEvents implements a telemetry event source against GET
// /v1/telemetry/events.
func (c *APIClient) ListEvents(ctx context.Context, cursor string) (EventPage, error) {
	path := "/v1/telemetry/events"
	if cursor != "" {
		path += "?cursor=" + url.QueryEscape(cursor)
	}
	var page EventPage
	if err := c.getJSON(ctx, path, &page); err != nil {
		return page, err
	}
	return page, nil
}

// EventSource is the telemetry read surface consumed by ProcessBatch.
type EventSource interface {
	ListEvents(ctx context.Context, cursor string) (EventPage, error)
}

// BatchResult summarizes one bounded projection pass.
type BatchResult struct {
	Scanned       int
	Published     int
	Skipped       int
	LastCursor    string
	SkipReasons   map[string]int
	TerminalError bool
}

func processEvent(ctx context.Context, publisher *Publisher, event domain.Event, result *BatchResult) error {
	if event.Type != "attempt.completed" {
		result.Skipped++
		result.SkipReasons["non_completion_event"]++
		result.LastCursor = event.ID
		return nil
	}
	err := publisher.PublishCompletion(ctx, event)
	if err == nil {
		result.Published++
		result.LastCursor = event.ID
		return nil
	}
	if !IsUnpublishable(err) {
		return err
	}
	var permanent *UnpublishableError
	_ = errors.As(err, &permanent)
	result.Skipped++
	result.SkipReasons[permanent.Reason]++
	result.LastCursor = event.ID
	return nil
}

func advanceEventCursor(page EventPage, fetchCursor string) (string, bool, error) {
	if page.NextCursor == nil || *page.NextCursor == "" {
		return "", false, nil
	}
	if *page.NextCursor == fetchCursor {
		return "", false, errors.New("telemetry event cursor did not advance")
	}
	return *page.NextCursor, true, nil
}

// ProcessBatch scans at most maxEvents canonical telemetry events, publishes
// completable attempt.completed evidence, and invokes saveCursor after each
// event whose final disposition is known. Permanent unpublishable evidence is
// skipped without becoming success; transport, control-plane, GitHub or
// remote-dedupe failures stop the batch before the cursor advances.
func ProcessBatch(ctx context.Context, source EventSource, publisher *Publisher, cursor string, maxEvents int, saveCursor func(string) error) (BatchResult, error) {
	if source == nil || publisher == nil || saveCursor == nil {
		return BatchResult{}, errors.New("evidence batch requires source, publisher and cursor persistence")
	}
	if maxEvents < 1 || maxEvents > 10000 {
		return BatchResult{}, errors.New("evidence batch max events must be in [1,10000]")
	}
	result := BatchResult{LastCursor: cursor, SkipReasons: map[string]int{}}
	fetchCursor := cursor
	for result.Scanned < maxEvents {
		page, err := source.ListEvents(ctx, fetchCursor)
		if err != nil {
			return result, fmt.Errorf("list telemetry events: %w", err)
		}
		if len(page.Items) == 0 {
			return result, nil
		}
		for _, event := range page.Items {
			if result.Scanned == maxEvents {
				return result, nil
			}
			result.Scanned++
			previousCursor := result.LastCursor
			if err := processEvent(ctx, publisher, event, &result); err != nil {
				result.TerminalError = true
				return result, err
			}
			if err := saveCursor(event.ID); err != nil {
				result.LastCursor = previousCursor
				result.TerminalError = true
				return result, fmt.Errorf("persist evidence cursor: %w", err)
			}
		}
		nextCursor, ok, err := advanceEventCursor(page, fetchCursor)
		if err != nil {
			result.TerminalError = true
			return result, err
		}
		if !ok {
			return result, nil
		}
		fetchCursor = nextCursor
	}
	return result, nil
}
