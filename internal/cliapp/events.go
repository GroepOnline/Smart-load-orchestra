package cliapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetry"
)

const (
	telemetryEventsPath       = "/v1/telemetry/events"
	telemetryEventsStreamPath = "/v1/telemetry/events/stream"
	defaultEventsRetryDelay   = time.Second
)

type telemetryEvent struct {
	ID            string         `json:"id"`
	SchemaVersion string         `json:"schema_version,omitempty"`
	Revision      int            `json:"revision,omitempty"`
	CreatedAt     string         `json:"created_at"`
	UpdatedAt     string         `json:"updated_at,omitempty"`
	Type          string         `json:"type"`
	Provenance    string         `json:"provenance,omitempty"`
	Shard         int            `json:"shard"`
	FromSystemID  *string        `json:"from_system_id"`
	ToSystemID    *string        `json:"to_system_id"`
	Data          map[string]any `json:"data"`
}

type telemetryEventsPage struct {
	Items      []telemetryEvent `json:"items"`
	NextCursor string           `json:"next_cursor,omitempty"`
}

type eventsRequest struct {
	endpoint        string
	controlFallback bool
	cursor          string
	eventType       string
	jobID           string
	provenance      string
	limit           int
	hasLimit        bool
	all             bool
	follow          bool
	asJSON          bool
	retryDelay      time.Duration
}

func eventsCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	req, err := parseEventsRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	if req.follow {
		return followEvents(ctx, req, stdout, stderr)
	}
	return listEventsOnce(ctx, req, stdout, stderr)
}

func parseEventsRequest(args []string, stderr io.Writer) (eventsRequest, error) {
	var zero eventsRequest
	fs := pflag.NewFlagSet("events", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", telemetryEndpointFlagHelp)
	limit := fs.Int("limit", 0, "maximum number of matching events to return (must be > 0; cannot be combined with --all)")
	all := fs.Bool("all", false, "follow next_cursor to fetch all matching event pages (cannot be combined with --follow or --limit)")
	cursor := fs.String("cursor", "", "exclusive event cursor to start after")
	eventType := fs.String("type", "", "filter events by exact event type")
	jobID := fs.String("job-id", "", "filter events by exact data.job_id")
	provenance := fs.String("provenance", "", "filter events by provenance (internal or webhook)")
	follow := fs.Bool("follow", false, "stream live events over SSE until interrupted")
	asJSON := fs.Bool("json", false, "emit JSON page in one-shot mode or NDJSON lines when --follow is set")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 0 {
		return zero, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	if *all && *follow {
		return zero, fmt.Errorf("--all and --follow cannot be combined")
	}
	if *all && fs.Changed("limit") {
		return zero, fmt.Errorf("--all and --limit cannot be combined")
	}
	var hasLimit bool
	if fs.Changed("limit") {
		if *limit <= 0 {
			return zero, fmt.Errorf("--limit must be positive")
		}
		hasLimit = true
	}
	prov := strings.TrimSpace(*provenance)
	if prov != "" && prov != "internal" && prov != "webhook" {
		return zero, fmt.Errorf("--provenance must be internal or webhook")
	}
	ep, err := resolveTelemetryEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	return eventsRequest{
		endpoint:        ep.BaseURL,
		controlFallback: ep.ControlFallback,
		cursor:          strings.TrimSpace(*cursor),
		eventType:       strings.TrimSpace(*eventType),
		jobID:           strings.TrimSpace(*jobID),
		provenance:      prov,
		limit:           *limit,
		hasLimit:        hasLimit,
		all:             *all,
		follow:          *follow,
		asJSON:          *asJSON,
		retryDelay:      defaultEventsRetryDelay,
	}, nil
}

func eventsQueryPath(basePath, cursor, eventType, jobID, provenance string, limit int) string {
	q := url.Values{}
	if cursor != "" {
		q.Set("cursor", cursor)
	}
	if eventType != "" {
		q.Set("type", eventType)
	}
	if jobID != "" {
		q.Set("job_id", jobID)
	}
	if provenance != "" {
		q.Set("provenance", provenance)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	if len(q) == 0 {
		return basePath
	}
	return basePath + "?" + q.Encode()
}

func listEventsOnce(ctx context.Context, req eventsRequest, stdout, stderr io.Writer) error {
	matched := make([]telemetryEvent, 0)
	cursor := req.cursor
	seen := map[string]bool{}
	if cursor != "" {
		seen[cursor] = true
	}
	retryDelay := req.retryDelay
	if retryDelay <= 0 {
		retryDelay = defaultEventsRetryDelay
	}
	var (
		nextCursor     string
		serverMaxLimit int
		omitLimit      bool
	)
	for {
		pageLimit := boundedEventPageLimit(req, len(matched), serverMaxLimit, omitLimit)
		page, err := callWithFollowRetry(ctx, retryDelay, func() (telemetryEventsPage, error) {
			return fetchEventsPage(ctx, req.endpoint, req.controlFallback, cursor, req.eventType, req.jobID, req.provenance, pageLimit)
		})
		if err != nil {
			if nextMax, adapted := adaptEventRequestLimit(err, pageLimit); adapted {
				if nextMax > 0 {
					serverMaxLimit = nextMax
				} else {
					omitLimit = true
				}
				continue
			}
			return err
		}
		var reachedLimit bool
		matched, nextCursor, reachedLimit = appendFilteredEvents(matched, page, req)
		if (!req.hasLimit && !req.all) || reachedLimit || page.NextCursor == "" || seen[page.NextCursor] {
			break
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
	if req.asJSON {
		return writeJSONLine(stdout, telemetryEventsPage{
			Items:      matched,
			NextCursor: nextCursor,
		})
	}
	if err := writeEventsTable(stdout, matched); err != nil {
		return err
	}
	writeEventsCursorHint(stderr, nextCursor)
	return nil
}

func appendFilteredEvents(dst []telemetryEvent, page telemetryEventsPage, req eventsRequest) ([]telemetryEvent, string, bool) {
	lastID := ""
	for i, ev := range page.Items {
		if ev.ID != "" {
			lastID = ev.ID
		}
		if !matchesEventFilter(ev, req.eventType, req.jobID, req.provenance) {
			continue
		}
		dst = append(dst, ev)
		if req.hasLimit && len(dst) >= req.limit {
			if i+1 < len(page.Items) && hasMatchingEvent(page.Items[i+1:], req.eventType, req.jobID, req.provenance) {
				if lastID != "" {
					return dst, lastID, true
				}
				return dst, "", true
			}
			return dst, page.NextCursor, true
		}
	}
	return dst, page.NextCursor, false
}

func hasMatchingEvent(items []telemetryEvent, eventType, jobID, provenance string) bool {
	for _, ev := range items {
		if matchesEventFilter(ev, eventType, jobID, provenance) {
			return true
		}
	}
	return false
}

func fetchEventsPage(ctx context.Context, endpoint string, controlFallback bool, cursor, eventType, jobID, provenance string, limit int) (telemetryEventsPage, error) {
	path := eventsQueryPath(telemetryEventsPath, cursor, eventType, jobID, provenance, limit)
	body, err := telemetryGetJSONBody(ctx, endpoint, controlFallback, path)
	if err != nil {
		return telemetryEventsPage{}, err
	}
	var page telemetryEventsPage
	if err := json.Unmarshal(body, &page); err != nil {
		return telemetryEventsPage{}, fmt.Errorf("decode %s response: %w", path, err)
	}
	return page, nil
}

func matchesEventFilter(ev telemetryEvent, eventType, jobID, provenance string) bool {
	if eventType != "" && ev.Type != eventType {
		return false
	}
	if jobID != "" && eventJobID(ev) != jobID {
		return false
	}
	return provenance == "" || ev.Provenance == provenance
}

func eventJobID(ev telemetryEvent) string {
	if ev.Data == nil {
		return ""
	}
	raw, ok := ev.Data["job_id"]
	if !ok || raw == nil {
		return ""
	}
	if s, ok := raw.(string); ok {
		return s
	}
	return fmt.Sprint(raw)
}

type eventStreamState struct {
	emitted         int
	serverMaxLimit  int
	omitLimit       bool
	lastStreamLimit int
	headerWrote     bool
}

func followEvents(ctx context.Context, req eventsRequest, stdout, stderr io.Writer) error {
	retryDelay := req.retryDelay
	if retryDelay <= 0 {
		retryDelay = defaultEventsRetryDelay
	}
	state := &eventStreamState{}
	_, _, err := telemetry.FollowSSEStream(ctx, telemetry.SSEFollowOptions{
		StreamName:    "event",
		InitialCursor: req.cursor,
		RetryDelay:    retryDelay,
		MaxRetries:    maxFollowRetries,
		BuildPath: func(cursor string) string {
			streamLimit := boundedEventPageLimit(req, state.emitted, state.serverMaxLimit, state.omitLimit)
			state.lastStreamLimit = streamLimit
			return eventsQueryPath(telemetryEventsStreamPath, cursor, req.eventType, req.jobID, req.provenance, streamLimit)
		},
		Open: func(callCtx context.Context, path string, hdr http.Header) (*http.Response, error) {
			return apiDo(callCtx, http.MethodGet, req.endpoint+path, nil, hdr, false)
		},
		ReadBody: readBody,
		HandleStatus: func(path string, res *http.Response, body []byte) (bool, bool, error) {
			respErr := responseError(http.MethodGet, path, res, body)
			if nextMax, adapted := adaptEventRequestLimit(respErr, state.lastStreamLimit); adapted {
				if nextMax > 0 {
					state.serverMaxLimit = nextMax
				} else {
					state.omitLimit = true
				}
				return true, false, nil
			}
			return false, false, annotateTelemetry404(respErr, req.controlFallback)
		},
		IsTransient: isTransientFollowError,
		WrapReadError: func(_ string, err error) error {
			return &transportError{
				Msg:   fmt.Sprintf("read event stream: %s", redactCredential(err.Error())),
				Cause: sanitizedTransportCause(err),
			}
		},
		Backoff: followBackoff,
		Sleep:   sleepWithContext,
		OnReconnect: func(attempt, maxRetries int, delay time.Duration, cursor string, err error) {
			writeFollowReconnectNotice(stderr, attempt, maxRetries, delay, cursor, err)
		},
		OnEvent: func(_ string, cursor string, ev telemetry.SSEEvent) (telemetry.SSEEventOutcome, error) {
			return handleStreamEvent(cursor, ev, req, state, stdout)
		},
	})
	return err
}

func handleStreamEvent(
	cursor string,
	ev telemetry.SSEEvent,
	req eventsRequest,
	state *eventStreamState,
	stdout io.Writer,
) (telemetry.SSEEventOutcome, error) {
	cursorSet := false
	if ev.HasID {
		cursor = ev.ID
		cursorSet = true
	}
	if len(ev.Data) == 0 {
		return telemetry.SSEEventOutcome{Cursor: cursor, CursorSet: cursorSet}, nil
	}
	var parsed telemetryEvent
	if err := json.Unmarshal(ev.Data, &parsed); err != nil {
		return telemetry.SSEEventOutcome{Cursor: cursor, CursorSet: cursorSet}, fmt.Errorf("decode SSE event payload: %w", err)
	}
	if parsed.ID == "" && ev.ID != "" {
		parsed.ID = ev.ID
	}
	if parsed.Type == "" && ev.Event != "" {
		parsed.Type = ev.Event
	}
	if parsed.ID != "" {
		cursor = parsed.ID
		cursorSet = true
	}
	if !matchesEventFilter(parsed, req.eventType, req.jobID, req.provenance) {
		return telemetry.SSEEventOutcome{Cursor: cursor, CursorSet: cursorSet, Progressed: true}, nil
	}
	if err := emitStreamEvent(parsed, req, state, stdout); err != nil {
		return telemetry.SSEEventOutcome{Cursor: cursor, CursorSet: cursorSet, Progressed: true}, err
	}
	state.emitted++
	done := req.hasLimit && state.emitted >= req.limit
	return telemetry.SSEEventOutcome{Cursor: cursor, CursorSet: cursorSet, Done: done, Progressed: true}, nil
}

func emitStreamEvent(ev telemetryEvent, req eventsRequest, state *eventStreamState, stdout io.Writer) error {
	if req.asJSON {
		return writeJSONLine(stdout, ev)
	}
	if !state.headerWrote {
		if err := writeStreamEventHeader(stdout); err != nil {
			return err
		}
		state.headerWrote = true
	}
	return writeStreamEventRow(stdout, ev)
}
