package cliapp

import (
	"bufio"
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
)

const (
	telemetryEventsPath       = "/v1/telemetry/events"
	telemetryEventsStreamPath = "/v1/telemetry/events/stream"
	defaultEventsRetryDelay   = time.Second
	initialSSEBufferBytes     = 64 << 10
	maxSSELineBytes           = 1 << 20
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
		endpoint:        ep.baseURL,
		controlFallback: ep.controlFallback,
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
	cursor         string
	retryDelay     time.Duration
	emitted        int
	serverMaxLimit int
	omitLimit      bool
	headerWrote    bool
}

func followEvents(ctx context.Context, req eventsRequest, stdout, stderr io.Writer) error {
	retryDelay := req.retryDelay
	if retryDelay <= 0 {
		retryDelay = defaultEventsRetryDelay
	}
	state := &eventStreamState{
		cursor:     req.cursor,
		retryDelay: retryDelay,
	}
	consecutive := 0
	for {
		done, progressed, err := streamEventsOnce(ctx, req, state, stdout)
		if done {
			return nil
		}
		if ctx.Err() != nil {
			return nil //nolint:nilerr // graceful stream stop on context cancellation
		}
		if progressed {
			consecutive = 0
		}
		if err != nil && !isTransientFollowError(err) {
			return err
		}
		consecutive++
		if consecutive > maxFollowRetries {
			if err != nil {
				return err
			}
			return fmt.Errorf("event stream closed unexpectedly after %d retries", maxFollowRetries)
		}
		delay := followBackoff(state.retryDelay, consecutive)
		writeFollowReconnectNotice(stderr, consecutive, maxFollowRetries, delay, state.cursor, err)
		if !sleepWithContext(ctx, delay) {
			return nil
		}
	}
}

func streamEventsOnce(ctx context.Context, req eventsRequest, state *eventStreamState, stdout io.Writer) (bool, bool, error) {
	for {
		streamLimit := boundedEventPageLimit(req, state.emitted, state.serverMaxLimit, state.omitLimit)
		path := eventsQueryPath(telemetryEventsStreamPath, state.cursor, req.eventType, req.jobID, req.provenance, streamLimit)
		hdr := http.Header{"Accept": []string{"text/event-stream"}}
		res, err := apiDo(ctx, http.MethodGet, req.endpoint+path, nil, hdr, false)
		if err != nil {
			return false, false, err
		}
		if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
			body, readErr := readBody(res)
			if readErr != nil {
				return false, false, readErr
			}
			respErr := responseError(http.MethodGet, path, res, body)
			if nextMax, adapted := adaptEventRequestLimit(respErr, streamLimit); adapted {
				if nextMax > 0 {
					state.serverMaxLimit = nextMax
				} else {
					state.omitLimit = true
				}
				continue
			}
			return false, false, annotateTelemetry404(respErr, req.controlFallback)
		}
		defer func() { _ = res.Body.Close() }()
		return consumeSSEStream(ctx, res.Body, req, state, stdout)
	}
}

type sseFrame struct {
	id        string
	event     string
	dataLines []string
	hasData   bool
}

func consumeSSEStream(ctx context.Context, body io.Reader, req eventsRequest, state *eventStreamState, stdout io.Writer) (bool, bool, error) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, initialSSEBufferBytes), maxSSELineBytes)
	var (
		frame      sseFrame
		progressed bool
	)
	for scanner.Scan() {
		if ctx.Err() != nil {
			return true, progressed, nil //nolint:nilerr // graceful SSE stop on context cancellation
		}
		line := scanner.Text()
		if line == "" {
			done, ok, err := dispatchSSEFrame(&frame, req, state, stdout)
			if ok {
				progressed = true
			}
			if err != nil || done {
				return done, progressed, err
			}
			continue
		}
		parseSSELine(line, &frame, state)
	}
	if ctx.Err() != nil {
		return true, progressed, nil //nolint:nilerr // graceful SSE stop on context cancellation
	}
	if err := scanner.Err(); err != nil {
		return false, progressed, &transportError{
			msg:   fmt.Sprintf("read event stream: %s", redactCredential(err.Error())),
			cause: sanitizedTransportCause(err),
		}
	}
	return false, progressed, nil
}

func parseSSELine(line string, frame *sseFrame, state *eventStreamState) {
	if strings.HasPrefix(line, ":") {
		return
	}
	field, value, found := strings.Cut(line, ":")
	if !found {
		field = line
		value = ""
	} else if strings.HasPrefix(value, " ") {
		value = value[1:]
	}
	switch field {
	case "id":
		if !strings.ContainsRune(value, '\x00') {
			frame.id = value
			state.cursor = value
		}
	case "event":
		frame.event = value
	case "data":
		frame.dataLines = append(frame.dataLines, value)
		frame.hasData = true
	case "retry":
		if ms, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64); err == nil && ms > 0 {
			const maxRetryMS = int64(maxFollowBackoff / time.Millisecond)
			if ms >= maxRetryMS {
				state.retryDelay = maxFollowBackoff
			} else {
				state.retryDelay = time.Duration(ms) * time.Millisecond
			}
		}
	}
}

func dispatchSSEFrame(frame *sseFrame, req eventsRequest, state *eventStreamState, stdout io.Writer) (bool, bool, error) {
	hasData := frame.hasData
	dataPayload := strings.Join(frame.dataLines, "\n")
	frameID := frame.id
	frameEvent := frame.event
	frame.event = ""
	frame.dataLines = frame.dataLines[:0]
	frame.hasData = false
	if !hasData {
		return false, false, nil
	}
	var ev telemetryEvent
	if err := json.Unmarshal([]byte(dataPayload), &ev); err != nil {
		return false, false, fmt.Errorf("decode SSE event payload: %w", err)
	}
	if ev.ID == "" && frameID != "" {
		ev.ID = frameID
	}
	if ev.Type == "" && frameEvent != "" {
		ev.Type = frameEvent
	}
	if ev.ID != "" {
		state.cursor = ev.ID
	}
	if !matchesEventFilter(ev, req.eventType, req.jobID, req.provenance) {
		return false, true, nil
	}
	if err := emitStreamEvent(ev, req, state, stdout); err != nil {
		return false, true, err
	}
	state.emitted++
	if req.hasLimit && state.emitted >= req.limit {
		return true, true, nil
	}
	return false, true, nil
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
