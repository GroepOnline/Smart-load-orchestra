package observability

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultPostHogHost       = "https://eu.i.posthog.com"
	defaultPostHogDistinctID = "smart-load-orchestra"

	// Allowlisted operational lifecycle events for PostHog EU capture.
	EventOrchestraStarted   = "orchestra_started"
	EventJobAdmitted        = "job_admitted"
	EventJobCompleted       = "job_completed"
	EventJobFailed          = "job_failed"
	EventScheduleTriggered  = "schedule_triggered"
	EventApprovalDecided    = "approval_decided"
	EventLeaseExpired       = "lease_expired"
	EventFeatureFlagCalled  = "$feature_flag_called"
	EventAIGeneration       = "$ai_generation"
	EventAISpan             = "$ai_span"
	EventAITrace            = "$ai_trace"
	EventPWASessionStarted  = "pwa_session_started"
	EventPWAInstallPrompted = "pwa_install_prompted" //nolint:gosec // constant names a PostHog operational event, not a credential
	EventPWAInstalled       = "pwa_installed"
	EventMobileQuickAction  = "mobile_quick_action"
)

var allowedOperationalEvents = map[string]struct{}{
	EventOrchestraStarted:  {},
	EventJobAdmitted:       {},
	EventJobCompleted:      {},
	EventJobFailed:         {},
	EventScheduleTriggered: {},
	EventApprovalDecided:   {},
	EventLeaseExpired:      {},
	EventFeatureFlagCalled: {},
	EventAIGeneration:      {}, EventAISpan: {}, EventAITrace: {},
	EventPWASessionStarted: {}, EventPWAInstallPrompted: {}, EventPWAInstalled: {}, EventMobileQuickAction: {},
}

var (
	piiExactKeys = map[string]struct{}{"ip": {}, "name": {}, "sub": {}}
	piiFragments = []string{
		"email", "ipaddress", "remoteaddr", "clientip", "xforwardedfor", "phone",
		"fullname", "firstname", "lastname", "username", "useragent", "address",
		"postalcode", "ssn", "person", "userid", "subject",
	}
	inlineEmailRe = regexp.MustCompile(`[a-zA-Z0-9._%+\-]+@[a-zA-Z0-9.\-]+\.[a-zA-Z]{2,}`)
)

// IsAllowedOperationalEvent reports whether name is in the strict operational
// lifecycle event allowlist for PostHog capture.
func IsAllowedOperationalEvent(name string) bool {
	_, ok := allowedOperationalEvents[name]
	return ok
}

// PostHogConfig configures opt-in, privacy-safe PostHog EU operational event
// capture. Leaving APIKey empty disables the integration cleanly (returns nil, nil).
type PostHogConfig struct {
	APIKey             string
	PersonalAPIKey     string
	Host               string
	DistinctID         string
	ServiceName        string
	Environment        string
	ServiceVersion     string
	Client             Doer
	Buffer             int
	ExportTimeout      time.Duration
	FlagPollInterval   time.Duration
	FlagRequestTimeout time.Duration
}

type postHogEvent struct {
	name       string
	timestamp  time.Time
	properties map[string]any
}

// PostHogExporter asynchronously delivers allowlisted, privacy-scrubbed
// operational lifecycle events to PostHog EU with $process_person_profile=false
// and optionally polls local feature-flag definitions for fail-open evaluation.
// A nil receiver is a safe zero-cost no-op.
type PostHogExporter struct {
	apiKey             string
	personalAPIKey     string
	host               string
	endpoint           string
	distinctID         string
	serviceName        string
	environment        string
	serviceVersion     string
	client             Doer
	timeout            time.Duration
	flagPollInterval   time.Duration
	flagRequestTimeout time.Duration
	flagSnapshot       atomic.Pointer[postHogFlagSnapshot]
	queue              chan postHogEvent
	ctx                context.Context
	cancel             context.CancelFunc
	flagCtx            context.Context
	flagCancel         context.CancelFunc
	worker             sync.WaitGroup
	exporterCloseState
	dropped atomic.Int64
}

// NewPostHogExporter validates cfg and starts a bounded async PostHog capture
// worker. When cfg.APIKey is empty it returns (nil, nil).
func NewPostHogExporter(cfg PostHogConfig) (*PostHogExporter, error) {
	apiKey := strings.TrimSpace(cfg.APIKey)
	if apiKey == "" {
		return nil, nil
	}
	if !isValidHeaderValue(apiKey) {
		return nil, fmt.Errorf("observability: invalid PostHog API key")
	}
	if cfg.Client == nil {
		return nil, fmt.Errorf("observability: PostHog exporter requires an HTTP client")
	}
	if cfg.ExportTimeout <= 0 {
		return nil, fmt.Errorf("observability: PostHog exporter requires a positive ExportTimeout")
	}
	host := strings.TrimSpace(cfg.Host)
	if host == "" {
		host = defaultPostHogHost
	}
	cleanHost, err := validatePostHogHost(host)
	if err != nil {
		return nil, fmt.Errorf("observability: invalid PostHog host %q: %w", cfg.Host, err)
	}
	personalAPIKey := strings.TrimSpace(cfg.PersonalAPIKey)
	if personalAPIKey != "" && !isValidHeaderValue(personalAPIKey) {
		return nil, fmt.Errorf("observability: invalid PostHog personal API key")
	}
	distinctID := strings.TrimSpace(cfg.DistinctID)
	if distinctID == "" {
		distinctID = defaultPostHogDistinctID
	}
	serviceName := strings.TrimSpace(cfg.ServiceName)
	if serviceName == "" {
		serviceName = defaultPostHogDistinctID
	}
	buffer := cfg.Buffer
	if buffer <= 0 {
		buffer = defaultExportBuffer
	}
	flagTimeout := cfg.FlagRequestTimeout
	if flagTimeout <= 0 {
		flagTimeout = cfg.ExportTimeout
	}
	ctx, cancel := context.WithCancel(context.Background())
	flagCtx, flagCancel := context.WithCancel(context.Background())
	e := &PostHogExporter{
		apiKey:             apiKey,
		personalAPIKey:     personalAPIKey,
		host:               cleanHost,
		endpoint:           cleanHost + "/capture/",
		distinctID:         distinctID,
		serviceName:        serviceName,
		environment:        strings.TrimSpace(cfg.Environment),
		serviceVersion:     strings.TrimSpace(cfg.ServiceVersion),
		client:             cfg.Client,
		timeout:            cfg.ExportTimeout,
		flagPollInterval:   cfg.FlagPollInterval,
		flagRequestTimeout: flagTimeout,
		queue:              make(chan postHogEvent, buffer),
		ctx:                ctx,
		cancel:             cancel,
		flagCtx:            flagCtx,
		flagCancel:         flagCancel,
	}
	e.worker.Add(1)
	go e.run()
	if personalAPIKey != "" && cfg.FlagPollInterval > 0 {
		e.worker.Add(1)
		go e.runFlagPoller()
	}
	return e, nil
}

// Capture enqueues an allowlisted operational event with scrubbed properties
// and $process_person_profile set to false. Disallowed event names, full queues,
// and post-shutdown calls are dropped without blocking.
func (e *PostHogExporter) Capture(event string, properties map[string]any) {
	if e == nil {
		return
	}
	if !IsAllowedOperationalEvent(event) {
		e.dropped.Add(1)
		return
	}
	props := scrubPostHogProperties(properties)
	if e.serviceName != "" {
		props["service"] = e.serviceName
	}
	if e.environment != "" {
		props["environment"] = e.environment
	}
	if e.serviceVersion != "" {
		props["service_version"] = e.serviceVersion
	}
	props["$process_person_profile"] = false

	item := postHogEvent{
		name:       event,
		timestamp:  clock.NowUTC(),
		properties: props,
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		e.dropped.Add(1)
		return
	}
	select {
	case e.queue <- item:
	default:
		e.dropped.Add(1)
	}
}

// Dropped reports how many events were discarded because the event name was not
// allowlisted, the queue was full, or the exporter had already shut down.
func (e *PostHogExporter) Dropped() int64 {
	if e == nil {
		return 0
	}
	return e.dropped.Load()
}

// Shutdown stops accepting events, drains queued events, and waits until ctx
// expires.
func (e *PostHogExporter) Shutdown(ctx context.Context) error {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	close(e.queue)
	e.mu.Unlock()
	if e.flagCancel != nil {
		e.flagCancel()
	}

	done := make(chan struct{})
	go func() {
		e.worker.Wait()
		close(done)
	}()
	select {
	case <-done:
		e.cancel()
		return nil
	case <-ctx.Done():
		e.cancel()
		return ctx.Err()
	}
}

func (e *PostHogExporter) run() {
	defer e.worker.Done()
	for ev := range e.queue {
		payload, err := e.marshalEvent(ev)
		if err != nil {
			continue
		}
		_, _ = postJSON(e.ctx, e.timeout, e.client, e.endpoint, nil, payload)
	}
}

type postHogCapturePayload struct {
	APIKey     string         `json:"api_key"`
	Event      string         `json:"event"`
	DistinctID string         `json:"distinct_id"`
	Timestamp  string         `json:"timestamp"`
	Properties map[string]any `json:"properties"`
}

func (e *PostHogExporter) marshalEvent(ev postHogEvent) ([]byte, error) {
	return json.Marshal(postHogCapturePayload{ //nolint:gosec // PostHog capture API requires api_key in request body
		APIKey:     e.apiKey,
		Event:      ev.name,
		DistinctID: e.distinctID,
		Timestamp:  ev.timestamp.Format(time.RFC3339Nano),
		Properties: ev.properties,
	})
}

func isPIIOrSensitiveKey(key string) bool {
	if IsSensitiveKey(key) {
		return true
	}
	norm := normalizeKey(strings.TrimPrefix(key, "$"))
	if _, exact := piiExactKeys[norm]; exact {
		return true
	}
	for _, frag := range piiFragments {
		if strings.Contains(norm, frag) {
			return true
		}
	}
	return false
}

func scrubPostHogString(s string) string {
	out := ScrubString(s)
	return inlineEmailRe.ReplaceAllString(out, redactedValue)
}

func scrubPostHogValue(v any) any {
	switch typed := v.(type) {
	case string:
		return scrubPostHogString(typed)
	case []byte:
		return scrubPostHogString(string(typed))
	case map[string]any:
		return scrubPostHogProperties(typed)
	case map[string]string:
		out := make(map[string]any, len(typed))
		for k, val := range typed {
			if isPIIOrSensitiveKey(k) {
				out[k] = redactedValue
			} else {
				out[k] = scrubPostHogString(val)
			}
		}
		return out
	case []string:
		out := make([]string, len(typed))
		for i, val := range typed {
			out[i] = scrubPostHogString(val)
		}
		return out
	case []any:
		out := make([]any, len(typed))
		for i, val := range typed {
			out[i] = scrubPostHogValue(val)
		}
		return out
	default:
		if scrubbed, ok := scrubAny(v); ok {
			if s, isStr := scrubbed.(string); isStr {
				return scrubPostHogString(s)
			}
			return scrubbed
		}
		return v
	}
}

func scrubPostHogProperties(in map[string]any) map[string]any {
	out := make(map[string]any, len(in)+3)
	for k, val := range in {
		if isPIIOrSensitiveKey(k) {
			out[k] = redactedValue
			continue
		}
		out[k] = scrubPostHogValue(val)
	}
	return out
}
