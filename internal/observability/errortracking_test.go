package observability

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/getsentry/sentry-go"
)

type recordingSentryTransport struct {
	mu     sync.Mutex
	events []*sentry.Event
}

func (t *recordingSentryTransport) Configure(sentry.ClientOptions) {}
func (t *recordingSentryTransport) Flush(time.Duration) bool       { return true }
func (t *recordingSentryTransport) FlushWithContext(context.Context) bool {
	return true
}
func (t *recordingSentryTransport) Close() {}
func (t *recordingSentryTransport) SendEvent(event *sentry.Event) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.events = append(t.events, event)
}
func (t *recordingSentryTransport) captured() []*sentry.Event {
	t.mu.Lock()
	defer t.mu.Unlock()
	return append([]*sentry.Event(nil), t.events...)
}

func testTracker(t *testing.T) (*ErrorTracker, *recordingSentryTransport) {
	t.Helper()
	transport := &recordingSentryTransport{}
	tracker, err := NewErrorTracker(ErrorTrackingConfig{
		DSN:         "https://abc@example.invalid/1",
		Release:     "test",
		HTTPTimeout: time.Second,
		transport:   transport,
	})
	if err != nil {
		t.Fatal(err)
	}
	if tracker == nil {
		t.Fatal("configured tracker is nil")
	}
	t.Cleanup(tracker.Close)
	return tracker, transport
}

func TestNewErrorTrackerDisabledWithoutDSN(t *testing.T) {
	t.Parallel()
	tracker, err := NewErrorTracker(ErrorTrackingConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if tracker != nil {
		t.Fatal("empty DSN did not disable error tracking")
	}
}

func TestNewErrorTrackerValidation(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name string
		cfg  ErrorTrackingConfig
	}{
		{"negative sample", ErrorTrackingConfig{DSN: "https://abc@example.invalid/1", SampleRate: -0.1}},
		{"too high sample", ErrorTrackingConfig{DSN: "https://abc@example.invalid/1", SampleRate: 1.1}},
		{"missing timeout", ErrorTrackingConfig{DSN: "https://abc@example.invalid/1"}},
		{"malformed dsn", ErrorTrackingConfig{DSN: "not-a-dsn", HTTPTimeout: time.Second, transport: &recordingSentryTransport{}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := NewErrorTracker(test.cfg); err == nil {
				t.Fatal("invalid config accepted")
			}
		})
	}
}

func TestSentryHTTPClientUsesRequiredUserAgent(t *testing.T) {
	t.Parallel()
	client, err := sentryHTTPClient(ErrorTrackingConfig{Release: "v1.2.3", HTTPTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	var userAgent string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		userAgent = r.UserAgent()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	response, err := client.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if !strings.HasPrefix(userAgent, "chefgroep-exec-chef-server/") {
		t.Fatalf("User-Agent = %q", userAgent)
	}
}

func TestErrorTrackerMiddlewareCapturesServerError(t *testing.T) {
	tracker, transport := testTracker(t)
	handler := tracker.Middleware()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		SetUserContext(r.Context(), "user-1", "test")
		AddBreadcrumb(r.Context(), "test", "token=breadcrumb-secret", map[string]any{"nested": "token=nested-secret"})
		CaptureError(r.Context(), errors.New("known failure token=capture-secret"))
		w.WriteHeader(http.StatusInternalServerError)
	}))
	request := httptest.NewRequest(http.MethodGet, "https://example.test/control?token=query-secret", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d", response.Code)
	}
	if !tracker.Flush(context.Background()) {
		t.Fatal("flush returned false")
	}
	events := transport.captured()
	if len(events) == 0 {
		t.Fatal("middleware captured no events")
	}
	serialized := ""
	for _, event := range events {
		serialized += event.Message + " "
		for _, breadcrumb := range event.Breadcrumbs {
			serialized += breadcrumb.Message + " "
			for _, value := range breadcrumb.Data {
				if text, ok := value.(string); ok {
					serialized += text + " "
				}
			}
		}
	}
	for _, secret := range []string{"breadcrumb-secret", "nested-secret", "capture-secret", "query-secret"} {
		if strings.Contains(serialized, secret) {
			t.Fatalf("secret %q leaked in captured events: %q", secret, serialized)
		}
	}
}

func TestErrorTrackerMiddlewareRecoversPanic(t *testing.T) {
	tracker, transport := testTracker(t)
	handler := tracker.Middleware()(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("panic token=panic-secret")
	}))
	response := httptest.NewRecorder()
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "https://example.test/panic", nil))
	_ = response
	events := transport.captured()
	if len(events) == 0 {
		t.Fatal("panic captured no events")
	}
	for _, event := range events {
		for _, exception := range event.Exception {
			if strings.Contains(exception.Value, "panic-secret") {
				t.Fatalf("panic secret leaked: %q", exception.Value)
			}
		}
	}
}

func TestScrubSentryEventRedactsNestedSecrets(t *testing.T) {
	t.Parallel()
	if got := scrubSentryEvent(nil, nil); got != nil {
		t.Fatal("nil event did not stay nil")
	}
	event := &sentry.Event{
		Message: "failure token=message-secret",
		Request: &sentry.Request{
			QueryString: "token=query-secret",
			Data:        "password=data-secret",
			Cookies:     "session=cookie-secret",
			Headers: map[string]string{
				"Authorization": "Bearer header-secret",
				"User-Agent":    "agent",
			},
		},
		Tags: map[string]string{"safe": "token=tag-secret"},
		Contexts: map[string]sentry.Context{
			"nested": {"token": "context-secret"},
		},
		Breadcrumbs: []*sentry.Breadcrumb{{
			Message: "token=breadcrumb-secret",
			Data:    map[string]any{"nested": "api_key=nested-secret"},
		}},
	}
	event = scrubSentryEvent(event, nil)
	serialized := event.Message + event.Request.QueryString + event.Request.Data + event.Request.Cookies + event.Tags["safe"]
	for _, header := range event.Request.Headers {
		serialized += header
	}
	for _, contextValue := range event.Contexts["nested"] {
		if text, ok := contextValue.(string); ok {
			serialized += text
		}
	}
	for _, breadcrumb := range event.Breadcrumbs {
		serialized += breadcrumb.Message
		for _, value := range breadcrumb.Data {
			if text, ok := value.(string); ok {
				serialized += text
			}
		}
	}
	for _, secret := range []string{"message-secret", "query-secret", "data-secret", "cookie-secret", "header-secret", "tag-secret", "context-secret", "breadcrumb-secret", "nested-secret"} {
		if strings.Contains(serialized, secret) {
			t.Fatalf("secret %q leaked in %q", secret, serialized)
		}
	}
}
