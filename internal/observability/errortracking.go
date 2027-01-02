package observability

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/getsentry/sentry-go"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clientctx"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/httpclient"
)

// ErrorTrackingConfig carries the Class-B/C inputs for Sentry error tracking.
// An empty DSN disables the integration entirely. HTTPTimeout and the flush
// timeout are supplied by cmd/chef-server from environment variables so no
// network deadline is hardcoded in this package.
type ErrorTrackingConfig struct {
	// Component identifies the calling binary for outbound HTTP User-Agent
	// construction (chefgroep-exec-<component>/<version>). Defaults to
	// "chef-server" when empty.
	Component string
	// DSN is the Sentry project DSN (SENTRY_DSN).
	DSN string
	// Environment is reported as the Sentry environment (SENTRY_ENVIRONMENT).
	Environment string
	// Release identifies the deployed build (SENTRY_RELEASE).
	Release string
	// ServerName optionally overrides the reported server name.
	ServerName string
	// SampleRate is the error event sample rate in [0, 1]. Zero keeps the
	// SDK default of sending every event.
	SampleRate float64
	// MaxBreadcrumbs bounds the breadcrumb trail attached to each event.
	MaxBreadcrumbs int
	// HTTPTimeout bounds every outbound Sentry request.
	HTTPTimeout time.Duration

	// transport lets tests inject a synchronous recording transport. It stays
	// unexported so production callers cannot bypass HTTPTimeout validation.
	transport sentry.Transport
}

// ErrorTracker owns an isolated Sentry hub so enabling error tracking never
// mutates process-global Sentry state.
type ErrorTracker struct {
	hub    *sentry.Hub
	client *sentry.Client
}

type captureState struct {
	captured atomic.Bool
}

type captureStateKey struct{}

// NewErrorTracker validates cfg and returns a tracker, or (nil, nil) when the
// DSN is empty. A malformed DSN, sample rate, or missing HTTP timeout is a
// startup error rather than a silent fallback.
func NewErrorTracker(cfg ErrorTrackingConfig) (*ErrorTracker, error) {
	dsn := strings.TrimSpace(cfg.DSN)
	if dsn == "" {
		return nil, nil
	}
	if cfg.SampleRate < 0 || cfg.SampleRate > 1 {
		return nil, fmt.Errorf("observability: Sentry sample rate %v is outside [0,1]", cfg.SampleRate)
	}
	transport := cfg.transport
	if transport == nil {
		if cfg.HTTPTimeout <= 0 {
			return nil, fmt.Errorf("observability: Sentry requires a positive HTTP timeout")
		}
		httpTransport := sentry.NewHTTPTransport()
		httpTransport.Timeout = cfg.HTTPTimeout
		transport = httpTransport
	}
	version := strings.TrimSpace(cfg.Release)
	if version == "" {
		version = "dev"
	}
	component := strings.TrimSpace(cfg.Component)
	if component == "" {
		component = "chef-server"
	}
	uaClient, err := httpclient.New(component, version, httpclient.WithoutCircuitBreaker())
	if err != nil {
		return nil, fmt.Errorf("observability: Sentry HTTP client: %w", err)
	}
	uaClient.Timeout = cfg.HTTPTimeout
	client, err := sentry.NewClient(sentry.ClientOptions{
		Dsn:              dsn,
		Environment:      cfg.Environment,
		Release:          cfg.Release,
		ServerName:       cfg.ServerName,
		SampleRate:       cfg.SampleRate,
		MaxBreadcrumbs:   cfg.MaxBreadcrumbs,
		AttachStacktrace: true,
		// Never let the SDK collect request bodies, cookies, query strings, or
		// user PII on its own. Only non-identifying protocol headers are kept;
		// BeforeSend scrubs their values as a second line of defence.
		DataCollection: &sentry.DataCollection{
			UserInfo:    sentry.Set(false),
			Cookies:     &sentry.KeyValueCollectionBehavior{Mode: sentry.CollectionOff},
			QueryParams: &sentry.KeyValueCollectionBehavior{Mode: sentry.CollectionOff},
			HTTPBodies:  []sentry.BodyType{},
			HTTPHeaders: &sentry.HeaderCollectionConfig{
				Request: &sentry.KeyValueCollectionBehavior{
					Mode:  sentry.CollectionAllowList,
					Terms: []string{"accept", "content-type", "traceparent", "user-agent", "x-chef-client-context"},
				},
				Response: &sentry.KeyValueCollectionBehavior{Mode: sentry.CollectionOff},
			},
		},
		Transport:  transport,
		HTTPClient: uaClient,
		BeforeSend: scrubSentryEvent,
		BeforeBreadcrumb: func(breadcrumb *sentry.Breadcrumb, _ *sentry.BreadcrumbHint) *sentry.Breadcrumb {
			return scrubSentryBreadcrumb(breadcrumb)
		},
	})
	if err != nil {
		return nil, fmt.Errorf("observability: initialize Sentry: %w", err)
	}
	return &ErrorTracker{
		hub:    sentry.NewHub(client, sentry.NewScope()),
		client: client,
	}, nil
}

// Middleware returns request middleware that scopes a cloned hub to each
// request, records scrubbed request/breadcrumb/user context, captures panics
// with full stack traces, and reports unhandled 5xx responses.
func (t *ErrorTracker) Middleware() func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hub := t.hub.Clone()
			state := &captureState{}
			ctx := context.WithValue(sentry.SetHubOnContext(r.Context(), hub), captureStateKey{}, state)
			hub.ConfigureScope(func(scope *sentry.Scope) {
				scope.SetRequest(requestForSentry(ctx, r))
				scope.SetLevel(sentry.LevelError)
				if span := SpanFromContext(r.Context()); span != nil {
					parentSpanID := span.Context().ParentSpanID
					scope.SetTag("trace_id", span.TraceID())
					scope.SetContext("trace", sentry.Context{
						"trace_id":       span.TraceID(),
						"span_id":        span.Context().SpanIDHex(),
						"parent_span_id": hexOrEmpty(parentSpanID[:]),
					})
				}
				if cc := clientctx.FromRequest(r); !cc.IsZero() {
					ctxData := sentry.Context{}
					cc.ForEachField(func(k, v string) {
						scope.SetTag(k, v)
						ctxData[k] = v
					})
					scope.SetContext("client", ctxData)
				}
			})
			hub.AddBreadcrumb(&sentry.Breadcrumb{
				Type:     "http",
				Category: "http",
				Level:    sentry.LevelInfo,
				Message:  "request started",
				Data: map[string]any{
					"method": r.Method,
					"path":   r.URL.Path,
				},
			}, nil)

			recorder := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			defer func() {
				if recovered := recover(); recovered != nil {
					state.captured.Store(true)
					hub.RecoverWithContext(ctx, recovered)
					if !recorder.wrote {
						http.Error(w, "internal server error", http.StatusInternalServerError)
					}
				}
			}()

			next.ServeHTTP(recorder, r.WithContext(ctx))

			hub.AddBreadcrumb(&sentry.Breadcrumb{
				Type:     "http",
				Category: "http",
				Level:    sentryLevelForStatus(recorder.status),
				Message:  "request completed",
				Data: map[string]any{
					"method": r.Method,
					"path":   r.URL.Path,
					"status": recorder.status,
				},
			}, nil)
			if recorder.status >= http.StatusInternalServerError && !state.captured.Load() {
				state.captured.Store(true)
				captureServerError(hub, r, recorder.status)
			}
		})
	}
}

// CaptureError reports err on the request-scoped hub, if error tracking is
// active. Call it from handlers that recover a known failure so the event
// carries the request's trace id, user and breadcrumbs.
func CaptureError(ctx context.Context, err error) {
	if err == nil {
		return
	}
	hub := sentry.GetHubFromContext(ctx)
	if hub == nil {
		return
	}
	markCaptured(ctx)
	hub.CaptureException(err)
}

// AddBreadcrumb appends a scrubbed domain breadcrumb to the request's error
// scope. It is a no-op when error tracking is disabled.
func AddBreadcrumb(ctx context.Context, category, message string, data map[string]any) {
	hub := sentry.GetHubFromContext(ctx)
	if hub == nil {
		return
	}
	hub.AddBreadcrumb(&sentry.Breadcrumb{
		Type:     "default",
		Category: category,
		Level:    sentry.LevelInfo,
		Message:  ScrubString(message),
		Data:     scrubAnyMap(data),
	}, nil)
}

// SetUserContext attaches the verified principal's non-secret identity to the
// request's error scope. auth.RequireAuthentication calls it after attaching a
// Principal to the request context.
func SetUserContext(ctx context.Context, userID, authMethod string) {
	hub := sentry.GetHubFromContext(ctx)
	if hub == nil || userID == "" {
		return
	}
	hub.Scope().SetUser(sentry.User{ID: userID})
	if authMethod != "" {
		hub.Scope().SetTag("auth.method", authMethod)
	}
}

// Flush waits until buffered events are delivered or ctx is done, returning
// false when the deadline expired first.
func (t *ErrorTracker) Flush(ctx context.Context) bool {
	if t == nil {
		return true
	}
	return t.hub.FlushWithContext(ctx)
}

// Close releases the SDK transport.
func (t *ErrorTracker) Close() {
	if t == nil {
		return
	}
	t.client.Close()
}

func markCaptured(ctx context.Context) {
	if state, ok := ctx.Value(captureStateKey{}).(*captureState); ok {
		state.captured.Store(true)
	}
}

func captureServerError(hub *sentry.Hub, r *http.Request, status int) {
	hub.WithScope(func(scope *sentry.Scope) {
		scope.SetLevel(sentry.LevelError)
		scope.SetTag("http.status_code", strconv.Itoa(status))
		scope.SetFingerprint([]string{"http", r.Method, r.URL.Path, strconv.Itoa(status)})
		hub.CaptureMessage("server error response")
	})
}

// requestForSentry clones the request without its body so the SDK cannot
// buffer payloads in memory. DataCollection below restricts the payload to a
// small header allowlist and the BeforeSend hook scrubs their values.
func requestForSentry(ctx context.Context, r *http.Request) *http.Request {
	clone := r.Clone(ctx)
	clone.Body = nil
	return clone
}

func scrubSentryEvent(event *sentry.Event, _ *sentry.EventHint) *sentry.Event {
	if event == nil {
		return nil
	}
	event.Message = ScrubString(event.Message)
	event.ServerName = ScrubString(event.ServerName)
	for i := range event.Exception {
		event.Exception[i].Value = ScrubString(event.Exception[i].Value)
	}
	for i := range event.Breadcrumbs {
		event.Breadcrumbs[i] = scrubSentryBreadcrumb(event.Breadcrumbs[i])
	}
	for key, value := range event.Tags {
		event.Tags[key] = ScrubString(value)
	}
	for key, value := range event.Contexts {
		event.Contexts[key] = sentry.Context(scrubAnyMap(map[string]any(value)))
	}
	if event.Request != nil {
		event.Request.Cookies = ""
		event.Request.QueryString = ScrubString(event.Request.QueryString)
		event.Request.Data = ScrubString(event.Request.Data)
		event.Request.Headers = scrubStringMap(event.Request.Headers)
	}
	return event
}

func scrubSentryBreadcrumb(breadcrumb *sentry.Breadcrumb) *sentry.Breadcrumb {
	if breadcrumb == nil {
		return nil
	}
	breadcrumb.Message = ScrubString(breadcrumb.Message)
	breadcrumb.Data = scrubAnyMap(breadcrumb.Data)
	return breadcrumb
}

func sentryLevelForStatus(status int) sentry.Level {
	switch {
	case status >= http.StatusInternalServerError:
		return sentry.LevelError
	case status >= http.StatusBadRequest:
		return sentry.LevelWarning
	default:
		return sentry.LevelInfo
	}
}

func hexOrEmpty(raw []byte) string {
	if isZero(raw) {
		return ""
	}
	return fmt.Sprintf("%x", raw)
}

func slogLevelToSentry(level slog.Level) sentry.Level {
	switch {
	case level >= slog.LevelError:
		return sentry.LevelError
	case level >= slog.LevelWarn:
		return sentry.LevelWarning
	default:
		return sentry.LevelInfo
	}
}
