package observability

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clientctx"
)

func TestClientContextPropagatesToSentryAndDatadogLogs(t *testing.T) {
	tracker, transport := testTracker(t)

	var gotDD []byte
	ddDone := make(chan struct{})
	ddSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotDD, _ = io.ReadAll(r.Body)
		close(ddDone)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer ddSrv.Close()

	ddExp, err := NewDatadogLogExporter(DatadogLogsConfig{
		APIKey:        "dd-test-key",
		IntakeURL:     ddSrv.URL + "/api/v2/logs",
		Tags:          "env:production",
		Client:        ddSrv.Client(),
		ExportTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	logger := slog.New(NewTeeHandler(NewLogger(slog.LevelInfo, &buf).Handler(), ddExp))

	handler := Trace(nil)(tracker.Middleware()(LogRequests(logger)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))))

	req := httptest.NewRequest(http.MethodPost, "https://api.chefgroep.online/v1/control/approvals/apr_1/approve", nil)
	req.Header.Set("traceparent", "00-"+testTraceID+"-"+testSpanID+"-01")
	req.Header.Set(clientctx.HeaderName, "display_mode=standalone;viewport_class=compact;app_version=0.1.0")
	req.Header.Set("Authorization", "Bearer top-secret-token")
	req.Header.Set("Cookie", "sid=cookie-secret")

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d; want 500", rec.Code)
	}
	if !tracker.Flush(context.Background()) {
		t.Fatal("sentry flush returned false")
	}

	select {
	case <-ddDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Datadog EU log exporter did not receive request log")
	}
	_ = ddExp.Shutdown(context.Background())

	events := transport.captured()
	if len(events) == 0 {
		t.Fatal("expected Sentry 5xx event")
	}
	ev := events[0]
	if ev.Tags["display_mode"] != "standalone" || ev.Tags["viewport_class"] != "compact" || ev.Tags["client_release"] != "0.1.0" {
		t.Errorf("Sentry tags = %+v; want display_mode=standalone viewport_class=compact client_release=0.1.0", ev.Tags)
	}
	if ev.Tags["trace_id"] != testTraceID {
		t.Errorf("Sentry trace_id = %q; want %q", ev.Tags["trace_id"], testTraceID)
	}
	if ev.Request == nil {
		t.Fatal("Sentry event missing Request")
	}
	if ev.Request.Headers["X-Chef-Client-Context"] == "" && ev.Request.Headers["x-chef-client-context"] == "" {
		t.Errorf("Sentry request headers missing x-chef-client-context: %+v", ev.Request.Headers)
	}
	if strings.Contains(ev.Request.Headers["Authorization"], "top-secret-token") || ev.Request.Cookies != "" {
		t.Errorf("Sentry leaked auth/cookie headers: %+v", ev.Request)
	}

	var logEntry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &logEntry); err != nil {
		t.Fatalf("unmarshal request log: %v\n%s", err, buf.String())
	}
	if logEntry["display_mode"] != "standalone" || logEntry["viewport_class"] != "compact" || logEntry["client_release"] != "0.1.0" {
		t.Errorf("log entry missing client context: %+v", logEntry)
	}
	if logEntry["dd.trace_id"] != testTraceID {
		t.Errorf("log dd.trace_id = %v; want %s", logEntry["dd.trace_id"], testTraceID)
	}

	ddPayload := string(gotDD)
	for _, needle := range []string{
		`"display_mode":"standalone"`,
		`"viewport_class":"compact"`,
		`"client_release":"0.1.0"`,
		`"dd.trace_id":"` + testTraceID + `"`,
	} {
		if !strings.Contains(ddPayload, needle) {
			t.Errorf("Datadog EU payload missing %s: %s", needle, ddPayload)
		}
	}
}

func TestPostHogExporterAllowsMobilePWAEventsAndScrubsPII(t *testing.T) {
	var payloads []postHogCapturePayload
	done := make(chan struct{}, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var p postHogCapturePayload
		if err := json.Unmarshal(body, &p); err == nil {
			payloads = append(payloads, p)
		}
		done <- struct{}{}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exp, err := NewPostHogExporter(PostHogConfig{
		APIKey:        "phc_mobile_test",
		Host:          srv.URL,
		Client:        srv.Client(),
		ExportTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	mobileEvents := []string{
		EventPWASessionStarted,
		EventPWAInstallPrompted,
		EventPWAInstalled,
		EventMobileQuickAction,
	}
	for _, name := range mobileEvents {
		if !IsAllowedOperationalEvent(name) {
			t.Fatalf("expected %q to be allowlisted", name)
		}
		exp.Capture(name, map[string]any{
			"display_mode":            "standalone",
			"viewport_class":          "compact",
			"app_version":             "0.1.0",
			"user_agent":              "Mozilla/5.0 SecretPhone",
			"email":                   "op@example.com",
			"$process_person_profile": true,
		})
	}
	exp.Capture("unknown_mobile_click", map[string]any{"display_mode": "standalone"})
	if exp.Dropped() != 1 {
		t.Fatalf("dropped = %d; want 1", exp.Dropped())
	}

	for range mobileEvents {
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for PostHog mobile event")
		}
	}
	if err := exp.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	if len(payloads) != len(mobileEvents) {
		t.Fatalf("received %d payloads; want %d", len(payloads), len(mobileEvents))
	}
	for i, p := range payloads {
		if p.Event != mobileEvents[i] {
			t.Errorf("payload[%d].Event = %q; want %q", i, p.Event, mobileEvents[i])
		}
		if p.Properties["display_mode"] != "standalone" || p.Properties["viewport_class"] != "compact" || p.Properties["app_version"] != "0.1.0" {
			t.Errorf("payload[%d] missing mobile context: %+v", i, p.Properties)
		}
		if p.Properties["$process_person_profile"] != false {
			t.Errorf("payload[%d] $process_person_profile = %v; want false", i, p.Properties["$process_person_profile"])
		}
		if p.Properties["user_agent"] != redactedValue || p.Properties["email"] != redactedValue {
			t.Errorf("payload[%d] failed to scrub PII: %+v", i, p.Properties)
		}
	}
}
