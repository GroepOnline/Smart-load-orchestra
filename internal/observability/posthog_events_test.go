package observability

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestNewPostHogExporterOptInAndValidation(t *testing.T) {
	exp, err := NewPostHogExporter(PostHogConfig{})
	if err != nil || exp != nil {
		t.Fatalf("empty APIKey = (%v, %v); want (nil, nil)", exp, err)
	}
	// Nil receiver must be a zero-cost no-op.
	exp.Capture(EventOrchestraStarted, map[string]any{"mode": "test"})
	if exp.Dropped() != 0 {
		t.Errorf("nil Dropped() = %d; want 0", exp.Dropped())
	}
	if err := exp.Shutdown(context.Background()); err != nil {
		t.Errorf("nil Shutdown() = %v; want nil", err)
	}

	client := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Header: http.Header{}}, nil
	})
	for i, cfg := range []PostHogConfig{
		{APIKey: "bad\nkey", Client: client, ExportTimeout: time.Second},
		{APIKey: "phc_valid", Client: nil, ExportTimeout: time.Second},
		{APIKey: "phc_valid", Client: client, ExportTimeout: 0},
		{APIKey: "phc_valid", Host: "ftp://bad.host", Client: client, ExportTimeout: time.Second},
	} {
		if _, err := NewPostHogExporter(cfg); err == nil {
			t.Errorf("invalid PostHogConfig[%d] succeeded; want error", i)
		}
	}
}

func TestPostHogExporterDefaultEUHost(t *testing.T) {
	var gotURL string
	done := make(chan struct{})
	client := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		gotURL = req.URL.String()
		close(done)
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Header: http.Header{}}, nil
	})
	exp, err := NewPostHogExporter(PostHogConfig{
		APIKey:        "phc_eu_test",
		Client:        client,
		ExportTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	exp.Capture(EventOrchestraStarted, nil)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("PostHog EU capture was not sent")
	}
	if err := exp.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if gotURL != "https://eu.i.posthog.com/capture/" {
		t.Errorf("URL = %q; want https://eu.i.posthog.com/capture/", gotURL)
	}
}

func TestPostHogExporterAllowlistAndPrivacyScrubbing(t *testing.T) {
	var gotBody []byte
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotBody, _ = io.ReadAll(r.Body)
		close(done)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	exp, err := NewPostHogExporter(PostHogConfig{
		APIKey:         "phc_test_key",
		Host:           srv.URL,
		Environment:    "production",
		ServiceVersion: "2.4.1",
		Client:         srv.Client(),
		ExportTimeout:  2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Non-allowlisted events must be rejected and counted as dropped.
	exp.Capture("user_clicked_button", map[string]any{"x": 1})
	if exp.Dropped() != 1 {
		t.Errorf("dropped = %d; want 1 for disallowed event", exp.Dropped())
	}
	if IsAllowedOperationalEvent("user_clicked_button") {
		t.Error("unexpectedly allowed arbitrary event")
	}
	for _, ev := range []string{
		EventOrchestraStarted,
		EventJobAdmitted,
		EventJobCompleted,
		EventJobFailed,
		EventScheduleTriggered,
		EventApprovalDecided,
		EventLeaseExpired,
	} {
		if !IsAllowedOperationalEvent(ev) {
			t.Errorf("expected %q to be allowlisted", ev)
		}
	}

	exp.Capture(EventJobCompleted, map[string]any{
		"$process_person_profile": true, // must be forced back to false
		"job_id":                  "job_01",
		"pool_name":               "eu-west-arm64",
		"email":                   "alice@example.com",
		"client_ip":               "192.0.2.10",
		"name":                    "Alice Example",
		"api_token":               "secret-token-value",
		"note":                    "contact bob@example.org with Bearer xyz-secret",
		"nested": map[string]any{
			"user_email": "nested@example.com",
			"safe_code":  200,
		},
		"labels": map[string]string{
			"username": "alice",
			"queue":    "default",
		},
		"tags": []string{"contact=carol@example.net", "ok"},
	})

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("PostHog server did not receive event")
	}
	if err := exp.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}

	var payload postHogCapturePayload
	if err := json.Unmarshal(gotBody, &payload); err != nil {
		t.Fatalf("unmarshal PostHog payload: %v\n%s", err, gotBody)
	}
	if payload.Event != EventJobCompleted || payload.DistinctID != "smart-load-orchestra" {
		t.Errorf("unexpected envelope: %+v", payload)
	}
	if payload.Properties["$process_person_profile"] != false {
		t.Errorf("$process_person_profile = %v; want false", payload.Properties["$process_person_profile"])
	}
	if payload.Properties["job_id"] != "job_01" || payload.Properties["pool_name"] != "eu-west-arm64" {
		t.Errorf("operational fields altered: %+v", payload.Properties)
	}
	if payload.Properties["environment"] != "production" || payload.Properties["service_version"] != "2.4.1" {
		t.Errorf("metadata missing: %+v", payload.Properties)
	}
	bodyStr := string(gotBody)
	for _, leak := range []string{
		"alice@example.com",
		"192.0.2.10",
		"Alice Example",
		"secret-token-value",
		"bob@example.org",
		"xyz-secret",
		"nested@example.com",
		"carol@example.net",
	} {
		if strings.Contains(bodyStr, leak) {
			t.Errorf("PII/secret %q leaked in payload: %s", leak, bodyStr)
		}
	}
}

func TestPostHogExporterDropsOnFullAndShutdownTimeout(t *testing.T) {
	release := make(chan struct{})
	client := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		select {
		case <-release:
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Header: http.Header{}}, nil
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	})
	exp, err := NewPostHogExporter(PostHogConfig{
		APIKey:        "phc_drop_test",
		Client:        client,
		Buffer:        1,
		ExportTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 10 {
				exp.Capture(EventLeaseExpired, map[string]any{"lease_id": "ls_1"})
			}
		})
	}
	wg.Wait()
	if exp.Dropped() == 0 {
		t.Error("expected full-queue drops")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if err := exp.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Shutdown = %v; want DeadlineExceeded", err)
	}
	close(release)
	if err := exp.Shutdown(context.Background()); err != nil {
		t.Errorf("second Shutdown = %v; want nil", err)
	}
	before := exp.Dropped()
	exp.Capture(EventJobFailed, nil)
	if exp.Dropped() != before+1 {
		t.Errorf("post-shutdown drop not counted: got %d, want %d", exp.Dropped(), before+1)
	}
}
