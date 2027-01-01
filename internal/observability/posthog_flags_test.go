package observability

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestPostHogLocalFlagEvaluationAndAITelemetry(t *testing.T) {
	var (
		mu       sync.Mutex
		captured []postHogCapturePayload
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasPrefix(r.URL.Path, "/api/feature_flag/local_evaluation/"):
			if r.Header.Get("Authorization") != "Bearer phx_local" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"flags": [
					{"key": "orchestra_ilb_canary_enabled", "active": true, "filters": {"groups": [{"rollout_percentage": 100}]}},
					{"key": "orchestra_disabled_flag", "active": false, "filters": {"groups": [{"rollout_percentage": 100}]}}
				]
			}`))
		case r.URL.Path == "/capture/":
			body, _ := io.ReadAll(r.Body)
			var p postHogCapturePayload
			if err := json.Unmarshal(body, &p); err == nil {
				mu.Lock()
				captured = append(captured, p)
				mu.Unlock()
			}
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	exp, err := NewPostHogExporter(PostHogConfig{
		APIKey:             "phc_orch_test",
		PersonalAPIKey:     "phx_local",
		Host:               srv.URL,
		Environment:        "production",
		ServiceVersion:     "2.4.1",
		Client:             srv.Client(),
		ExportTimeout:      2 * time.Second,
		FlagRequestTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewPostHogExporter: %v", err)
	}

	// Before refresh, EvaluateBoolFlag fails open to defaultValue.
	if got := exp.EvaluateBoolFlag("orchestra_ilb_canary_enabled", "job_1", false); got != false {
		t.Fatalf("before refresh = %v; want fail-open false", got)
	}

	if err := exp.RefreshFlags(context.Background()); err != nil {
		t.Fatalf("RefreshFlags: %v", err)
	}
	if got := exp.EvaluateBoolFlag("orchestra_ilb_canary_enabled", "job_1", false); got != true {
		t.Fatalf("active 100%% flag = %v; want true", got)
	}
	if got := exp.EvaluateBoolFlag("orchestra_disabled_flag", "job_1", true); got != false {
		t.Fatalf("inactive flag = %v; want false", got)
	}

	exp.CaptureAIEvent(EventAIGeneration, AITelemetryEvent{
		Model:        "claude-3-7-sonnet",
		Provider:     "anthropic",
		InputTokens:  300,
		OutputTokens: 120,
		LatencySec:   0.65,
		IsError:      false,
		TraceID:      "trace-1",
		Extra: map[string]any{
			"prompt":    "secret user prompt alice@example.com",
			"email":     "alice@example.com",
			"client_ip": "198.51.100.7",
		},
	})

	if err := exp.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	var sawFlagCall, sawAI bool
	for _, ev := range captured {
		if ev.Event == EventFeatureFlagCalled && ev.Properties["$feature_flag"] == "orchestra_ilb_canary_enabled" {
			sawFlagCall = true
			if ev.Properties["$process_person_profile"] != false {
				t.Errorf("$feature_flag_called missing $process_person_profile=false")
			}
			if ev.Properties["service"] != "smart-load-orchestra" {
				t.Errorf("service = %v; want smart-load-orchestra", ev.Properties["service"])
			}
		}
		if ev.Event == EventAIGeneration {
			sawAI = true
			raw, _ := json.Marshal(ev)
			if strings.Contains(string(raw), "alice@example.com") || strings.Contains(string(raw), "198.51.100.7") || strings.Contains(string(raw), "secret user prompt") {
				t.Errorf("PII leaked in $ai_generation payload: %s", raw)
			}
			if ev.Properties["$ai_model"] != "claude-3-7-sonnet" || ev.Properties["$process_person_profile"] != false {
				t.Errorf("unexpected $ai_generation properties: %+v", ev.Properties)
			}
		}
	}
	if !sawFlagCall {
		t.Error("expected $feature_flag_called event to be captured")
	}
	if !sawAI {
		t.Error("expected $ai_generation event to be captured")
	}
}

func TestPostHogHostAllowlistAndTimeoutFailOpen(t *testing.T) {
	client := roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Header: http.Header{}}, nil
	})
	if _, err := NewPostHogExporter(PostHogConfig{
		APIKey:        "phc_test",
		Host:          "https://evil.example",
		Client:        client,
		ExportTimeout: time.Second,
	}); err == nil {
		t.Fatal("expected error for disallowed external PostHog host")
	}

	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(150 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer slowSrv.Close()

	exp, err := NewPostHogExporter(PostHogConfig{
		APIKey:             "phc_test",
		PersonalAPIKey:     "phx_test",
		Host:               slowSrv.URL,
		Client:             slowSrv.Client(),
		ExportTimeout:      25 * time.Millisecond,
		FlagRequestTimeout: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = exp.Shutdown(context.Background()) }()

	if err := exp.RefreshFlags(context.Background()); err == nil {
		t.Fatal("expected timeout error from slow PostHog server")
	}
	if got := exp.EvaluateBoolFlag("orchestra_ilb_canary_enabled", "job_timeout", true); got != true {
		t.Fatalf("expected fail-open default true after timeout, got %v", got)
	}
}
