package cliapp

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func newTelemetryStubServer(t *testing.T, hits *atomic.Int64) *httptest.Server {
	t.Helper()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case telemetryOverviewPath:
			_, _ = io.WriteString(w, `{"snapshot_cursor":"evt_01","systems":1,"queued_jobs":0}`)
		case telemetryEventsPath:
			_, _ = io.WriteString(w, `{"items":[]}`)
		case "/v1/telemetry/attempts/att_01":
			_, _ = io.WriteString(w, `{"id":"att_01","state":"succeeded"}`)
		case "/v1/telemetry/attempts/att_01/logs":
			_, _ = io.WriteString(w, `{"items":[]}`)
		case "/v1/telemetry/attempts/att_01/artifacts":
			_, _ = io.WriteString(w, `{"items":[]}`)
		case "/v1/telemetry/attempts/att_01/artifacts/download":
			_ = json.NewEncoder(w).Encode(artifactDownloadDoc{
				ArtifactPath: "out.txt",
				URL:          srv.URL + "/blob/out.txt",
				ExpiresAt:    "2026-12-24T00:00:00Z",
			})
		case "/blob/out.txt":
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = io.WriteString(w, "ok")
		case "/v1/telemetry/dlq/sub_01":
			_, _ = io.WriteString(w, `{"items":[],"total_depth":0}`)
		case "/v1/telemetry/dlq/sub_01/replay":
			_, _ = io.WriteString(w, `{"status":"accepted"}`)
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"title":"not found"}`)
		}
	}))
	return srv
}

type telemetryCommandCase struct {
	name string
	args func(t *testing.T) []string
}

func allTelemetryCommandCases() []telemetryCommandCase {
	return []telemetryCommandCase{
		{name: "overview", args: func(*testing.T) []string { return []string{"overview"} }},
		{name: "events", args: func(*testing.T) []string { return []string{"events"} }},
		{name: "attempt", args: func(*testing.T) []string { return []string{"attempt", "att_01"} }},
		{name: "logs", args: func(*testing.T) []string { return []string{"logs", "att_01"} }},
		{name: "artifacts_list", args: func(*testing.T) []string { return []string{"artifacts", "list", "att_01"} }},
		{name: "artifacts_download", args: func(t *testing.T) []string {
			return []string{"artifacts", "download", "att_01", "--path", "out.txt", "--output", filepath.Join(t.TempDir(), "out.txt")}
		}},
		{name: "dlq_list", args: func(*testing.T) []string { return []string{"dlq", "list", "sub_01"} }},
		{name: "dlq_replay", args: func(*testing.T) []string {
			return []string{"dlq", "replay", "sub_01", "--event-id", "evt_01"}
		}},
	}
}

func TestTelemetryEndpointPrecedence(t *testing.T) {
	for _, tc := range allTelemetryCommandCases() {
		t.Run(tc.name+"/telemetry_env_wins_over_control_env", func(t *testing.T) {
			isolateEnv(t)
			var controlHits, telemetryHits atomic.Int64
			controlSrv := newTelemetryStubServer(t, &controlHits)
			defer controlSrv.Close()
			telemetrySrv := newTelemetryStubServer(t, &telemetryHits)
			defer telemetrySrv.Close()

			t.Setenv(envControlEndpoint, controlSrv.URL)
			t.Setenv(envTelemetryEndpoint, telemetrySrv.URL)

			if _, _, err := runCLI(t, tc.args(t), ""); err != nil {
				t.Fatalf("%s failed: %v", tc.name, err)
			}
			if telemetryHits.Load() == 0 {
				t.Fatalf("%s did not hit telemetry server", tc.name)
			}
			if controlHits.Load() != 0 {
				t.Fatalf("%s unexpectedly hit control server %d time(s)", tc.name, controlHits.Load())
			}
		})

		t.Run(tc.name+"/flag_wins_over_telemetry_and_control_env", func(t *testing.T) {
			isolateEnv(t)
			var controlHits, telemetryHits, flagHits atomic.Int64
			controlSrv := newTelemetryStubServer(t, &controlHits)
			defer controlSrv.Close()
			telemetrySrv := newTelemetryStubServer(t, &telemetryHits)
			defer telemetrySrv.Close()
			flagSrv := newTelemetryStubServer(t, &flagHits)
			defer flagSrv.Close()

			t.Setenv(envControlEndpoint, controlSrv.URL)
			t.Setenv(envTelemetryEndpoint, telemetrySrv.URL)

			args := append(tc.args(t), "--endpoint", flagSrv.URL)
			if _, _, err := runCLI(t, args, ""); err != nil {
				t.Fatalf("%s --endpoint failed: %v", tc.name, err)
			}
			if flagHits.Load() == 0 {
				t.Fatalf("%s did not hit --endpoint server", tc.name)
			}
			if telemetryHits.Load() != 0 || controlHits.Load() != 0 {
				t.Fatalf("%s hit env servers (telemetry=%d control=%d)", tc.name, telemetryHits.Load(), controlHits.Load())
			}
		})

		t.Run(tc.name+"/fallback_to_control_env_when_telemetry_unset", func(t *testing.T) {
			isolateEnv(t)
			var controlHits atomic.Int64
			controlSrv := newTelemetryStubServer(t, &controlHits)
			defer controlSrv.Close()

			t.Setenv(envControlEndpoint, controlSrv.URL)

			if _, _, err := runCLI(t, tc.args(t), ""); err != nil {
				t.Fatalf("%s fallback failed: %v", tc.name, err)
			}
			if controlHits.Load() == 0 {
				t.Fatalf("%s did not fall back to control server", tc.name)
			}
		})
	}
}

func TestControlCommandsIgnoreTelemetryEnv(t *testing.T) {
	var controlHits, telemetryHits atomic.Int64
	controlSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		controlHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	}))
	defer controlSrv.Close()
	telemetrySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		telemetryHits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer telemetrySrv.Close()

	controlCmds := [][]string{
		{"whoami"},
		{"health"},
		{"ready"},
		{"job", "job_01"},
		{"export-config"},
	}
	for _, args := range controlCmds {
		t.Run(strings.Join(args, "_")+"/uses_control_only", func(t *testing.T) {
			isolateEnv(t)
			controlHits.Store(0)
			telemetryHits.Store(0)
			t.Setenv(envControlEndpoint, controlSrv.URL)
			t.Setenv(envTelemetryEndpoint, telemetrySrv.URL)

			if _, _, err := runCLI(t, args, ""); err != nil {
				t.Fatalf("%v failed: %v", args, err)
			}
			if controlHits.Load() != 1 || telemetryHits.Load() != 0 {
				t.Fatalf("%v hits control=%d telemetry=%d; want 1, 0", args, controlHits.Load(), telemetryHits.Load())
			}
		})

		t.Run(strings.Join(args, "_")+"/fails_when_only_telemetry_set", func(t *testing.T) {
			isolateEnv(t)
			telemetryHits.Store(0)
			t.Setenv(envTelemetryEndpoint, telemetrySrv.URL)

			_, _, err := runCLI(t, args, "")
			if err == nil || !strings.Contains(err.Error(), envControlEndpoint) {
				t.Fatalf("%v err = %v; want error mentioning %s", args, err, envControlEndpoint)
			}
			if telemetryHits.Load() != 0 {
				t.Fatalf("%v contacted telemetry server %d time(s)", args, telemetryHits.Load())
			}
		})
	}
}

func TestTelemetryEndpointMissingAndValidationErrors(t *testing.T) {
	for _, tc := range allTelemetryCommandCases() {
		t.Run(tc.name+"/missing_all_endpoints", func(t *testing.T) {
			isolateEnv(t)
			_, _, err := runCLI(t, tc.args(t), "")
			if err == nil {
				t.Fatalf("%s succeeded with no endpoints", tc.name)
			}
			for _, want := range []string{"--endpoint", envTelemetryEndpoint, envControlEndpoint} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("%s error %q missing %q", tc.name, err.Error(), want)
				}
			}
		})
	}

	const embeddedSecret = "super-secret-password-999"
	invalidURLs := []string{
		"ftp://telemetry.example.com",
		"not-a-url",
		"http://",
		"https://user:" + embeddedSecret + "@telemetry.example.com",
		"http://user@telemetry.example.com",
	}
	for _, bad := range invalidURLs {
		t.Run("invalid_"+bad, func(t *testing.T) {
			isolateEnv(t)
			var controlHits atomic.Int64
			controlSrv := newTelemetryStubServer(t, &controlHits)
			defer controlSrv.Close()
			t.Setenv(envControlEndpoint, controlSrv.URL)
			t.Setenv(envTelemetryEndpoint, bad)

			_, _, err := runCLI(t, []string{"overview"}, "")
			if err == nil {
				t.Fatalf("overview accepted invalid %s=%q", envTelemetryEndpoint, bad)
			}
			if !strings.Contains(err.Error(), "invalid telemetry endpoint") {
				t.Errorf("unexpected error %q; want invalid telemetry endpoint", err.Error())
			}
			if strings.Contains(err.Error(), embeddedSecret) {
				t.Fatalf("validation error leaked embedded credentials: %q", err.Error())
			}
			if controlHits.Load() != 0 {
				t.Fatalf("sent HTTP request despite invalid %s", envTelemetryEndpoint)
			}
		})
	}
}

func TestTelemetryEndpointHelpText(t *testing.T) {
	isolateEnv(t)
	out, _, err := runCLI(t, []string{"help"}, "")
	if err != nil {
		t.Fatalf("help: %v", err)
	}
	for _, want := range []string{envTelemetryEndpoint, envControlEndpoint, "--endpoint"} {
		if !strings.Contains(out, want) {
			t.Errorf("top-level help missing %q:\n%s", want, out)
		}
	}

	helpCmds := [][]string{
		{"overview", "-h"},
		{"events", "-h"},
		{"attempt", "-h"},
		{"logs", "-h"},
		{"artifacts", "list", "-h"},
		{"artifacts", "download", "-h"},
		{"dlq", "list", "-h"},
		{"dlq", "replay", "-h"},
	}
	for _, args := range helpCmds {
		t.Run(strings.Join(args, "_"), func(t *testing.T) {
			isolateEnv(t)
			_, stderr, err := runCLI(t, args, "")
			if err != nil {
				t.Fatalf("%v returned error: %v", args, err)
			}
			for _, want := range []string{envTelemetryEndpoint, envControlEndpoint} {
				if !strings.Contains(stderr, want) {
					t.Errorf("%v help missing %q:\n%s", args, want, stderr)
				}
			}
		})
	}
}

func TestTelemetryFallback404Hint(t *testing.T) {
	const bearerSecret = "tok-fallback-404-secret-xyz"

	controlOnly404 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, `{"title":"not found","token":"`+bearerSecret+`"}`)
	}))
	defer controlOnly404.Close()

	fallbackCases := []struct {
		name string
		args func(t *testing.T) []string
	}{
		{name: "overview", args: func(*testing.T) []string { return []string{"overview"} }},
		{name: "events_once", args: func(*testing.T) []string { return []string{"events"} }},
		{name: "events_follow", args: func(*testing.T) []string { return []string{"events", "--follow"} }},
		{name: "attempt", args: func(*testing.T) []string { return []string{"attempt", "att_01"} }},
		{name: "logs_once", args: func(*testing.T) []string { return []string{"logs", "att_01"} }},
		{name: "logs_all", args: func(*testing.T) []string { return []string{"logs", "att_01", "--all"} }},
		{name: "logs_follow", args: func(*testing.T) []string { return []string{"logs", "att_01", "--follow"} }},
		{name: "artifacts_list", args: func(*testing.T) []string { return []string{"artifacts", "list", "att_01"} }},
		{name: "artifacts_list_all", args: func(*testing.T) []string { return []string{"artifacts", "list", "att_01", "--all"} }},
		{name: "artifacts_download_single", args: func(t *testing.T) []string {
			return []string{"artifacts", "download", "att_01", "--path", "out.txt", "--output", filepath.Join(t.TempDir(), "out.txt")}
		}},
		{name: "artifacts_download_all", args: func(t *testing.T) []string {
			return []string{"artifacts", "download", "att_01", "--output", t.TempDir()}
		}},
		{name: "dlq_list", args: func(*testing.T) []string { return []string{"dlq", "list", "sub_01"} }},
		{name: "dlq_list_all", args: func(*testing.T) []string { return []string{"dlq", "list", "sub_01", "--all"} }},
		{name: "dlq_replay_single", args: func(*testing.T) []string { return []string{"dlq", "replay", "sub_01", "--event-id", "evt_01"} }},
		{name: "dlq_replay_oldest", args: func(*testing.T) []string { return []string{"dlq", "replay", "sub_01", "--oldest", "5"} }},
	}

	for _, tc := range fallbackCases {
		t.Run(tc.name+"/fallback_404_includes_hint", func(t *testing.T) {
			isolateEnv(t)
			t.Setenv(envControlEndpoint, controlOnly404.URL)
			t.Setenv(envAuthToken, bearerSecret)

			_, _, err := runCLI(t, tc.args(t), "")
			if err == nil {
				t.Fatalf("%s unexpectedly succeeded on 404", tc.name)
			}
			msg := err.Error()
			for _, want := range []string{"404", envTelemetryEndpoint, "--endpoint"} {
				if !strings.Contains(msg, want) {
					t.Errorf("%s 404 error %q missing %q", tc.name, msg, want)
				}
			}
			if strings.Contains(msg, bearerSecret) {
				t.Fatalf("%s 404 error leaked bearer token: %q", tc.name, msg)
			}
		})
	}

	t.Run("explicit_telemetry_env_404_omits_fallback_hint", func(t *testing.T) {
		isolateEnv(t)
		t.Setenv(envTelemetryEndpoint, controlOnly404.URL)

		_, _, err := runCLI(t, []string{"attempt", "att_missing"}, "")
		if err == nil || !strings.Contains(err.Error(), "404") {
			t.Fatalf("expected 404 error, got %v", err)
		}
		if strings.Contains(err.Error(), envTelemetryEndpoint) {
			t.Errorf("explicit %s 404 should not include fallback hint: %q", envTelemetryEndpoint, err.Error())
		}
	})

	t.Run("explicit_flag_404_omits_fallback_hint", func(t *testing.T) {
		isolateEnv(t)
		t.Setenv(envControlEndpoint, controlOnly404.URL)

		_, _, err := runCLI(t, []string{"overview", "--endpoint", controlOnly404.URL}, "")
		if err == nil || !strings.Contains(err.Error(), "404") {
			t.Fatalf("expected 404 error, got %v", err)
		}
		if strings.Contains(err.Error(), envTelemetryEndpoint) {
			t.Errorf("explicit --endpoint 404 should not include fallback hint: %q", err.Error())
		}
	})

	t.Run("fallback_non_404_omits_hint", func(t *testing.T) {
		isolateEnv(t)
		unauthorizedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"title":"unauthorized"}`)
		}))
		defer unauthorizedSrv.Close()
		t.Setenv(envControlEndpoint, unauthorizedSrv.URL)

		_, _, err := runCLI(t, []string{"overview"}, "")
		if err == nil || !strings.Contains(err.Error(), "401") {
			t.Fatalf("expected 401 error, got %v", err)
		}
		if strings.Contains(err.Error(), envTelemetryEndpoint) {
			t.Errorf("401 fallback error should not include 404 hint: %q", err.Error())
		}
	})
}
