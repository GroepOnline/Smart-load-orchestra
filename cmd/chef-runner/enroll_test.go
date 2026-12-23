package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

func writeTestTokenFile(t *testing.T, token string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "node.jwt")
	if err := os.WriteFile(p, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func isolateRunnerAuthEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		auth.EnvAuthToken,
		auth.EnvAuthTokenURL,
		auth.EnvAuthClientID,
		auth.EnvAuthClientSecretFile,
		auth.EnvAuthPrivateKeyFile,
		auth.EnvAuthPrivateKeyID,
		auth.EnvAuthMethod,
		auth.EnvAuthResource,
		auth.EnvAuthScope,
	} {
		t.Setenv(key, "")
	}
}

func TestEnrollSubmitAndIdempotencyReplay(t *testing.T) {
	isolateRunnerAuthEnv(t)
	var (
		mu       sync.Mutex
		idemKeys []string
		lastBody map[string]any
		lastAuth string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/node/enroll" {
			http.NotFound(w, r)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		idemKeys = append(idemKeys, r.Header.Get("Idempotency-Key"))
		lastBody = body
		lastAuth = r.Header.Get("Authorization")
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"reg_01","schema_version":"1.0","revision":1,"created_at":"2026-12-21T00:00:00Z","updated_at":"2026-12-21T00:00:00Z","status":"pending","resources":{"cpu_millis":4000,"memory_bytes":8589934592,"disk_bytes":21474836480},"capabilities":["linux","moby-rootless"]}`))
	}))
	defer srv.Close()

	tokFile := writeTestTokenFile(t, "secret-enroll-jwt")
	baseArgs := []string{
		"--enroll",
		"--node-endpoints", srv.URL,
		"--token-file", tokFile,
		"--capabilities", "linux,moby-rootless",
		"--cpu-millis", "4000",
		"--memory-bytes", "8589934592",
		"--disk-bytes", "21474836480",
		"--request-timeout", "5s",
		"--node-max-response-bytes", "65536",
	}

	// 1. Auto-generated Idempotency-Key printed to stderr; token never printed.
	code, out, errOut := runCLI(t, baseArgs...)
	if code != 0 {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	if strings.Contains(out, "secret-enroll-jwt") || strings.Contains(errOut, "secret-enroll-jwt") {
		t.Fatalf("bearer token leaked in output: stdout=%q stderr=%q", out, errOut)
	}
	if !strings.Contains(errOut, "enrollment idempotency-key:") {
		t.Fatalf("expected generated idempotency-key on stderr, got %q", errOut)
	}
	var reg map[string]any
	if err := json.Unmarshal([]byte(out), &reg); err != nil {
		t.Fatalf("decode registration stdout: %v (%q)", err, out)
	}
	if reg["id"] != "reg_01" || reg["status"] != "pending" {
		t.Fatalf("unexpected registration: %+v", reg)
	}

	// 2. Explicit --idempotency-key replay sends the exact caller key.
	replayArgs := append(append([]string{}, baseArgs...), "--idempotency-key", "replay-key-42")
	code, _, errOut = runCLI(t, replayArgs...)
	if code != 0 {
		t.Fatalf("replay code=%d stderr=%q", code, errOut)
	}
	if strings.Contains(errOut, "enrollment idempotency-key:") {
		t.Fatalf("unexpected generated key message on explicit replay: %q", errOut)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(idemKeys) != 2 || idemKeys[0] == "" || idemKeys[1] != "replay-key-42" {
		t.Fatalf("idemKeys = %v", idemKeys)
	}
	if lastAuth != "Bearer secret-enroll-jwt" {
		t.Fatalf("lastAuth = %q", lastAuth)
	}
	resMap, _ := lastBody["resources"].(map[string]any)
	if resMap["cpu_millis"] != float64(4000) || resMap["memory_bytes"] != float64(8589934592) || resMap["disk_bytes"] != float64(21474836480) {
		t.Fatalf("unexpected resources payload: %+v", lastBody)
	}
}

func TestEnrollWaitApproved(t *testing.T) {
	isolateRunnerAuthEnv(t)
	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/node/enroll":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"reg_01","schema_version":"1.0","revision":1,"status":"pending","resources":{"cpu_millis":4000,"memory_bytes":4096},"capabilities":["linux"]}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/node/enroll/reg_01/status":
			n := polls.Add(1)
			w.WriteHeader(http.StatusOK)
			if n < 2 {
				_, _ = w.Write([]byte(`{"id":"reg_01","schema_version":"1.0","revision":1,"status":"pending","resources":{"cpu_millis":4000,"memory_bytes":4096},"capabilities":["linux"]}`))
				return
			}
			_, _ = w.Write([]byte(`{"id":"reg_01","schema_version":"1.0","revision":2,"status":"approved","resources":{"cpu_millis":4000,"memory_bytes":4096},"capabilities":["linux"],"system_id":"sys_bound_01"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	tokFile := writeTestTokenFile(t, "node-jwt")
	code, out, errOut := runCLI(t,
		"--enroll",
		"--node-endpoints", srv.URL,
		"--token-file", tokFile,
		"--capabilities", "linux",
		"--cpu-millis", "4000",
		"--memory-bytes", "4096",
		"--request-timeout", "5s",
		"--node-max-response-bytes", "65536",
		"--wait",
		"--poll-interval", "10ms",
		"--wait-timeout", "2s",
	)
	if code != 0 {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
	if !strings.Contains(errOut, "reg_01") || !strings.Contains(errOut, "waiting for approval") {
		t.Fatalf("expected registration ID and waiting status on stderr, got %q", errOut)
	}
	var reg map[string]any
	if err := json.Unmarshal([]byte(out), &reg); err != nil {
		t.Fatalf("decode stdout: %v (%q)", err, out)
	}
	if reg["status"] != "approved" || reg["system_id"] != "sys_bound_01" {
		t.Fatalf("unexpected approved registration: %+v", reg)
	}
	if polls.Load() < 2 {
		t.Fatalf("expected at least 2 status polls, got %d", polls.Load())
	}
}

func TestEnrollWaitRejectedAndTimeout(t *testing.T) {
	isolateRunnerAuthEnv(t)
	tokFile := writeTestTokenFile(t, "node-jwt")

	// 1. Rejected status exits non-zero and prints final registration JSON.
	rejectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && r.URL.Path == "/v1/node/enroll" {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"reg_rej","schema_version":"1.0","revision":1,"status":"pending","resources":{"cpu_millis":2000,"memory_bytes":4096},"capabilities":["linux"]}`))
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/v1/node/enroll/reg_rej/status" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"reg_rej","schema_version":"1.0","revision":2,"status":"rejected","resources":{"cpu_millis":2000,"memory_bytes":4096},"capabilities":["linux"]}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer rejectSrv.Close()

	code, out, errOut := runCLI(t,
		"--enroll",
		"--node-endpoints", rejectSrv.URL,
		"--token-file", tokFile,
		"--capabilities", "linux",
		"--cpu-millis", "2000",
		"--memory-bytes", "4096",
		"--request-timeout", "5s",
		"--node-max-response-bytes", "65536",
		"--wait",
		"--poll-interval", "10ms",
		"--wait-timeout", "1s",
	)
	if code == 0 || !strings.Contains(errOut, "rejected") || !strings.Contains(out, `"status": "rejected"`) {
		t.Fatalf("rejected wait: code=%d out=%q err=%q", code, out, errOut)
	}

	// 2. Timeout while still pending fails closed (exit non-zero).
	pendingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			w.WriteHeader(http.StatusCreated)
		} else {
			w.WriteHeader(http.StatusOK)
		}
		_, _ = w.Write([]byte(`{"id":"reg_pend","schema_version":"1.0","revision":1,"status":"pending","resources":{"cpu_millis":2000,"memory_bytes":4096},"capabilities":["linux"]}`))
	}))
	defer pendingSrv.Close()

	code, out, errOut = runCLI(t,
		"--enroll",
		"--node-endpoints", pendingSrv.URL,
		"--token-file", tokFile,
		"--capabilities", "linux",
		"--cpu-millis", "2000",
		"--memory-bytes", "4096",
		"--request-timeout", "5s",
		"--node-max-response-bytes", "65536",
		"--idempotency-key", "timeout-replay-key",
		"--wait",
		"--poll-interval", "15ms",
		"--wait-timeout", "60ms",
	)
	if code != 1 || !strings.Contains(errOut, "timed out") || !strings.Contains(errOut, "reg_pend") || !strings.Contains(errOut, "--idempotency-key timeout-replay-key") {
		t.Fatalf("timeout wait: code=%d out=%q err=%q", code, out, errOut)
	}
	var timedOutReg map[string]any
	if err := json.Unmarshal([]byte(out), &timedOutReg); err != nil {
		t.Fatalf("decode timeout stdout JSON: %v (%q)", err, out)
	}
	if timedOutReg["id"] != "reg_pend" || timedOutReg["status"] != "pending" {
		t.Fatalf("unexpected timeout registration JSON: %+v", timedOutReg)
	}
}

func TestEnrollWaitTransientPollRetries(t *testing.T) {
	isolateRunnerAuthEnv(t)
	tokFile := writeTestTokenFile(t, "secret-retry-jwt")

	t.Run("recovers from 429, 503, and closed connection", func(t *testing.T) {
		var polls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/node/enroll":
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":"reg_retry","schema_version":"1.0","revision":1,"status":"pending","resources":{"cpu_millis":2000,"memory_bytes":4096},"capabilities":["linux"]}`))
			case r.Method == http.MethodGet && r.URL.Path == "/v1/node/enroll/reg_retry/status":
				switch polls.Add(1) {
				case 1:
					w.Header().Set("Content-Type", "application/problem+json")
					w.WriteHeader(http.StatusTooManyRequests)
					_, _ = w.Write([]byte(`{"title":"rate limited","status":429}`))
				case 2:
					w.Header().Set("Content-Type", "application/problem+json")
					w.WriteHeader(http.StatusServiceUnavailable)
					_, _ = w.Write([]byte(`{"title":"temporarily unavailable","status":503}`))
				case 3:
					if hj, ok := w.(http.Hijacker); ok {
						conn, _, err := hj.Hijack()
						if err == nil {
							_ = conn.Close()
							return
						}
					}
					w.WriteHeader(http.StatusBadGateway)
				default:
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(`{"id":"reg_retry","schema_version":"1.0","revision":2,"status":"approved","resources":{"cpu_millis":2000,"memory_bytes":4096},"capabilities":["linux"],"system_id":"sys_retry_01"}`))
				}
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		code, out, errOut := runCLI(t,
			"--enroll",
			"--node-endpoints", srv.URL,
			"--token-file", tokFile,
			"--capabilities", "linux",
			"--cpu-millis", "2000",
			"--memory-bytes", "4096",
			"--request-timeout", "2s",
			"--node-max-response-bytes", "65536",
			"--wait",
			"--poll-interval", "10ms",
			"--wait-timeout", "2s",
		)
		if code != 0 {
			t.Fatalf("code=%d out=%q stderr=%q", code, out, errOut)
		}
		if strings.Contains(out, "secret-retry-jwt") || strings.Contains(errOut, "secret-retry-jwt") {
			t.Fatalf("bearer token leaked in output: stdout=%q stderr=%q", out, errOut)
		}
		if polls.Load() != 4 {
			t.Fatalf("expected 4 status polls (3 transient + 1 approved), got %d", polls.Load())
		}
		if !strings.Contains(errOut, "transient poll error") {
			t.Fatalf("expected transient retry warning on stderr, got %q", errOut)
		}
		var reg map[string]any
		if err := json.Unmarshal([]byte(out), &reg); err != nil {
			t.Fatalf("decode stdout: %v (%q)", err, out)
		}
		if reg["status"] != "approved" || reg["system_id"] != "sys_retry_01" {
			t.Fatalf("unexpected approved registration: %+v", reg)
		}
	})

	t.Run("recovers from single-request deadline exceeded", func(t *testing.T) {
		var polls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.Method == http.MethodPost && r.URL.Path == "/v1/node/enroll":
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":"reg_slow","schema_version":"1.0","revision":1,"status":"pending","resources":{"cpu_millis":2000,"memory_bytes":4096},"capabilities":["linux"]}`))
			case r.Method == http.MethodGet && r.URL.Path == "/v1/node/enroll/reg_slow/status":
				if polls.Add(1) == 1 {
					select {
					case <-time.After(150 * time.Millisecond):
					case <-r.Context().Done():
					}
					return
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"id":"reg_slow","schema_version":"1.0","revision":2,"status":"approved","resources":{"cpu_millis":2000,"memory_bytes":4096},"capabilities":["linux"],"system_id":"sys_slow_01"}`))
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		code, out, errOut := runCLI(t,
			"--enroll",
			"--node-endpoints", srv.URL,
			"--token-file", tokFile,
			"--capabilities", "linux",
			"--cpu-millis", "2000",
			"--memory-bytes", "4096",
			"--request-timeout", "50ms",
			"--node-max-response-bytes", "65536",
			"--wait",
			"--poll-interval", "10ms",
			"--wait-timeout", "2s",
		)
		if code != 0 {
			t.Fatalf("code=%d out=%q stderr=%q", code, out, errOut)
		}
		if polls.Load() < 2 {
			t.Fatalf("expected retry after single-request timeout, got %d polls", polls.Load())
		}
		var reg map[string]any
		if err := json.Unmarshal([]byte(out), &reg); err != nil {
			t.Fatalf("decode stdout: %v (%q)", err, out)
		}
		if reg["status"] != "approved" || reg["system_id"] != "sys_slow_01" {
			t.Fatalf("unexpected approved registration: %+v", reg)
		}
	})

	t.Run("stops after bounded consecutive transient errors", func(t *testing.T) {
		var polls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if r.Method == http.MethodPost && r.URL.Path == "/v1/node/enroll" {
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"id":"reg_limit","schema_version":"1.0","revision":1,"status":"pending","resources":{"cpu_millis":2000,"memory_bytes":4096},"capabilities":["linux"]}`))
				return
			}
			polls.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"title":"still unavailable","status":503}`))
		}))
		defer srv.Close()

		code, out, errOut := runCLI(t,
			"--enroll",
			"--node-endpoints", srv.URL,
			"--token-file", tokFile,
			"--capabilities", "linux",
			"--cpu-millis", "2000",
			"--memory-bytes", "4096",
			"--request-timeout", "2s",
			"--node-max-response-bytes", "65536",
			"--idempotency-key", "limit-replay-key",
			"--wait",
			"--poll-interval", "5ms",
			"--wait-timeout", "5s",
		)
		if code != 1 {
			t.Fatalf("expected exit 1 after consecutive transient errors, got code=%d stderr=%q", code, errOut)
		}
		if int(polls.Load()) != maxConsecutiveEnrollPollErrors {
			t.Fatalf("expected %d polls before stopping, got %d", maxConsecutiveEnrollPollErrors, polls.Load())
		}
		if !strings.Contains(errOut, "consecutive transient errors") || !strings.Contains(errOut, "--idempotency-key limit-replay-key") {
			t.Fatalf("expected consecutive error limit and replay hint on stderr, got %q", errOut)
		}
		var reg map[string]any
		if err := json.Unmarshal([]byte(out), &reg); err != nil {
			t.Fatalf("decode last-known stdout JSON: %v (%q)", err, out)
		}
		if reg["id"] != "reg_limit" || reg["status"] != "pending" {
			t.Fatalf("unexpected last-known registration: %+v", reg)
		}
	})
}

func TestEnrollWaitTerminalPollErrors(t *testing.T) {
	isolateRunnerAuthEnv(t)
	tokFile := writeTestTokenFile(t, "node-jwt")

	cases := []struct {
		name   string
		status int
		body   string
	}{
		{
			name:   "http 401 unauthorized",
			status: http.StatusUnauthorized,
			body:   `{"title":"unauthorized","status":401}`,
		},
		{
			name:   "http 404 not found",
			status: http.StatusNotFound,
			body:   `{"title":"not found","status":404}`,
		},
		{
			name:   "malformed json decode error",
			status: http.StatusOK,
			body:   `{"id":"reg_term",`,
		},
		{
			name:   "oversized response body",
			status: http.StatusOK,
			body:   strings.Repeat("x", 1024),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var polls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.Method == http.MethodPost && r.URL.Path == "/v1/node/enroll" {
					w.WriteHeader(http.StatusCreated)
					_, _ = w.Write([]byte(`{"id":"reg_term","schema_version":"1.0","revision":1,"status":"pending","resources":{"cpu_millis":2000,"memory_bytes":4096},"capabilities":["linux"]}`))
					return
				}
				polls.Add(1)
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			code, out, errOut := runCLI(t,
				"--enroll",
				"--node-endpoints", srv.URL,
				"--token-file", tokFile,
				"--capabilities", "linux",
				"--cpu-millis", "2000",
				"--memory-bytes", "4096",
				"--request-timeout", "2s",
				"--node-max-response-bytes", "512",
				"--idempotency-key", "term-replay-key",
				"--wait",
				"--poll-interval", "10ms",
				"--wait-timeout", "2s",
			)
			if code != 1 {
				t.Fatalf("expected exit 1, got code=%d stderr=%q", code, errOut)
			}
			if polls.Load() != 1 {
				t.Fatalf("expected fail-fast with 1 poll (no retries), got %d", polls.Load())
			}
			if !strings.Contains(errOut, "reg_term") || !strings.Contains(errOut, "--idempotency-key term-replay-key") {
				t.Fatalf("expected registration ID and replay hint on stderr, got %q", errOut)
			}
			var reg map[string]any
			if err := json.Unmarshal([]byte(out), &reg); err != nil {
				t.Fatalf("decode last-known stdout JSON: %v (%q)", err, out)
			}
			if reg["id"] != "reg_term" || reg["status"] != "pending" {
				t.Fatalf("unexpected last-known registration: %+v", reg)
			}
		})
	}
}

func TestEnrollWaitCanceledContext(t *testing.T) {
	var (
		errBuf          syncBuffer
		outBuf          bytes.Buffer
		sawIDBeforePoll atomic.Bool
		polls           atomic.Int32
	)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/v1/node/enroll/reg_cancel/status" {
			n := polls.Add(1)
			if n == 1 {
				if strings.Contains(errBuf.String(), "reg_cancel") {
					sawIDBeforePoll.Store(true)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"id":"reg_cancel","schema_version":"1.0","revision":2,"status":"pending","resources":{"cpu_millis":2000,"memory_bytes":4096},"capabilities":["linux"]}`))
				return
			}
			cancel()
			<-r.Context().Done()
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	client, err := runtime.NewEnrollmentClient(runtime.EnrollmentClientConfig{
		Endpoints:        []string{srv.URL},
		Token:            "node-jwt",
		Version:          "test",
		MaxResponseBytes: 65536,
		RequestTimeout:   2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	initial := runtime.Registration{
		ID:            "reg_cancel",
		SchemaVersion: "1.0",
		Revision:      1,
		Status:        "pending",
		Resources:     runtime.Capacity{CPUMillis: 2000, MemoryBytes: 4096},
		Capabilities:  []string{"linux"},
	}

	code := waitForEnrollmentDecision(ctx, client, initial, "cancel-replay-key", 10*time.Millisecond, 5*time.Second, &outBuf, &errBuf)
	if code != 1 {
		t.Fatalf("expected exit 1 on canceled context, got %d (stderr=%q)", code, errBuf.String())
	}
	if !sawIDBeforePoll.Load() {
		t.Fatalf("expected reg_cancel on stderr before first poll tick, got %q", errBuf.String())
	}
	errOut := errBuf.String()
	if !strings.Contains(errOut, "interrupted") || strings.Contains(errOut, "timed out") {
		t.Fatalf("expected distinct interrupted message on stderr, got %q", errOut)
	}
	if !strings.Contains(errOut, "reg_cancel") || !strings.Contains(errOut, "--idempotency-key cancel-replay-key") {
		t.Fatalf("expected registration ID and replay hint on stderr, got %q", errOut)
	}
	var reg runtime.Registration
	if err := json.Unmarshal(outBuf.Bytes(), &reg); err != nil {
		t.Fatalf("decode last-known stdout JSON: %v (%q)", err, outBuf.String())
	}
	if reg.ID != "reg_cancel" || reg.Revision != 2 || reg.Status != "pending" {
		t.Fatalf("expected latest known revision 2 registration on stdout, got %+v", reg)
	}
}

func TestEnrollFailClosedValidation(t *testing.T) {
	isolateRunnerAuthEnv(t)
	tokFile := writeTestTokenFile(t, "node-jwt")

	cases := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "mutually exclusive with version",
			args: []string{"--enroll", "--version"},
			want: "mutually exclusive",
		},
		{
			name: "enroll-only flag without enroll",
			args: []string{"--version", "--capabilities", "linux"},
			want: "requires --enroll",
		},
		{
			name: "unexpected positional arg",
			args: []string{"--enroll", "extra"},
			want: "unexpected argument",
		},
		{
			name: "missing endpoints and auth",
			args: []string{"--enroll", "--capabilities", "linux", "--cpu-millis", "1000", "--memory-bytes", "1024", "--request-timeout", "5s", "--node-max-response-bytes", "65536"},
			want: "--node-endpoints",
		},
		{
			name: "missing capabilities",
			args: []string{"--enroll", "--node-endpoints", "http://127.0.0.1:8080", "--token-file", tokFile, "--cpu-millis", "1000", "--memory-bytes", "1024", "--request-timeout", "5s", "--node-max-response-bytes", "65536"},
			want: "--capabilities",
		},
		{
			name: "non-positive cpu",
			args: []string{"--enroll", "--node-endpoints", "http://127.0.0.1:8080", "--token-file", tokFile, "--capabilities", "linux", "--cpu-millis", "0", "--memory-bytes", "1024", "--request-timeout", "5s", "--node-max-response-bytes", "65536"},
			want: "--cpu-millis",
		},
		{
			name: "non-positive memory",
			args: []string{"--enroll", "--node-endpoints", "http://127.0.0.1:8080", "--token-file", tokFile, "--capabilities", "linux", "--cpu-millis", "1000", "--memory-bytes", "0", "--request-timeout", "5s", "--node-max-response-bytes", "65536"},
			want: "--memory-bytes",
		},
		{
			name: "negative disk",
			args: []string{"--enroll", "--node-endpoints", "http://127.0.0.1:8080", "--token-file", tokFile, "--capabilities", "linux", "--cpu-millis", "1000", "--memory-bytes", "1024", "--disk-bytes", "-1", "--request-timeout", "5s", "--node-max-response-bytes", "65536"},
			want: "--disk-bytes",
		},
		{
			name: "missing request timeout",
			args: []string{"--enroll", "--node-endpoints", "http://127.0.0.1:8080", "--token-file", tokFile, "--capabilities", "linux", "--cpu-millis", "1000", "--memory-bytes", "1024", "--node-max-response-bytes", "65536"},
			want: "--request-timeout",
		},
		{
			name: "missing response bytes",
			args: []string{"--enroll", "--node-endpoints", "http://127.0.0.1:8080", "--token-file", tokFile, "--capabilities", "linux", "--cpu-millis", "1000", "--memory-bytes", "1024", "--request-timeout", "5s"},
			want: "--node-max-response-bytes",
		},
		{
			name: "wait without poll interval",
			args: []string{"--enroll", "--node-endpoints", "http://127.0.0.1:8080", "--token-file", tokFile, "--capabilities", "linux", "--cpu-millis", "1000", "--memory-bytes", "1024", "--request-timeout", "5s", "--node-max-response-bytes", "65536", "--wait", "--wait-timeout", "1s"},
			want: "--poll-interval",
		},
		{
			name: "poll interval without wait",
			args: []string{"--enroll", "--node-endpoints", "http://127.0.0.1:8080", "--token-file", tokFile, "--capabilities", "linux", "--cpu-millis", "1000", "--memory-bytes", "1024", "--request-timeout", "5s", "--node-max-response-bytes", "65536", "--poll-interval", "1s"},
			want: "require --wait",
		},
		{
			name: "poll interval exceeds wait timeout",
			args: []string{"--enroll", "--node-endpoints", "http://127.0.0.1:8080", "--token-file", tokFile, "--capabilities", "linux", "--cpu-millis", "1000", "--memory-bytes", "1024", "--request-timeout", "5s", "--node-max-response-bytes", "65536", "--wait", "--poll-interval", "2s", "--wait-timeout", "1s"},
			want: "--poll-interval must not exceed --wait-timeout",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, _, errOut := runCLI(t, tc.args...)
			if code != 2 || !strings.Contains(errOut, tc.want) {
				t.Fatalf("code=%d stderr=%q, want 2 containing %q", code, errOut, tc.want)
			}
		})
	}

	t.Run("request-timeout flag help marks required with enroll", func(t *testing.T) {
		fs := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
		registerEnrollFlags(fs)
		f := fs.Lookup("request-timeout")
		if f == nil {
			t.Fatal("missing --request-timeout flag")
		}
		if !strings.Contains(f.Usage, "(required with --enroll)") {
			t.Fatalf("--request-timeout usage = %q, want substring %q", f.Usage, "(required with --enroll)")
		}
	})
}
