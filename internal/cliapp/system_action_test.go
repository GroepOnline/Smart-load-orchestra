package cliapp

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestSystemDrainAndPauseActionFlags(t *testing.T) {
	isolateEnv(t)
	type captured struct {
		path        string
		contentType string
		body        string
	}
	var (
		mu  sync.Mutex
		got captured
	)
	lastReq := func() captured {
		mu.Lock()
		defer mu.Unlock()
		return got
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		got = captured{
			path:        r.URL.Path,
			contentType: r.Header.Get("Content-Type"),
			body:        string(raw),
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"id":"sys_01","state":"draining"}`)
	}))
	defer server.Close()

	// Drain with no action flags sends no body and no Content-Type.
	if _, _, err := runCLI(t, []string{"system", "drain", "sys_01", "--endpoint", server.URL}, ""); err != nil {
		t.Fatalf("system drain empty: %v", err)
	}
	req := lastReq()
	if req.path != "/v1/control/systems/sys_01/drain" || req.body != "" || req.contentType != "" {
		t.Fatalf("empty drain req=%+v", req)
	}

	// Pause with --reason trims and sends JSON body.
	if _, _, err := runCLI(t, []string{"system", "pause", "sys_01", "--reason", "  kernel patch  ", "--endpoint", server.URL}, ""); err != nil {
		t.Fatalf("system pause reason: %v", err)
	}
	req = lastReq()
	if req.path != "/v1/control/systems/sys_01/pause" || req.contentType != "application/json" {
		t.Fatalf("pause reason req=%+v", req)
	}
	var pausePayload map[string]any
	if err := json.Unmarshal([]byte(req.body), &pausePayload); err != nil {
		t.Fatalf("unmarshal pause body %q: %v", req.body, err)
	}
	if len(pausePayload) != 1 || pausePayload["reason"] != "kernel patch" {
		t.Fatalf("pausePayload=%v", pausePayload)
	}

	// Pause with whitespace-only --reason sends empty body.
	if _, _, err := runCLI(t, []string{"system", "pause", "sys_01", "--reason", "   ", "--endpoint", server.URL}, ""); err != nil {
		t.Fatalf("system pause whitespace reason: %v", err)
	}
	req = lastReq()
	if req.body != "" || req.contentType != "" {
		t.Fatalf("whitespace pause req=%+v; want empty body", req)
	}

	// Drain with --reason, --deadline-seconds, and --force sends JSON body.
	if _, _, err := runCLI(t, []string{
		"system", "drain", "sys_01",
		"--reason", "node replacement",
		"--deadline-seconds", "300",
		"--force",
		"--endpoint", server.URL,
	}, ""); err != nil {
		t.Fatalf("system drain flags: %v", err)
	}
	req = lastReq()
	if req.path != "/v1/control/systems/sys_01/drain" || req.contentType != "application/json" {
		t.Fatalf("drain flags req=%+v", req)
	}
	var drainPayload map[string]any
	if err := json.Unmarshal([]byte(req.body), &drainPayload); err != nil {
		t.Fatalf("unmarshal drain body %q: %v", req.body, err)
	}
	if drainPayload["reason"] != "node replacement" || drainPayload["deadline_seconds"] != float64(300) || drainPayload["force"] != true {
		t.Fatalf("drainPayload=%v", drainPayload)
	}

	// Drain with --deadline-seconds 0 explicitly includes 0.
	if _, _, err := runCLI(t, []string{
		"system", "drain", "sys_01",
		"--deadline-seconds", "0",
		"--endpoint", server.URL,
	}, ""); err != nil {
		t.Fatalf("system drain zero deadline: %v", err)
	}
	req = lastReq()
	var zeroPayload map[string]any
	if err := json.Unmarshal([]byte(req.body), &zeroPayload); err != nil {
		t.Fatalf("unmarshal zero deadline body %q: %v", req.body, err)
	}
	if len(zeroPayload) != 1 || zeroPayload["deadline_seconds"] != float64(0) {
		t.Fatalf("zeroPayload=%v", zeroPayload)
	}

	// Leading --reason flag before subcommand still routes to drain.
	if _, _, err := runCLI(t, []string{
		"system", "--reason", "maint", "drain", "sys_01", "--endpoint", server.URL,
	}, ""); err != nil {
		t.Fatalf("leading --reason drain: %v", err)
	}
	req = lastReq()
	if req.path != "/v1/control/systems/sys_01/drain" || !strings.Contains(req.body, `"maint"`) {
		t.Fatalf("leading --reason req=%+v", req)
	}
}

func TestSystemActionFlagValidationErrors(t *testing.T) {
	isolateEnv(t)
	longReason := strings.Repeat("a", 513)

	var reqCount atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reqCount.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	cases := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "drain_negative_deadline",
			args:    []string{"system", "drain", "sys_01", "--deadline-seconds", "-1", "--endpoint", server.URL},
			wantErr: "--deadline-seconds must be >= 0",
		},
		{
			name:    "drain_overlong_reason",
			args:    []string{"system", "drain", "sys_01", "--reason", longReason, "--endpoint", server.URL},
			wantErr: "--reason must be at most 512 characters",
		},
		{
			name:    "pause_overlong_reason",
			args:    []string{"system", "pause", "sys_01", "--reason", longReason, "--endpoint", server.URL},
			wantErr: "--reason must be at most 512 characters",
		},
		{
			name:    "pause_rejects_deadline_flag",
			args:    []string{"system", "pause", "sys_01", "--deadline-seconds", "10", "--endpoint", server.URL},
			wantErr: "unknown flag: --deadline-seconds",
		},
		{
			name:    "pause_rejects_force_flag",
			args:    []string{"system", "pause", "sys_01", "--force", "--endpoint", server.URL},
			wantErr: "unknown flag: --force",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := reqCount.Load()
			_, _, err := runCLI(t, tc.args, "")
			if err == nil {
				t.Fatalf("%s: expected error containing %q, got nil", tc.name, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("%s: err=%q; want substring %q", tc.name, err.Error(), tc.wantErr)
			}
			if got := reqCount.Load() - before; got != 0 {
				t.Fatalf("%s: sent %d HTTP requests; want 0", tc.name, got)
			}
		})
	}
}
