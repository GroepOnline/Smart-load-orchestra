package main

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestRunNextSIGTERMStopsOfferWait(t *testing.T) {
	connectedCh := make(chan struct{}, 1)
	var claimed atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/ws-ticket"):
			_ = json.NewEncoder(w).Encode(map[string]any{"ticket": "one-time", "expires_at": "2099-01-01T00:00:00Z"})
		case strings.HasSuffix(r.URL.Path, "/channel"):
			proto := r.Header.Get("Sec-WebSocket-Protocol")
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{proto}})
			if err != nil {
				return
			}
			defer func() { _ = conn.Close(websocket.StatusNormalClosure, "done") }()
			select {
			case connectedCh <- struct{}{}:
			default:
			}
			<-r.Context().Done()
		case strings.HasSuffix(r.URL.Path, "/leases/claim"):
			claimed.Store(true)
			w.WriteHeader(500)
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()

	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	args := append([]string{"--run-next"}, runnerAttemptArgs(tokenFile, srv.URL)...)
	args = append(args, "/bin/true")

	var out, errOut syncBuffer
	codeCh := make(chan int, 1)
	go func() {
		codeCh <- run(args, strings.NewReader(""), &out, &errOut)
	}()

	select {
	case <-connectedCh:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for offer channel connection; stderr=%q", errOut.String())
	}

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}

	select {
	case code := <-codeCh:
		if code != 1 {
			t.Fatalf("code=%d out=%q err=%q; want 1 on SIGTERM during offer wait", code, out.String(), errOut.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for --run-next to cancel on SIGTERM; stderr=%q", errOut.String())
	}

	if !strings.Contains(errOut.String(), "discover attempt") {
		t.Fatalf("stderr=%q; want discover attempt error", errOut.String())
	}
	if claimed.Load() {
		t.Fatal("attempt was claimed despite SIGTERM during offer wait")
	}
}

func TestRunAttemptSIGTERMCancelsProcessGroup(t *testing.T) {
	attempt := map[string]any{
		"id": "att_oneshot_sig", "schema_version": "v1", "revision": 1,
		"created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z",
		"job_id": "job_01HF7YAT004ZTR3BYN73C0QP75", "system_id": "sys_1", "fence_token": 1,
		"lease_expires_at_ms": 4102444800000, "handoff_mode": "process", "isolation_class": "process",
		"estimated_units": 1, "measured_usage": 0, "state": "CLAIMED",
	}

	var logMu sync.Mutex
	var logsReceived strings.Builder
	logReadyCh := make(chan struct{}, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			w.WriteHeader(202)
		case strings.HasSuffix(r.URL.Path, "/leases/claim"), strings.HasSuffix(r.URL.Path, "/lease/renew"), strings.HasSuffix(r.URL.Path, "/complete"):
			_ = json.NewEncoder(w).Encode(attempt)
		case strings.HasSuffix(r.URL.Path, "/logs"):
			body, err := io.ReadAll(r.Body)
			if err == nil {
				logMu.Lock()
				logsReceived.Write(body)
				ready := strings.Contains(logsReceived.String(), "one-shot-sigterm-ready")
				logMu.Unlock()
				if ready {
					select {
					case logReadyCh <- struct{}{}:
					default:
					}
				}
			}
			w.WriteHeader(202)
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenFile, []byte("test-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	pidFile := filepath.Join(dir, "child.pid")
	script := `sleep 30 &
printf '%s\n' "$!" > "$1"
printf 'one-shot-sigterm-ready\n'
wait`

	args := append([]string{"--run-attempt", "att_oneshot_sig"}, runnerAttemptArgs(tokenFile, srv.URL)...)
	args = append(args, "/bin/sh", "-c", script, "sh", pidFile)

	var out, errOut syncBuffer
	codeCh := make(chan int, 1)
	go func() {
		codeCh <- run(args, strings.NewReader(""), &out, &errOut)
	}()

	select {
	case <-logReadyCh:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for workload output flush; stderr=%q", errOut.String())
	}

	rawPID, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("read child pid file: %v", err)
	}
	childPID, err := strconv.Atoi(strings.TrimSpace(string(rawPID)))
	if err != nil || childPID <= 0 {
		t.Fatalf("invalid child pid %q: %v", string(rawPID), err)
	}
	defer func() { _ = syscall.Kill(childPID, syscall.SIGKILL) }()

	if err := syscall.Kill(os.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}

	select {
	case code := <-codeCh:
		if code == 0 {
			t.Fatalf("code=%d out=%q err=%q; want non-zero on SIGTERM", code, out.String(), errOut.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for --run-attempt to cancel on SIGTERM; stderr=%q", errOut.String())
	}

	var result struct {
		AttemptID string `json:"attempt_id"`
		ExitCode  int    `json:"exit_code"`
		OK        bool   `json:"ok"`
	}
	if err := json.Unmarshal([]byte(out.String()), &result); err != nil {
		t.Fatalf("unmarshal stdout JSON %q: %v", out.String(), err)
	}
	if result.AttemptID != "att_oneshot_sig" || result.OK {
		t.Fatalf("result=%+v; want attempt_id=att_oneshot_sig and ok=false", result)
	}

	logMu.Lock()
	flushed := logsReceived.String()
	logMu.Unlock()
	if !strings.Contains(flushed, "one-shot-sigterm-ready") {
		t.Fatalf("flushed logs=%q; want buffered workload output", flushed)
	}

	deadline := time.Now().Add(time.Second)
	for {
		err := syscall.Kill(childPID, 0)
		if errors.Is(err, syscall.ESRCH) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("child process %d still alive after SIGTERM cancellation: %v", childPID, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
