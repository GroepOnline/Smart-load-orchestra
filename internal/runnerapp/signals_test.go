package runnerapp

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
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
	stopServer := make(chan struct{})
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
			// Intentionally do not read or acknowledge client close frames so
			// this test verifies --run-next tears down immediately with CloseNow
			// instead of stalling for coder/websocket's 5s close handshake timeout.
			defer func() { _ = conn.CloseNow() }()
			select {
			case connectedCh <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
			case <-stopServer:
			}
		case strings.HasSuffix(r.URL.Path, "/leases/claim"):
			claimed.Store(true)
			w.WriteHeader(500)
		default:
			w.WriteHeader(404)
		}
	}))
	defer srv.Close()
	defer close(stopServer)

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
	case <-time.After(2 * time.Second):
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

	assertProcessGone(t, childPID)
}

func isProcStatZombie(stat string) bool {
	idx := strings.LastIndexByte(stat, ')')
	if idx < 0 || idx+1 >= len(stat) {
		return false
	}
	fields := strings.Fields(stat[idx+1:])
	return len(fields) > 0 && (fields[0] == "Z" || fields[0] == "X")
}

func processIsGone(pid int) bool {
	err := syscall.Kill(pid, 0)
	if errors.Is(err, syscall.ESRCH) {
		return true
	}
	if goruntime.GOOS == "linux" {
		raw, readErr := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if errors.Is(readErr, os.ErrNotExist) {
			return true
		}
		if readErr == nil && isProcStatZombie(string(raw)) {
			return true
		}
	}
	return false
}

func assertProcessGone(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for {
		if processIsGone(pid) {
			return
		}
		if time.Now().After(deadline) {
			_ = syscall.Kill(pid, syscall.SIGKILL)
			t.Fatalf("child process %d still alive after SIGTERM cancellation", pid)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestAssertProcessGoneTreatsZombieAsGone(t *testing.T) {
	if !isProcStatZombie("1234 (sleep (1)) Z 1 2 3 0") {
		t.Fatal("expected Z state with nested parens in comm to be recognized as zombie")
	}
	if isProcStatZombie("1234 (sleep) S 1 2 3 0") {
		t.Fatal("expected S state not to be recognized as zombie")
	}
	if goruntime.GOOS != "linux" {
		return
	}
	if _, err := os.Stat("/bin/sh"); err != nil {
		t.Skip("requires POSIX shell")
	}
	cmd := exec.Command("/bin/sh", "-c", "exit 0")
	if err := cmd.Start(); err != nil {
		t.Fatalf("cmd.Start: %v", err)
	}
	t.Cleanup(func() { _ = cmd.Wait() })

	pid := cmd.Process.Pid
	deadline := time.Now().Add(2 * time.Second)
	becameZombie := false
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err == nil && isProcStatZombie(string(raw)) {
			becameZombie = true
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !becameZombie {
		t.Fatalf("child pid %d did not reach zombie state before timeout", pid)
	}
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("expected kill(pid, 0) to succeed for unreaped zombie %d, got %v", pid, err)
	}
	assertProcessGone(t, pid)
}

func TestOneShotSignalContextRestoresDefaultOnSecondSignal(t *testing.T) {
	if os.Getenv("CHEF_RUNNER_ONESHOT_SIGNAL_HELPER") == "1" {
		ctx, stop := oneShotSignalContext(context.Background())
		defer stop()
		_, _ = fmt.Fprintln(os.Stdout, "ready")
		<-ctx.Done()
		_, _ = fmt.Fprintln(os.Stdout, "cancelled")
		// Simulate a runner that is slow to exit after the first signal.
		select {}
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestOneShotSignalContextRestoresDefaultOnSecondSignal$")
	cmd.Env = append(os.Environ(), "CHEF_RUNNER_ONESHOT_SIGNAL_HELPER=1")
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("cmd.Start: %v", err)
	}
	defer func() {
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
	}()

	lineCh := make(chan string, 4)
	go func() {
		scanner := bufio.NewScanner(stdoutPipe)
		for scanner.Scan() {
			lineCh <- scanner.Text()
		}
		close(lineCh)
	}()

	select {
	case line := <-lineCh:
		if line != "ready" {
			t.Fatalf("first helper line = %q; want ready", line)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for helper ready signal")
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("first SIGTERM: %v", err)
	}

	select {
	case line := <-lineCh:
		if line != "cancelled" {
			t.Fatalf("second helper line = %q; want cancelled", line)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for helper context cancellation on first SIGTERM")
	}

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("second SIGTERM: %v", err)
	}

	waitCh := make(chan error, 1)
	go func() {
		waitCh <- cmd.Wait()
	}()

	select {
	case err := <-waitCh:
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("Wait err = %v; want *exec.ExitError from second SIGTERM", err)
		}
		status, ok := exitErr.Sys().(syscall.WaitStatus)
		if !ok || !status.Signaled() || status.Signal() != syscall.SIGTERM {
			t.Fatalf("wait status = %v (signaled=%v, signal=%v); want SIGTERM", status, status.Signaled(), status.Signal())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for second SIGTERM to terminate helper process")
	}
}

func TestOneShotSignalContextReRaisesBufferedSecondSignal(t *testing.T) {
	t.Run("buffered_before_stop_completes", func(t *testing.T) {
		var sigCh chan<- os.Signal
		var stopped atomic.Bool
		var stopOnce sync.Once
		reraised := make(chan os.Signal, 1)
		stoppedBeforeReRaise := false

		ctx, stop := oneShotSignalContextWith(
			context.Background(),
			func(c chan<- os.Signal, _ ...os.Signal) {
				sigCh = c
			},
			func(c chan<- os.Signal) {
				stopOnce.Do(func() {
					// Simulate a second signal arriving in the window between
					// receiving the first signal and signal.Stop completing.
					c <- os.Interrupt
					stopped.Store(true)
				})
			},
			func(sig os.Signal) {
				stoppedBeforeReRaise = stopped.Load()
				reraised <- sig
			},
		)
		defer stop()

		sigCh <- syscall.SIGTERM

		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for context cancellation")
		}
		select {
		case got := <-reraised:
			if got != os.Interrupt {
				t.Fatalf("re-raised signal = %v; want %v", got, os.Interrupt)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("expected buffered second signal to be re-raised")
		}
		if !stoppedBeforeReRaise {
			t.Fatal("expected signal.Stop to complete before re-raising second signal")
		}
	})

	t.Run("two_signals_buffered_before_wakeup", func(t *testing.T) {
		var stopped atomic.Bool
		reraised := make(chan os.Signal, 1)

		ctx, stop := oneShotSignalContextWith(
			context.Background(),
			func(c chan<- os.Signal, _ ...os.Signal) {
				c <- os.Interrupt
				c <- syscall.SIGTERM
			},
			func(_ chan<- os.Signal) {
				stopped.Store(true)
			},
			func(sig os.Signal) {
				reraised <- sig
			},
		)
		defer stop()

		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for context cancellation")
		}
		select {
		case got := <-reraised:
			if got != syscall.SIGTERM {
				t.Fatalf("re-raised signal = %v; want %v", got, syscall.SIGTERM)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("expected second buffered signal to be re-raised")
		}
		if !stopped.Load() {
			t.Fatal("expected stopNotify to be called")
		}
	})

	t.Run("single_signal_does_not_reraise", func(t *testing.T) {
		var reraised atomic.Bool
		ctx, stop := oneShotSignalContextWith(
			context.Background(),
			func(c chan<- os.Signal, _ ...os.Signal) {
				c <- syscall.SIGTERM
			},
			func(_ chan<- os.Signal) {},
			func(_ os.Signal) {
				reraised.Store(true)
			},
		)
		defer stop()

		select {
		case <-ctx.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for context cancellation")
		}
		stop()
		if reraised.Load() {
			t.Fatal("did not expect reRaise on a single signal")
		}
	})
}
