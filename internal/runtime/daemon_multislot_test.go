package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/coder/websocket"
)

type recordedPSIHeartbeat struct {
	AvailableSlots   int64  `json:"available_slots"`
	CpuAvg10Micro    *int64 `json:"cpu_avg10_micro,omitempty"`
	MemoryAvg10Micro *int64 `json:"memory_avg10_micro,omitempty"`
	IoAvg10Micro     *int64 `json:"io_avg10_micro,omitempty"`
	AsOfMs           *int64 `json:"as_of_ms,omitempty"`
}

type multislotTestServer struct {
	mu              sync.Mutex
	heartbeats      []recordedPSIHeartbeat
	completions     map[string]Completion
	offers          chan string
	wsConnects      atomic.Int32
	failRenewFor    string
	leaseTTL        time.Duration
	clock           domain.Clock
	goodRenews      *countBarrier
	completeNotify  chan string
	heartbeatNotify chan recordedPSIHeartbeat
}

func (ms *multislotTestServer) now() time.Time {
	if ms.clock != nil {
		return ms.clock.Now()
	}
	return time.Now()
}

func newMultislotTestServer(t *testing.T, offerBuf int, leaseTTL time.Duration, opts ...func(*multislotTestServer)) (*multislotTestServer, *httptest.Server) {
	t.Helper()
	ms := &multislotTestServer{
		completions:     make(map[string]Completion),
		offers:          make(chan string, offerBuf),
		leaseTTL:        leaseTTL,
		completeNotify:  make(chan string, 16),
		heartbeatNotify: make(chan recordedPSIHeartbeat, 64),
	}
	for _, opt := range opts {
		opt(ms)
	}
	srv := httptest.NewServer(http.HandlerFunc(ms.serveHTTP))
	t.Cleanup(srv.Close)
	return ms, srv
}

func (ms *multislotTestServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch {
	case strings.HasSuffix(r.URL.Path, "/ws-ticket"):
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ticket":     "ws-ticket-multislot",
			"expires_at": "2099-01-01T00:00:00Z",
		})
	case strings.HasSuffix(r.URL.Path, "/channel"):
		proto := r.Header.Get("Sec-WebSocket-Protocol")
		if proto != "ticket.ws-ticket-multislot" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{proto}})
		if err != nil {
			return
		}
		ms.wsConnects.Add(1)
		defer func() { _ = conn.Close(websocket.StatusNormalClosure, "done") }()
		readCtx := conn.CloseRead(r.Context())
		for seq := 1; ; seq++ {
			select {
			case <-readCtx.Done():
				return
			case attID, ok := <-ms.offers:
				if !ok {
					return
				}
				payload, _ := json.Marshal(map[string]any{
					"type":     "offer",
					"sequence": seq,
					"payload":  map[string]any{"attempt": map[string]any{"id": attID}},
				})
				if err := conn.Write(readCtx, websocket.MessageText, payload); err != nil {
					return
				}
			}
		}
	case strings.HasSuffix(r.URL.Path, "/heartbeat"):
		var hb recordedPSIHeartbeat
		_ = json.NewDecoder(r.Body).Decode(&hb)
		ms.mu.Lock()
		ms.heartbeats = append(ms.heartbeats, hb)
		ms.mu.Unlock()
		select {
		case ms.heartbeatNotify <- hb:
		default:
		}
		w.WriteHeader(http.StatusAccepted)
	case strings.HasSuffix(r.URL.Path, "/leases/claim"):
		var req claimRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		att := daemonTestAttempt(req.AttemptID)
		att["lease_expires_at_ms"] = ms.now().Add(ms.leaseTTL).UnixMilli()
		_ = json.NewEncoder(w).Encode(att)
	case strings.HasSuffix(r.URL.Path, "/lease/renew"):
		attID := attemptIDFromPath(r.URL.Path, "/lease/renew")
		ms.mu.Lock()
		failID := ms.failRenewFor
		ms.mu.Unlock()
		if failID != "" && attID == failID {
			http.Error(w, `{"error":"temporarily_unavailable"}`, http.StatusServiceUnavailable)
			return
		}
		att := daemonTestAttempt(attID)
		att["lease_expires_at_ms"] = ms.now().Add(ms.leaseTTL).UnixMilli()
		if ms.goodRenews != nil {
			ms.goodRenews.Inc()
		}
		_ = json.NewEncoder(w).Encode(att)
	case strings.HasSuffix(r.URL.Path, "/logs"):
		w.WriteHeader(http.StatusAccepted)
	case strings.HasSuffix(r.URL.Path, "/complete"):
		attID := attemptIDFromPath(r.URL.Path, "/complete")
		var comp Completion
		_ = json.NewDecoder(r.Body).Decode(&comp)
		ms.mu.Lock()
		ms.completions[attID] = comp
		ms.mu.Unlock()
		select {
		case ms.completeNotify <- attID:
		default:
		}
		_ = json.NewEncoder(w).Encode(daemonTestAttempt(attID))
	default:
		http.NotFound(w, r)
	}
}

func TestDaemonMultislotConcurrentExecutionAndPSIHeartbeat(t *testing.T) {
	clk := newFakeTimerClock(time.Time{})
	ms, srv := newMultislotTestServer(t, 8, 5*time.Second, func(s *multislotTestServer) {
		s.clock = clk
	})
	psiRoot := t.TempDir()
	writeHeartbeatPSIFixture(t, psiRoot, "14.50", "3.25", "1.00")

	workDir := t.TempDir()
	gateFile := filepath.Join(workDir, "release.gate")
	startedDir := filepath.Join(workDir, "started")
	if err := os.MkdirAll(startedDir, 0o755); err != nil {
		t.Fatal(err)
	}

	// Each attempt creates a unique marker file and waits for release.gate.
	script := `touch "$1/p_$$"; while [ ! -f "$2" ]; do sleep 0.02; done`
	client := newDaemonTestClient(t, []string{srv.URL})
	stdout := &syncBuffer{}
	stderr := &syncBuffer{}
	daemon, err := NewDaemon(client, DaemonConfig{
		Runner: RunnerConfig{
			Policy:         daemonTestPolicy(4096),
			Capacity:       Capacity{CPUMillis: 4000, MemoryBytes: 4096 * 1024 * 1024},
			AvailableSlots: 2,
			Command:        []string{"/bin/sh", "-c", script, "worker", startedDir, gateFile},
			PSI:            NewPSIReader(psiRoot),
			Clock:          clk,
		},
		Clock:  clk,
		Stdout: stdout,
		Stderr: stderr,
	})
	if err != nil {
		t.Fatal(err)
	}

	intakeCtx, cancelIntake := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- daemon.Run(intakeCtx, context.Background()) }()

	// Push two distinct attempts plus a duplicate of the first.
	ms.offers <- "att_multi_1"
	ms.offers <- "att_multi_1"
	ms.offers <- "att_multi_2"

	// Wait until both worker processes are concurrently alive.
	waitForCondition(t, harnessWaitTimeout, func() bool {
		entries, err := os.ReadDir(startedDir)
		return err == nil && len(entries) >= 2
	}, "two concurrent worker processes")
	clk.WaitForTickers(t, 3)

	if connects := ms.wsConnects.Load(); connects != 1 {
		t.Fatalf("wsConnects=%d, want 1 persistent WebSocket", connects)
	}

	// Advance one heartbeat interval so the daemon deterministically emits a
	// 0-slot heartbeat with live PSI while both slots remain occupied.
	clk.Advance(20 * time.Millisecond)
	sawZeroSlotsWithPSI := false
	deadline := time.After(harnessWaitTimeout)
	for !sawZeroSlotsWithPSI {
		select {
		case hb := <-ms.heartbeatNotify:
			if hb.AvailableSlots == 0 &&
				hb.CpuAvg10Micro != nil && *hb.CpuAvg10Micro == 14_500_000 &&
				hb.MemoryAvg10Micro != nil && *hb.MemoryAvg10Micro == 3_250_000 &&
				hb.IoAvg10Micro != nil && *hb.IoAvg10Micro == 1_000_000 &&
				hb.AsOfMs != nil && *hb.AsOfMs > 0 {
				sawZeroSlotsWithPSI = true
			}
		case <-deadline:
			ms.mu.Lock()
			t.Fatalf("did not observe 0-slot heartbeat with PSI; heartbeats=%+v", ms.heartbeats)
			ms.mu.Unlock()
		}
	}

	// Release both workers and verify both complete cleanly.
	if err := os.WriteFile(gateFile, []byte("go"), 0o600); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		select {
		case <-ms.completeNotify:
		case <-time.After(harnessWaitTimeout):
			t.Fatal("timed out waiting for concurrent attempt completions")
		}
	}

	cancelIntake()
	if err := <-done; err != nil {
		t.Fatalf("daemon.Run returned error on graceful shutdown: %v", err)
	}

	ms.mu.Lock()
	defer ms.mu.Unlock()
	if len(ms.completions) != 2 {
		t.Fatalf("completions=%d, want 2 (duplicate offer must be suppressed)", len(ms.completions))
	}
	for _, id := range []string{"att_multi_1", "att_multi_2"} {
		if comp, ok := ms.completions[id]; !ok || comp.ExitCode != 0 {
			t.Fatalf("completion[%s]=%+v ok=%v, want exit_code=0", id, comp, ok)
		}
	}
}

type errStdoutWriter struct {
	err error
}

func (w errStdoutWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func TestDaemonFatalWorkerErrorUnblocksIdleOfferStream(t *testing.T) {
	ms, srv := newMultislotTestServer(t, 4, 5*time.Second)
	client := newDaemonTestClient(t, []string{srv.URL})
	encodeBoom := errors.New("stdout broken pipe")

	daemon, err := NewDaemon(client, DaemonConfig{
		Runner: RunnerConfig{
			Policy:         daemonTestPolicy(4096),
			Capacity:       Capacity{CPUMillis: 4000, MemoryBytes: 4096 * 1024 * 1024},
			AvailableSlots: 2,
			Command:        []string{"/bin/sh", "-c", "exit 0"},
			Clock:          daemonTestClock{},
		},
		Clock:  daemonTestClock{},
		Stdout: errStdoutWriter{err: encodeBoom},
		Stderr: &syncBuffer{},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Keep both intakeCtx and attemptCtx active; WebSocket stays open and idle
	// after the single offer so Daemon.Run can only return if fatal worker error
	// cancels waitCtx.
	intakeCtx, cancelIntake := context.WithCancel(context.Background())
	defer cancelIntake()
	done := make(chan error, 1)
	go func() { done <- daemon.Run(intakeCtx, context.Background()) }()

	ms.offers <- "att_fatal_encode"

	select {
	case runErr := <-done:
		if !errors.Is(runErr, encodeBoom) {
			t.Fatalf("daemon.Run error=%v, want wrapped %v", runErr, encodeBoom)
		}
	case <-time.After(3 * time.Second):
		cancelIntake()
		t.Fatal("daemon.Run hung on idle WebSocket after fatal worker error")
	}
}

func TestDaemonMultislotIsolatedSelfFenceAndGracefulDrain(t *testing.T) {
	clk := newFakeTimerClock(time.Time{})
	ms, srv := newMultislotTestServer(t, 8, 180*time.Millisecond, func(s *multislotTestServer) {
		s.clock = clk
		s.goodRenews = newCountBarrier()
		s.failRenewFor = "att_fence_bad"
	})

	workDir := t.TempDir()
	gateFile := filepath.Join(workDir, "release.gate")
	startedDir := filepath.Join(workDir, "started")
	if err := os.MkdirAll(startedDir, 0o755); err != nil {
		t.Fatal(err)
	}

	script := `touch "$1/p_$$"; while [ ! -f "$2" ]; do sleep 0.02; done`
	client := newDaemonTestClient(t, []string{srv.URL})
	fencedBarrier := newStageBarrier()
	var fenced atomic.Int32
	daemon, err := NewDaemon(client, DaemonConfig{
		Runner: RunnerConfig{
			Policy:         daemonTestPolicy(4096),
			Capacity:       Capacity{CPUMillis: 4000, MemoryBytes: 4096 * 1024 * 1024},
			AvailableSlots: 2,
			Command:        []string{"/bin/sh", "-c", script, "worker", startedDir, gateFile},
			Clock:          clk,
		},
		Clock:  clk,
		Stdout: &syncBuffer{},
		Stderr: &syncBuffer{},
		OnFence: func(FenceEvent) {
			fenced.Add(1)
			fencedBarrier.Signal()
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	intakeCtx, cancelIntake := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- daemon.Run(intakeCtx, context.Background()) }()

	ms.offers <- "att_fence_bad"
	ms.offers <- "att_fence_good"

	waitForCondition(t, harnessWaitTimeout, func() bool {
		entries, err := os.ReadDir(startedDir)
		return err == nil && len(entries) >= 2
	}, "both fenced and healthy workers started")
	clk.WaitForTickers(t, 3)
	clk.WaitForTimers(t, 2)

	// Step virtual time in heartbeat intervals: att_fence_good renews and rearms
	// on every step while att_fence_bad fails renewal and self-fences at 175ms.
	for range 10 {
		if fenced.Load() >= 1 {
			break
		}
		prevGood := ms.goodRenews.Load()
		prevRearms := clk.AfterFuncCount()
		clk.Advance(20 * time.Millisecond)
		ms.goodRenews.WaitAtLeast(t, prevGood+1, "healthy sibling renewal")
		clk.WaitForAfterFuncCount(t, prevRearms+1, "healthy sibling fence rearm")
	}
	fencedBarrier.Wait(t, "bad attempt self-fence callback")

	// Trigger graceful drain while att_fence_good is still running.
	cancelIntake()
	waitForCondition(t, harnessWaitTimeout, func() bool {
		return daemon.draining.Load()
	}, "daemon entered draining state")
	if err := os.WriteFile(gateFile, []byte("go"), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := <-done; err != nil {
		t.Fatalf("daemon.Run returned unexpected error: %v", err)
	}

	ms.mu.Lock()
	defer ms.mu.Unlock()
	if comp, ok := ms.completions["att_fence_good"]; !ok || comp.ExitCode != 0 {
		t.Fatalf("healthy sibling completion=%+v ok=%v, want exit_code=0", comp, ok)
	}
	if _, fencedCompleted := ms.completions["att_fence_bad"]; fencedCompleted {
		t.Fatal("fenced attempt must not report completion after self-fence")
	}
}
