package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

type daemonTestClock struct{}

func (daemonTestClock) Now() time.Time { return time.Now().UTC() }

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func hasAttemptSummary(buf *syncBuffer, attemptID string) bool {
	for line := range strings.SplitSeq(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var summary AttemptSummary
		if err := json.Unmarshal([]byte(line), &summary); err == nil && summary.AttemptID == attemptID {
			return true
		}
	}
	return false
}

type recordedHeartbeat struct {
	AvailableSlots int64 `json:"available_slots"`
}

type recordedCompletion struct {
	AttemptID   string
	ExitCode    int64
	LogComplete *bool
}

type daemonTestServer struct {
	mu           sync.Mutex
	heartbeats   []recordedHeartbeat
	completions  []recordedCompletion
	offers       chan string
	dropAllWS    bool
	wsConnects   int
	claimHook    func(attemptID string)
	completeHook func(attemptID string)
	ticketSecret string
}

func newDaemonTestServer(t *testing.T, offerBuf int) (*daemonTestServer, *httptest.Server) {
	t.Helper()
	ds := &daemonTestServer{
		offers:       make(chan string, offerBuf),
		ticketSecret: "secret-ws-ticket-never-log",
	}
	srv := httptest.NewServer(http.HandlerFunc(ds.serveHTTP))
	t.Cleanup(srv.Close)
	return ds, srv
}

func (ds *daemonTestServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch {
	case strings.HasSuffix(r.URL.Path, "/ws-ticket"):
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ticket":     ds.ticketSecret,
			"expires_at": "2099-01-01T00:00:00Z",
		})
	case strings.HasSuffix(r.URL.Path, "/channel"):
		ds.serveChannel(w, r)
	case strings.HasSuffix(r.URL.Path, "/heartbeat"):
		var hb recordedHeartbeat
		_ = json.NewDecoder(r.Body).Decode(&hb)
		ds.mu.Lock()
		ds.heartbeats = append(ds.heartbeats, hb)
		ds.mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	case strings.HasSuffix(r.URL.Path, "/leases/claim"):
		var req claimRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		ds.mu.Lock()
		hook := ds.claimHook
		ds.mu.Unlock()
		if hook != nil {
			hook(req.AttemptID)
		}
		_ = json.NewEncoder(w).Encode(daemonTestAttempt(req.AttemptID))
	case strings.HasSuffix(r.URL.Path, "/lease/renew"):
		attID := attemptIDFromPath(r.URL.Path, "/lease/renew")
		_ = json.NewEncoder(w).Encode(daemonTestAttempt(attID))
	case strings.HasSuffix(r.URL.Path, "/logs"):
		w.WriteHeader(http.StatusAccepted)
	case strings.HasSuffix(r.URL.Path, "/complete"):
		attID := attemptIDFromPath(r.URL.Path, "/complete")
		var comp Completion
		_ = json.NewDecoder(r.Body).Decode(&comp)
		ds.mu.Lock()
		ds.completions = append(ds.completions, recordedCompletion{
			AttemptID:   attID,
			ExitCode:    comp.ExitCode,
			LogComplete: comp.LogComplete,
		})
		hook := ds.completeHook
		ds.mu.Unlock()
		if hook != nil {
			hook(attID)
		}
		_ = json.NewEncoder(w).Encode(daemonTestAttempt(attID))
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func (ds *daemonTestServer) serveChannel(w http.ResponseWriter, r *http.Request) {
	proto := r.Header.Get("Sec-WebSocket-Protocol")
	if proto != "ticket."+ds.ticketSecret {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{proto}})
	if err != nil {
		return
	}
	ds.mu.Lock()
	ds.wsConnects++
	shouldDrop := ds.dropAllWS
	ds.mu.Unlock()
	if shouldDrop {
		_ = conn.Close(websocket.StatusGoingAway, "simulated drop")
		return
	}
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "done") }()
	readCtx := conn.CloseRead(r.Context())
	for seq := 0; ; seq++ {
		select {
		case <-readCtx.Done():
			return
		case attID := <-ds.offers:
			payload := `{"type":"offer","sequence":` + strings.TrimSpace(string(rune('0'+(seq%10)))) + `,"payload":{"attempt":{"id":"` + attID + `"}}}`
			if err := conn.Write(readCtx, websocket.MessageText, []byte(payload)); err != nil {
				return
			}
		}
	}
}

func attemptIDFromPath(path, suffix string) string {
	trimmed := strings.TrimSuffix(path, suffix)
	parts := strings.Split(trimmed, "/")
	return parts[len(parts)-1]
}

func daemonTestAttempt(id string) map[string]any {
	return map[string]any{
		"id":                  id,
		"schema_version":      "v1",
		"revision":            1,
		"created_at":          "2026-01-01T00:00:00Z",
		"updated_at":          "2026-01-01T00:00:00Z",
		"job_id":              "job_01HF7YAT004ZTR3BYN73C0QP75",
		"system_id":           "sys_01",
		"fence_token":         1,
		"lease_expires_at_ms": time.Now().Add(30 * time.Second).UnixMilli(),
		"handoff_mode":        "process",
		"isolation_class":     "process",
		"estimated_units":     1,
		"measured_usage":      0,
		"state":               "CLAIMED",
	}
}

func daemonTestPolicy(logBufBytes int64) RuntimePolicy {
	return RuntimePolicy{
		HeartbeatIntervalMs:   20,
		AcceptTTLMs:           100,
		RunningLeaseTTLMs:     120,
		ReaperIntervalMs:      10,
		FailoverBudgetMs:      10,
		SelfFenceMarginMs:     5,
		OutputDrainTimeoutMs:  100,
		OfflineLogBufferBytes: logBufBytes,
		NodeMaxResponseBytes:  65536,
	}
}

func newDaemonTestClient(t *testing.T, endpoints []string) *NodeClient {
	t.Helper()
	client, err := NewNodeClient(NodeClientConfig{
		Endpoints:        endpoints,
		SystemID:         "sys_01",
		Token:            "secret-bearer-jwt-never-log",
		Version:          "1.0.0-test",
		MaxResponseBytes: 65536,
		RequestTimeout:   5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func waitForCondition(t *testing.T, timeout time.Duration, check func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestNewDaemonValidation(t *testing.T) {
	_, srv := newDaemonTestServer(t, 1)
	client := newDaemonTestClient(t, []string{srv.URL})
	validRunner := RunnerConfig{
		Policy:         daemonTestPolicy(1024),
		Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1024 * 1024},
		AvailableSlots: 1,
		Command:        []string{"/bin/true"},
	}

	if _, err := NewDaemon(nil, DaemonConfig{Runner: validRunner, Clock: daemonTestClock{}}); err == nil {
		t.Fatal("expected error for nil node plane")
	}
	if _, err := NewDaemon(client, DaemonConfig{Runner: validRunner, Clock: nil}); err == nil {
		t.Fatal("expected error for nil clock")
	}
	badRunner := validRunner
	badRunner.Command = nil
	if _, err := NewDaemon(client, DaemonConfig{Runner: badRunner, Clock: daemonTestClock{}}); err == nil {
		t.Fatal("expected error for invalid runner config")
	}

	d, err := NewDaemon(client, DaemonConfig{Runner: validRunner, Clock: daemonTestClock{}})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := d.Run(cancelledCtx, context.Background()); err != nil {
		t.Fatalf("pre-cancelled intakeCtx returned error: %v", err)
	}
}

func TestNextBackoffBounds(t *testing.T) {
	if got := nextBackoff(20*time.Millisecond, 100*time.Millisecond); got != 40*time.Millisecond {
		t.Fatalf("got %s, want 40ms", got)
	}
	if got := nextBackoff(60*time.Millisecond, 100*time.Millisecond); got != 100*time.Millisecond {
		t.Fatalf("got %s, want 100ms", got)
	}
	if got := nextBackoff(100*time.Millisecond, 100*time.Millisecond); got != 100*time.Millisecond {
		t.Fatalf("got %s, want 100ms", got)
	}
}

func TestDaemonIdleHeartbeatsAndIsolatedConsecutiveAttempts(t *testing.T) {
	ds, srv := newDaemonTestServer(t, 4)
	client := newDaemonTestClient(t, []string{srv.URL})

	// First attempt overflows the 32-byte LogBuffer (single line > 32 bytes);
	// second attempt writes a short line and must complete with LogComplete: true.
	var stdout, stderr syncBuffer
	attemptCount := 0
	var countMu sync.Mutex
	completedCh := make(chan string, 2)
	ds.completeHook = func(attemptID string) {
		completedCh <- attemptID
	}

	prepare := func(_ context.Context, att Attempt) (PreparedCommand, error) {
		countMu.Lock()
		attemptCount++
		n := attemptCount
		countMu.Unlock()
		if n == 1 {
			return PreparedCommand{Argv: []string{"/bin/sh", "-c", "printf '0123456789abcdefghijklmnopqrstuvwxyz0123456789\\n'"}}, nil
		}
		return PreparedCommand{Argv: []string{"/bin/sh", "-c", "printf 'ok\\n'"}}, nil
	}

	d, err := NewDaemon(client, DaemonConfig{
		Runner: RunnerConfig{
			Policy:         daemonTestPolicy(32),
			Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1048576, DiskBytes: 1048576},
			AvailableSlots: 2,
			Prepare:        prepare,
		},
		Clock:  daemonTestClock{},
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if err != nil {
		t.Fatal(err)
	}

	intakeCtx, cancelIntake := context.WithCancel(context.Background())
	defer cancelIntake()
	errCh := make(chan error, 1)
	go func() { errCh <- d.Run(intakeCtx, context.Background()) }()

	// Verify idle heartbeats arrive BEFORE any offer exists.
	waitForCondition(t, 2*time.Second, func() bool {
		ds.mu.Lock()
		defer ds.mu.Unlock()
		idleCount := 0
		for _, hb := range ds.heartbeats {
			if hb.AvailableSlots == 2 {
				idleCount++
			}
		}
		return idleCount >= 2
	}, "at least two idle heartbeats before any offer")

	// Send two consecutive offers. Wait for att_noisy_1's NDJSON summary to
	// reach stdout before offering att_clean_2 because completeHook fires on
	// the server before the worker goroutine writes to stdout, and with
	// AvailableSlots: 2 the second attempt could otherwise overtake it.
	ds.offers <- "att_noisy_1"
	if got := <-completedCh; got != "att_noisy_1" {
		t.Fatalf("first completed = %q, want att_noisy_1", got)
	}
	waitForCondition(t, 2*time.Second, func() bool {
		return hasAttemptSummary(&stdout, "att_noisy_1")
	}, "att_noisy_1 NDJSON summary written to stdout")
	ds.offers <- "att_clean_2"
	if got := <-completedCh; got != "att_clean_2" {
		t.Fatalf("second completed = %q, want att_clean_2", got)
	}

	// Shut down cleanly.
	cancelIntake()
	if err := <-errCh; err != nil {
		t.Fatalf("daemon exited with error: %v (stderr=%q)", err, stderr.String())
	}

	// Verify completions: first attempt dropped logs (LogComplete == false),
	// second attempt had an isolated LogBuffer (LogComplete == true).
	ds.mu.Lock()
	comps := append([]recordedCompletion(nil), ds.completions...)
	hbs := append([]recordedHeartbeat(nil), ds.heartbeats...)
	ds.mu.Unlock()
	if len(comps) != 2 {
		t.Fatalf("completions = %+v, want 2", comps)
	}
	if comps[0].LogComplete == nil || *comps[0].LogComplete {
		t.Fatalf("first attempt LogComplete = %v, want false (overflowed 32B buffer)", comps[0].LogComplete)
	}
	if comps[1].LogComplete == nil || !*comps[1].LogComplete {
		t.Fatalf("second attempt LogComplete = %v, want true (isolated LogBuffer)", comps[1].LogComplete)
	}

	// Verify active execution reported available_slots == 0.
	sawZeroSlot := false
	for _, hb := range hbs {
		if hb.AvailableSlots == 0 {
			sawZeroSlot = true
			break
		}
	}
	if !sawZeroSlot {
		t.Fatalf("expected available_slots=0 heartbeat during execution/drain; got %+v", hbs)
	}

	// Verify NDJSON stdout output.
	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("stdout lines = %q, want 2 NDJSON records", stdout.String())
	}
	wantIDs := map[string]bool{"att_noisy_1": true, "att_clean_2": true}
	for i, line := range lines {
		var summary AttemptSummary
		if err := json.Unmarshal([]byte(line), &summary); err != nil {
			t.Fatalf("line %d invalid json %q: %v", i, line, err)
		}
		if !wantIDs[summary.AttemptID] || summary.ExitCode != 0 || !summary.OK {
			t.Fatalf("summary[%d] = %+v", i, summary)
		}
		delete(wantIDs, summary.AttemptID)
	}
	if len(wantIDs) != 0 {
		t.Fatalf("missing summaries: %v", wantIDs)
	}
}

func TestDaemonReconnectsWithEndpointFallbackAfterDrop(t *testing.T) {
	// Primary server drops all WebSocket connections and is then closed,
	// forcing endpoint fallback to the healthy secondary server.
	primaryDS, primarySrv := newDaemonTestServer(t, 1)
	primaryDS.dropAllWS = true
	secondaryDS, secondarySrv := newDaemonTestServer(t, 2)

	completedCh := make(chan string, 1)
	secondaryDS.completeHook = func(attemptID string) {
		completedCh <- attemptID
	}

	client := newDaemonTestClient(t, []string{primarySrv.URL, secondarySrv.URL})
	var stdout, stderr syncBuffer
	d, err := NewDaemon(client, DaemonConfig{
		Runner: RunnerConfig{
			Policy:         daemonTestPolicy(1024),
			Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1048576},
			AvailableSlots: 1,
			Command:        []string{"/bin/sh", "-c", "printf 'recovered\\n'"},
		},
		Clock:  daemonTestClock{},
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if err != nil {
		t.Fatal(err)
	}

	intakeCtx, cancelIntake := context.WithCancel(context.Background())
	defer cancelIntake()
	errCh := make(chan error, 1)
	go func() { errCh <- d.Run(intakeCtx, context.Background()) }()

	// Wait for the primary server to accept and drop the first WebSocket.
	waitForCondition(t, 2*time.Second, func() bool {
		primaryDS.mu.Lock()
		defer primaryDS.mu.Unlock()
		return primaryDS.wsConnects >= 1
	}, "initial primary websocket drop")

	// Close primary server completely so reconnect falls back to secondary.
	primarySrv.Close()
	secondaryDS.offers <- "att_after_fallback"

	select {
	case got := <-completedCh:
		if got != "att_after_fallback" {
			t.Fatalf("completed = %q, want att_after_fallback", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for fallback attempt; stderr=%q", stderr.String())
	}

	cancelIntake()
	if err := <-errCh; err != nil {
		t.Fatalf("daemon error: %v", err)
	}

	errText := stderr.String()
	if !strings.Contains(errText, "offer channel disconnected") {
		t.Fatalf("expected reconnect diagnostic on stderr, got %q", errText)
	}
	// Verify bearer JWT and WebSocket ticket are never leaked.
	if strings.Contains(errText, "secret-bearer-jwt") || strings.Contains(errText, "secret-ws-ticket") {
		t.Fatalf("secret leaked to stderr: %q", errText)
	}
	if strings.Contains(stdout.String(), "secret-bearer-jwt") || strings.Contains(stdout.String(), "secret-ws-ticket") {
		t.Fatalf("secret leaked to stdout: %q", stdout.String())
	}
}

func TestDaemonGracefulDrainAndFastAbort(t *testing.T) {
	t.Run("graceful drain completes active attempt and exits cleanly", func(t *testing.T) {
		ds, srv := newDaemonTestServer(t, 2)
		claimedCh := make(chan struct{}, 1)
		ds.claimHook = func(string) {
			select {
			case claimedCh <- struct{}{}:
			default:
			}
		}

		client := newDaemonTestClient(t, []string{srv.URL})
		var stdout, stderr syncBuffer
		d, err := NewDaemon(client, DaemonConfig{
			Runner: RunnerConfig{
				Policy:         daemonTestPolicy(1024),
				Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1048576},
				AvailableSlots: 1,
				Command:        []string{"/bin/sh", "-c", "sleep 0.15; printf 'finished\\n'"},
			},
			Clock:  daemonTestClock{},
			Stdout: &stdout,
			Stderr: &stderr,
		})
		if err != nil {
			t.Fatal(err)
		}

		intakeCtx, cancelIntake := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() { errCh <- d.Run(intakeCtx, context.Background()) }()

		ds.offers <- "att_drain"
		ds.offers <- "att_should_not_run"

		<-claimedCh
		// Trigger graceful drain while att_drain is running.
		cancelIntake()

		if err := <-errCh; err != nil {
			t.Fatalf("graceful drain returned error: %v", err)
		}

		ds.mu.Lock()
		comps := append([]recordedCompletion(nil), ds.completions...)
		hbs := append([]recordedHeartbeat(nil), ds.heartbeats...)
		ds.mu.Unlock()
		if len(comps) != 1 || comps[0].AttemptID != "att_drain" || comps[0].ExitCode != 0 {
			t.Fatalf("completions = %+v, want only att_drain exit 0", comps)
		}
		if len(hbs) == 0 || hbs[len(hbs)-1].AvailableSlots != 0 {
			t.Fatalf("last heartbeat = %+v, want available_slots=0 during drain", hbs)
		}
		if !strings.Contains(stdout.String(), `"attempt_id":"att_drain"`) || !strings.Contains(stdout.String(), `"ok":true`) {
			t.Fatalf("stdout = %q", stdout.String())
		}
	})

	t.Run("second signal cancels active attempt immediately", func(t *testing.T) {
		ds, srv := newDaemonTestServer(t, 1)
		claimedCh := make(chan struct{}, 1)
		ds.claimHook = func(string) {
			select {
			case claimedCh <- struct{}{}:
			default:
			}
		}

		client := newDaemonTestClient(t, []string{srv.URL})
		var stdout, stderr syncBuffer
		d, err := NewDaemon(client, DaemonConfig{
			Runner: RunnerConfig{
				Policy:         daemonTestPolicy(1024),
				Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1048576},
				AvailableSlots: 1,
				Command:        []string{"/bin/sh", "-c", "sleep 10"},
			},
			Clock:  daemonTestClock{},
			Stdout: &stdout,
			Stderr: &stderr,
		})
		if err != nil {
			t.Fatal(err)
		}

		intakeCtx, cancelIntake := context.WithCancel(context.Background())
		attemptCtx, cancelAttempt := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() { errCh <- d.Run(intakeCtx, attemptCtx) }()

		ds.offers <- "att_abort"
		<-claimedCh
		cancelIntake()
		cancelAttempt()

		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("fast abort err = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("fast abort did not cancel active attempt promptly")
		}
	})

	t.Run("cancelling attemptCtx stops idle daemon promptly", func(t *testing.T) {
		ds, srv := newDaemonTestServer(t, 1)
		client := newDaemonTestClient(t, []string{srv.URL})
		d, err := NewDaemon(client, DaemonConfig{
			Runner: RunnerConfig{
				Policy:         daemonTestPolicy(1024),
				Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1048576},
				AvailableSlots: 1,
				Command:        []string{"/bin/true"},
			},
			Clock: daemonTestClock{},
		})
		if err != nil {
			t.Fatal(err)
		}

		attemptCtx, cancelAttempt := context.WithCancel(context.Background())
		errCh := make(chan error, 1)
		go func() { errCh <- d.Run(context.Background(), attemptCtx) }()

		waitForCondition(t, 2*time.Second, func() bool {
			ds.mu.Lock()
			defer ds.mu.Unlock()
			return ds.wsConnects >= 1
		}, "idle daemon offer channel connected")

		cancelAttempt()
		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("idle attemptCtx cancel err = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("cancelling attemptCtx did not stop idle daemon promptly")
		}
	})
}

func TestDaemonContinuesAfterNonFatalAttemptFailure(t *testing.T) {
	ds, srv := newDaemonTestServer(t, 2)
	completedCh := make(chan string, 2)
	ds.completeHook = func(attemptID string) {
		completedCh <- attemptID
	}

	attemptNum := 0
	var mu sync.Mutex
	prepare := func(_ context.Context, _ Attempt) (PreparedCommand, error) {
		mu.Lock()
		attemptNum++
		n := attemptNum
		mu.Unlock()
		if n == 1 {
			return PreparedCommand{Argv: []string{"/bin/sh", "-c", "exit 7"}}, nil
		}
		return PreparedCommand{Argv: []string{"/bin/sh", "-c", "exit 0"}}, nil
	}

	client := newDaemonTestClient(t, []string{srv.URL})
	var stdout, stderr syncBuffer
	d, err := NewDaemon(client, DaemonConfig{
		Runner: RunnerConfig{
			Policy:         daemonTestPolicy(1024),
			Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1048576},
			AvailableSlots: 1,
			Prepare:        prepare,
		},
		Clock:  daemonTestClock{},
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if err != nil {
		t.Fatal(err)
	}

	intakeCtx, cancelIntake := context.WithCancel(context.Background())
	defer cancelIntake()
	errCh := make(chan error, 1)
	go func() { errCh <- d.Run(intakeCtx, context.Background()) }()

	ds.offers <- "att_fail"
	<-completedCh
	waitForCondition(t, 2*time.Second, func() bool {
		return hasAttemptSummary(&stdout, "att_fail")
	}, "att_fail NDJSON summary written to stdout")
	ds.offers <- "att_pass"
	<-completedCh

	cancelIntake()
	if err := <-errCh; err != nil {
		t.Fatalf("daemon error: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("stdout = %q, want 2 lines", stdout.String())
	}
	var first, second AttemptSummary
	if err := json.Unmarshal([]byte(lines[0]), &first); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(lines[1]), &second); err != nil {
		t.Fatal(err)
	}
	if first.AttemptID != "att_fail" || first.ExitCode != 7 || first.OK {
		t.Fatalf("first = %+v", first)
	}
	if second.AttemptID != "att_pass" || second.ExitCode != 0 || !second.OK {
		t.Fatalf("second = %+v", second)
	}
}

type cancelAfterOpenNodePlane struct {
	DaemonNodePlane
	onOpen func()
}

func (p *cancelAfterOpenNodePlane) OpenOfferChannel(ctx context.Context) (*websocket.Conn, error) {
	conn, err := p.DaemonNodePlane.OpenOfferChannel(ctx)
	if err == nil && p.onOpen != nil {
		p.onOpen()
	}
	return conn, err
}

func newNonReadingWSTestServer(t *testing.T) (*httptest.Server, <-chan struct{}) {
	t.Helper()
	connectedCh := make(chan struct{}, 2)
	stopServer := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/ws-ticket"):
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ticket":     "non-reading-ticket",
				"expires_at": "2099-01-01T00:00:00Z",
			})
		case strings.HasSuffix(r.URL.Path, "/channel"):
			proto := r.Header.Get("Sec-WebSocket-Protocol")
			conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{proto}})
			if err != nil {
				return
			}
			// Intentionally do not read or acknowledge client close frames.
			defer func() { _ = conn.CloseNow() }()
			select {
			case connectedCh <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
			case <-stopServer:
			}
		case strings.HasSuffix(r.URL.Path, "/heartbeat"):
			w.WriteHeader(http.StatusAccepted)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(func() {
		close(stopServer)
		srv.Close()
	})
	return srv, connectedCh
}

func TestDaemonAwaitOfferCancelAgainstNonReadingPeer(t *testing.T) {
	runnerCfg := RunnerConfig{
		Policy:         daemonTestPolicy(1024),
		Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1048576},
		AvailableSlots: 1,
		Command:        []string{"/bin/true"},
	}

	t.Run("intake cancel immediately after accept before WaitOffer read", func(t *testing.T) {
		srv, _ := newNonReadingWSTestServer(t)
		intakeCtx, cancelIntake := context.WithCancel(context.Background())
		defer cancelIntake()

		plane := &cancelAfterOpenNodePlane{
			DaemonNodePlane: newDaemonTestClient(t, []string{srv.URL}),
			onOpen:          cancelIntake,
		}
		d, err := NewDaemon(plane, DaemonConfig{Runner: runnerCfg, Clock: daemonTestClock{}})
		if err != nil {
			t.Fatal(err)
		}

		errCh := make(chan error, 1)
		go func() { errCh <- d.Run(intakeCtx, context.Background()) }()

		select {
		case err := <-errCh:
			if err != nil {
				t.Fatalf("d.Run returned %v; want nil on graceful intake cancel", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("d.Run hung on WebSocket close handshake after intake cancel")
		}
	})

	t.Run("attempt cancel while waiting on non-reading peer", func(t *testing.T) {
		srv, connectedCh := newNonReadingWSTestServer(t)
		d, err := NewDaemon(newDaemonTestClient(t, []string{srv.URL}), DaemonConfig{
			Runner: runnerCfg,
			Clock:  daemonTestClock{},
		})
		if err != nil {
			t.Fatal(err)
		}

		attemptCtx, cancelAttempt := context.WithCancel(context.Background())
		defer cancelAttempt()
		errCh := make(chan error, 1)
		go func() { errCh <- d.Run(context.Background(), attemptCtx) }()

		select {
		case <-connectedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for offer channel connection")
		}
		cancelAttempt()

		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("d.Run returned %v; want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("d.Run hung on WebSocket close handshake after attempt cancel")
		}
	})
}

func TestCloseWebSocketBoundedInterruptsHandshakeOnCancel(t *testing.T) {
	for _, tc := range []struct {
		name        string
		cancelDelay time.Duration
	}{
		{name: "pre-cancelled context", cancelDelay: 0},
		{name: "cancelled mid-handshake", cancelDelay: 50 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := newNonReadingWSTestServer(t)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			dialCtx, dialCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer dialCancel()
			conn, _, err := websocket.Dial(dialCtx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/channel", &websocket.DialOptions{
				Subprotocols: []string{"ticket.non-reading-ticket"},
			})
			if err != nil {
				t.Fatalf("dial: %v", err)
			}

			// The peer never reads; an unbounded Close would block for
			// coder/websocket's fixed 5s close-handshake timeout.
			if tc.cancelDelay == 0 {
				cancel()
			} else {
				timer := time.AfterFunc(tc.cancelDelay, cancel)
				defer timer.Stop()
			}
			done := make(chan struct{})
			go func() {
				CloseWebSocketBounded(ctx, conn, "attempt claimed")
				close(done)
			}()
			select {
			case <-done:
			case <-time.After(1500 * time.Millisecond):
				t.Fatal("CloseWebSocketBounded did not return promptly after cancel against a non-reading peer")
			}
		})
	}
}

func TestCloseWebSocketBoundedCompletesGracefulClose(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proto := r.Header.Get("Sec-WebSocket-Protocol")
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{proto}})
		if err != nil {
			return
		}
		<-conn.CloseRead(r.Context()).Done()
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialCtx, dialCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer dialCancel()
	conn, _, err := websocket.Dial(dialCtx, "ws"+strings.TrimPrefix(srv.URL, "http")+"/channel", &websocket.DialOptions{
		Subprotocols: []string{"ticket.test"},
	})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}

	done := make(chan struct{})
	go func() {
		CloseWebSocketBounded(ctx, conn, "attempt claimed")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("CloseWebSocketBounded did not finish a graceful close handshake")
	}
}
