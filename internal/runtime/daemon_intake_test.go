package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/coder/websocket"
)

func TestOfferIntakeQueueDeduplicatesEvictsAndCancels(t *testing.T) {
	t.Parallel()

	q := newOfferIntakeQueue(3)
	for _, id := range []string{"att_1", "att_2", "att_3"} {
		ok, evicted := q.enqueue(id, nil)
		if !ok || evicted != "" {
			t.Fatalf("enqueue(%q) = (%v, %q), want (true, \"\")", id, ok, evicted)
		}
	}
	if ok, evicted := q.enqueue("att_2", nil); ok || evicted != "" {
		t.Fatalf("duplicate enqueue = (%v, %q), want (false, \"\")", ok, evicted)
	}
	// Enqueuing a 4th distinct offer evicts the oldest (att_1) and reports its ID.
	if ok, evicted := q.enqueue("att_4", nil); !ok || evicted != "att_1" {
		t.Fatalf("evicting enqueue = (%v, %q), want (true, \"att_1\")", ok, evicted)
	}
	if !q.remove("att_3") {
		t.Fatal("expected queued att_3 to be removed on cancel")
	}
	if q.remove("att_1") {
		t.Fatal("expected already-evicted att_1 remove to return false")
	}

	var popped []string
	for {
		id, _, ok := q.popAndRegister(func(string) (inFlightSignals, bool) {
			return inFlightSignals{cancelCh: make(chan struct{}), evictCh: make(chan struct{})}, true
		})
		if !ok {
			break
		}
		popped = append(popped, id)
	}
	if len(popped) != 2 || popped[0] != "att_2" || popped[1] != "att_4" {
		t.Fatalf("popped = %v, want [att_2 att_4]", popped)
	}
}

func TestDaemonEnqueueOfferFrameLogsEviction(t *testing.T) {
	t.Parallel()

	var stderr syncBuffer
	d := &Daemon{stderr: &stderr}
	d.inFlight = make(map[string]*inFlightAttempt)
	q := newOfferIntakeQueue(2)
	ctx := t.Context()

	if !d.enqueueOfferFrame(ctx, ctx, q, "att_1") || !d.enqueueOfferFrame(ctx, ctx, q, "att_2") {
		t.Fatal("expected initial offer frames to enqueue")
	}
	if stderr.String() != "" {
		t.Fatalf("unexpected stderr before capacity exceeded: %q", stderr.String())
	}
	if !d.enqueueOfferFrame(ctx, ctx, q, "att_3") {
		t.Fatal("expected evicting offer frame to enqueue")
	}
	logged := stderr.String()
	if !strings.Contains(logged, "evicted oldest pending offer att_1 for att_3") {
		t.Fatalf("stderr = %q; want eviction log naming att_1 and att_3", logged)
	}
}

func TestDaemonEnqueueOfferFrameAtomicWithPopAndRegister(t *testing.T) {
	t.Parallel()

	d := &Daemon{}
	d.inFlight = make(map[string]*inFlightAttempt)
	q := newOfferIntakeQueue(8)
	ctx := t.Context()

	if !d.enqueueOfferFrame(ctx, ctx, q, "att_race") {
		t.Fatal("expected initial offer frame to enqueue")
	}

	registered := make(chan struct{})
	release := make(chan struct{})
	popDone := make(chan string, 1)
	go func() {
		id, _, ok := q.popAndRegister(func(attemptID string) (inFlightSignals, bool) {
			sigs, ok := d.tryRegisterInFlight(attemptID)
			close(registered)
			<-release
			return sigs, ok
		})
		if !ok {
			popDone <- ""
			return
		}
		popDone <- id
	}()

	<-registered
	enqueueDone := make(chan bool, 1)
	go func() {
		enqueueDone <- d.enqueueOfferFrame(ctx, ctx, q, "att_race")
	}()

	close(release)
	if popped := <-popDone; popped != "att_race" {
		t.Fatalf("popped = %q; want att_race", popped)
	}
	if !<-enqueueDone {
		t.Fatal("expected enqueueOfferFrame to succeed as no-op for in-flight attempt")
	}
	if q.remove("att_race") {
		t.Fatal("att_race was re-queued while already registered in-flight")
	}
}

type saturatedPushServer struct {
	mu               sync.Mutex
	clock            domain.Clock
	frames           chan map[string]any
	pingReq          chan chan error
	acks             chan map[string]any
	claimed          chan string
	completeCh       chan string
	holdCompleteAtt2 chan struct{}
	releaseAtt2Once  sync.Once
	wsConnects       atomic.Int64
	claimedOrder     []string
}

func (s *saturatedPushServer) now() time.Time {
	if s.clock != nil {
		return s.clock.Now()
	}
	return time.Now()
}

func (s *saturatedPushServer) releaseCompleteAtt2() {
	s.releaseAtt2Once.Do(func() {
		if s.holdCompleteAtt2 != nil {
			close(s.holdCompleteAtt2)
		}
	})
}

func newSaturatedPushServer(t *testing.T) (*saturatedPushServer, *httptest.Server) {
	t.Helper()
	s := &saturatedPushServer{
		frames:           make(chan map[string]any, 64),
		pingReq:          make(chan chan error, 8),
		acks:             make(chan map[string]any, 32),
		claimed:          make(chan string, 32),
		completeCh:       make(chan string, 32),
		holdCompleteAtt2: make(chan struct{}),
	}
	srv := httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	t.Cleanup(func() {
		s.releaseCompleteAtt2()
		srv.Close()
	})
	return s, srv
}

func (s *saturatedPushServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch {
	case strings.HasSuffix(r.URL.Path, "/ws-ticket"):
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ticket":     "sat-ticket",
			"expires_at": s.now().Add(time.Minute).UTC().Format(time.RFC3339),
		})
	case strings.HasSuffix(r.URL.Path, "/channel"):
		s.serveWS(w, r)
	case strings.HasSuffix(r.URL.Path, "/heartbeat"), strings.HasSuffix(r.URL.Path, "/logs"):
		w.WriteHeader(http.StatusAccepted)
	case strings.HasSuffix(r.URL.Path, "/leases/claim"):
		var body struct {
			AttemptID string `json:"attempt_id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		s.mu.Lock()
		s.claimedOrder = append(s.claimedOrder, body.AttemptID)
		s.mu.Unlock()
		s.claimed <- body.AttemptID
		att := daemonTestAttempt(body.AttemptID)
		att["lease_expires_at"] = s.now().Add(time.Minute).UTC().Format(time.RFC3339Nano)
		_ = json.NewEncoder(w).Encode(att)
	case strings.HasSuffix(r.URL.Path, "/lease/renew"):
		attID := attemptIDFromPath(r.URL.Path, "/lease/renew")
		att := daemonTestAttempt(attID)
		att["lease_expires_at"] = s.now().Add(time.Minute).UTC().Format(time.RFC3339Nano)
		_ = json.NewEncoder(w).Encode(att)
	case strings.HasSuffix(r.URL.Path, "/complete"):
		attID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/node/attempts/"), "/complete")
		if attID == "att_2" && s.holdCompleteAtt2 != nil {
			select {
			case <-s.holdCompleteAtt2:
			case <-r.Context().Done():
				return
			}
		}
		s.completeCh <- attID
		_ = json.NewEncoder(w).Encode(Attempt{ID: attID, FenceToken: 1, State: "succeeded"})
	default:
		http.NotFound(w, r)
	}
}

func (s *saturatedPushServer) serveWS(w http.ResponseWriter, r *http.Request) {
	s.wsConnects.Add(1)
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols: []string{"ticket.sat-ticket"},
	})
	if err != nil {
		return
	}
	defer func() { _ = conn.CloseNow() }()
	ctx := r.Context()
	go func() {
		for {
			_, raw, err := conn.Read(ctx)
			if err != nil {
				return
			}
			var msg map[string]any
			if json.Unmarshal(raw, &msg) == nil && msg["type"] == "ack" {
				select {
				case s.acks <- msg:
				default:
				}
			}
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case frame := <-s.frames:
			raw, _ := json.Marshal(frame)
			if err := conn.Write(ctx, websocket.MessageText, raw); err != nil {
				return
			}
		case replyCh := <-s.pingReq:
			pingCtx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
			err := conn.Ping(pingCtx)
			cancel()
			replyCh <- err
			if err != nil {
				return
			}
		}
	}
}

func (s *saturatedPushServer) ping(t *testing.T) {
	t.Helper()
	replyCh := make(chan error, 1)
	s.pingReq <- replyCh
	select {
	case err := <-replyCh:
		if err != nil {
			t.Fatalf("server Ping failed under slot saturation: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for server Ping reply")
	}
}

func waitForAckType(t *testing.T, acks <-chan map[string]any, wantType string) {
	t.Helper()
	select {
	case ack := <-acks:
		payload, _ := ack["payload"].(map[string]any)
		if payload["ack_type"] != wantType {
			t.Fatalf("ack payload = %+v, want ack_type=%q", payload, wantType)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %q ack", wantType)
	}
}

func TestDaemonSaturatedPoolAnswersPingsAndExecutesCancelAndDrain(t *testing.T) {
	clk := newFakeTimerClock(time.Time{})
	ps, srv := newSaturatedPushServer(t)
	ps.clock = clk
	client := newDaemonTestClient(t, []string{srv.URL})
	startedDir := t.TempDir()

	policy := daemonTestPolicy(4096)
	policy.HeartbeatIntervalMs = 5_000
	policy.AcceptTTLMs = 6_000
	policy.RunningLeaseTTLMs = 20_000

	var stdout, stderr syncBuffer
	daemon, err := NewDaemon(client, DaemonConfig{
		Runner: RunnerConfig{
			Policy:         policy,
			Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20},
			AvailableSlots: 1,
			Command:        []string{"/bin/sh", "-c", "touch " + startedDir + "/$$ && exec sleep 30"},
			Clock:          clk,
		},
		Clock:  clk,
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		done <- daemon.Run(t.Context(), context.Background())
	}()

	// 1. Saturate the single worker slot with att_1.
	ps.frames <- map[string]any{
		"type":     "offer",
		"sequence": 1,
		"payload":  map[string]any{"attempt": map[string]any{"id": "att_1"}},
	}
	select {
	case got := <-ps.claimed:
		if got != "att_1" {
			t.Fatalf("first claimed = %q, want att_1", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for att_1 claim")
	}

	// 2. Flood continuous offers (including duplicates) while slot is saturated.
	seq := 2
	for _, id := range []string{"att_1", "att_cancel_queued", "att_2", "att_2", "att_3", "att_3"} {
		ps.frames <- map[string]any{
			"type":     "offer",
			"sequence": seq,
			"payload":  map[string]any{"attempt": map[string]any{"id": id}},
		}
		seq++
	}

	// 3. Ping must succeed immediately while the slot is saturated.
	ps.ping(t)
	ps.ping(t)

	// 4. Cancel queued offer before it starts, then cancel the saturated running attempt.
	ps.frames <- map[string]any{
		"type":     "cancel",
		"sequence": seq,
		"payload":  map[string]any{"attempt_id": "att_cancel_queued"},
	}
	seq++
	waitForAckType(t, ps.acks, "cancel")

	waitForCondition(t, 3*time.Second, func() bool {
		entries, err := os.ReadDir(startedDir)
		return err == nil && len(entries) >= 1
	}, "att_1 worker process started")
	ps.frames <- map[string]any{
		"type":     "cancel",
		"sequence": seq,
		"payload":  map[string]any{"attempt_id": "att_1"},
	}
	seq++
	waitForAckType(t, ps.acks, "cancel")

	select {
	case got := <-ps.completeCh:
		if got != "att_1" {
			t.Fatalf("completed = %q, want att_1", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for att_1 cancellation completion; stderr=%s", stderr.String())
	}

	// 5. Slot freed -> att_cancel_queued was dropped, so att_2 must be claimed next.
	select {
	case got := <-ps.claimed:
		if got != "att_2" {
			t.Fatalf("second claimed = %q, want att_2 (att_cancel_queued should have been cancelled while queued)", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for att_2 claim")
	}

	// 6. Send drain while att_2 is running, then cancel att_2 so Daemon.Run exits cleanly.
	waitForCondition(t, 3*time.Second, func() bool {
		entries, err := os.ReadDir(startedDir)
		return err == nil && len(entries) >= 2
	}, "att_2 worker process started")
	ps.frames <- map[string]any{
		"type":     "cancel",
		"sequence": seq,
		"payload":  map[string]any{"attempt_id": "att_2"},
	}
	seq++
	waitForAckType(t, ps.acks, "cancel")

	ps.frames <- map[string]any{
		"type":     "drain",
		"sequence": seq,
		"payload":  map[string]any{"reason": "operator_drain"},
	}
	waitForAckType(t, ps.acks, "drain")
	ps.releaseCompleteAtt2()

	select {
	case got := <-ps.completeCh:
		if got != "att_2" {
			t.Fatalf("second completed = %q, want att_2", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for att_2 completion")
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Daemon.Run returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Daemon.Run to exit after drain")
	}

	if connects := ps.wsConnects.Load(); connects != 1 {
		t.Fatalf("wsConnects = %d, want 1 (no server CloseNow reconnects)", connects)
	}
	ps.mu.Lock()
	claimed := append([]string(nil), ps.claimedOrder...)
	ps.mu.Unlock()
	if len(claimed) != 2 || claimed[0] != "att_1" || claimed[1] != "att_2" {
		t.Fatalf("claimedOrder = %v, want [att_1 att_2]", claimed)
	}
}
