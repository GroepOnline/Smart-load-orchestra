package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type escalationRecordedCompletion struct {
	AttemptID    string
	ExitCode     int64
	OutcomeClass string
}

type escalationPushServer struct {
	mu          sync.Mutex
	frames      chan map[string]any
	dropConn    chan struct{}
	connCount   atomic.Int32
	connected   chan int32
	acks        chan map[string]any
	claimed     chan string
	completions []escalationRecordedCompletion
	completeCh  chan escalationRecordedCompletion
}

func newEscalationPushServer(t *testing.T) (*escalationPushServer, *httptest.Server) {
	t.Helper()
	ps := &escalationPushServer{
		frames:     make(chan map[string]any, 16),
		dropConn:   make(chan struct{}, 4),
		connected:  make(chan int32, 8),
		acks:       make(chan map[string]any, 16),
		claimed:    make(chan string, 16),
		completeCh: make(chan escalationRecordedCompletion, 16),
	}
	srv := httptest.NewServer(http.HandlerFunc(ps.serveHTTP))
	t.Cleanup(srv.Close)
	return ps, srv
}

func (ps *escalationPushServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch {
	case strings.HasSuffix(r.URL.Path, "/ws-ticket"):
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ticket":     "esc-ticket",
			"expires_at": time.Now().Add(time.Minute).UTC().Format(time.RFC3339),
		})
	case strings.HasSuffix(r.URL.Path, "/channel"):
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			Subprotocols: []string{"ticket.esc-ticket"},
		})
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		n := ps.connCount.Add(1)
		select {
		case ps.connected <- n:
		default:
		}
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
					case ps.acks <- msg:
					default:
					}
				}
			}
		}()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ps.dropConn:
				_ = conn.Close(websocket.StatusGoingAway, "simulated drop")
				return
			case frame := <-ps.frames:
				raw, _ := json.Marshal(frame)
				if err := conn.Write(ctx, websocket.MessageText, raw); err != nil {
					return
				}
			}
		}
	case strings.HasSuffix(r.URL.Path, "/heartbeat"):
		w.WriteHeader(http.StatusAccepted)
	case strings.HasSuffix(r.URL.Path, "/leases/claim"):
		var body struct {
			AttemptID string `json:"attempt_id"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		select {
		case ps.claimed <- body.AttemptID:
		default:
		}
		att := daemonTestAttempt(body.AttemptID)
		att["lease_expires_at"] = time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano)
		_ = json.NewEncoder(w).Encode(att)
	case strings.HasSuffix(r.URL.Path, "/lease/renew"):
		attID := attemptIDFromPath(r.URL.Path, "/lease/renew")
		att := daemonTestAttempt(attID)
		att["lease_expires_at"] = time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano)
		_ = json.NewEncoder(w).Encode(att)
	case strings.HasSuffix(r.URL.Path, "/logs"):
		w.WriteHeader(http.StatusAccepted)
	case strings.HasSuffix(r.URL.Path, "/complete"):
		var req Completion
		_ = json.NewDecoder(r.Body).Decode(&req)
		attID := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/node/attempts/"), "/complete")
		oc := ""
		if req.OutcomeClass != nil {
			oc = *req.OutcomeClass
		}
		rec := escalationRecordedCompletion{AttemptID: attID, ExitCode: req.ExitCode, OutcomeClass: oc}
		ps.mu.Lock()
		ps.completions = append(ps.completions, rec)
		ps.mu.Unlock()
		select {
		case ps.completeCh <- rec:
		default:
		}
		_ = json.NewEncoder(w).Encode(Attempt{ID: attID, FenceToken: 1, State: "cancelled"})
	default:
		http.NotFound(w, r)
	}
}

func startEscalationDaemon(t *testing.T, srvURL string, cmd []string) (context.CancelFunc, <-chan error) {
	t.Helper()
	client := newDaemonTestClient(t, []string{srvURL})
	policy := daemonTestPolicy(4096)
	policy.HeartbeatIntervalMs = 50
	policy.AcceptTTLMs = 6_000
	policy.RunningLeaseTTLMs = 20_000
	var stdout, stderr syncBuffer
	daemon, err := NewDaemon(client, DaemonConfig{
		Runner: RunnerConfig{
			Policy:         policy,
			Capacity:       Capacity{CPUMillis: 1000, MemoryBytes: 1 << 20},
			AvailableSlots: 2,
			Command:        cmd,
		},
		Clock:  daemonTestClock{}, // flake-guard:allow (synchronized via channel barriers)
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() {
		done <- daemon.Run(ctx, ctx)
	}()
	return cancel, done
}

func TestDrainControllerDynamicEscalation(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	d := &Daemon{
		cfg:      DaemonConfig{Clock: fixedTestClock{now: now}},
		inFlight: make(map[string]*inFlightAttempt),
	}
	sigs, ok := d.tryRegisterInFlight("att_dyn")
	if !ok {
		t.Fatal("tryRegisterInFlight failed")
	}
	ctrl := newDrainController(t.Context(), d.cfg.Clock, &d.daemonInFlight)
	defer ctrl.Stop()

	// Initial long deadline should not evict yet.
	longDeadline := now.Add(time.Hour)
	ctrl.Apply(NodeFrame{Type: "drain", DrainDeadlineAt: &longDeadline})
	select {
	case <-sigs.evictCh:
		t.Fatal("unexpected eviction before long deadline")
	default:
	}

	// Tighten deadline to 20ms -> should fire promptly.
	shortDeadline := now.Add(20 * time.Millisecond)
	ctrl.Apply(NodeFrame{Type: "drain", DrainDeadlineAt: &shortDeadline})
	select {
	case <-sigs.evictCh:
	case <-time.After(time.Second):
		t.Fatal("expected tightened drain deadline to evict in-flight attempt")
	}
}

func TestDaemonKeepsPushSocketOpenDuringDrainForEscalationAndCancel(t *testing.T) {
	t.Run("graceful_drain_rejects_offer_then_force_drain_evicts_with_evicted_outcome", testDaemonGracefulDrainRejectsOfferThenForceEvicts)
	t.Run("user_cancel_during_graceful_drain_reports_cancelled", testDaemonUserCancelDuringGracefulDrain)
	t.Run("reconnects_during_drain_and_receives_escalated_force_drain", testDaemonReconnectsDuringDrainForForceEscalation)
}

func testDaemonGracefulDrainRejectsOfferThenForceEvicts(t *testing.T) {
	ps, srv := newEscalationPushServer(t)
	cancel, done := startEscalationDaemon(t, srv.URL, []string{"/bin/sh", "-c", "sleep 30"})
	defer cancel()

	<-ps.connected
	ps.frames <- map[string]any{"type": "offer", "sequence": 1, "payload": map[string]any{"attempt_id": "att_esc_1"}}
	select {
	case got := <-ps.claimed:
		if got != "att_esc_1" {
			t.Fatalf("claimed=%q; want att_esc_1", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for claim")
	}

	// Graceful drain without force and long deadline.
	ps.frames <- map[string]any{
		"type":     "drain",
		"sequence": 2,
		"payload": map[string]any{
			"reason":            "rolling maintenance",
			"drain_deadline_at": time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
			"force":             false,
		},
	}
	// Offer sent during drain must not be claimed.
	ps.frames <- map[string]any{"type": "offer", "sequence": 3, "payload": map[string]any{"attempt_id": "att_rejected_during_drain"}}
	// Escalate drain over the same open push WebSocket.
	ps.frames <- map[string]any{
		"type":     "drain",
		"sequence": 4,
		"payload": map[string]any{
			"reason": "urgent escalation",
			"force":  true,
		},
	}

	select {
	case rec := <-ps.completeCh:
		if rec.AttemptID != "att_esc_1" || rec.OutcomeClass != string(domain.OutcomeClassEvicted) {
			t.Fatalf("completion=%+v; want att_esc_1 with outcome_class=evicted", rec)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for evicted completion")
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("daemon.Run err=%v; want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for daemon exit after drain")
	}

	// Ensure the offer sent during drain was never claimed.
	select {
	case extra := <-ps.claimed:
		t.Fatalf("unexpected claim during drain: %s", extra)
	default:
	}
}

func testDaemonUserCancelDuringGracefulDrain(t *testing.T) {
	ps, srv := newEscalationPushServer(t)
	cancel, done := startEscalationDaemon(t, srv.URL, []string{"/bin/sh", "-c", "sleep 30"})
	defer cancel()

	<-ps.connected
	ps.frames <- map[string]any{"type": "offer", "sequence": 1, "payload": map[string]any{"attempt_id": "att_user_cancel"}}
	select {
	case <-ps.claimed:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for claim")
	}

	ps.frames <- map[string]any{
		"type":     "drain",
		"sequence": 2,
		"payload": map[string]any{
			"reason":            "planned maint",
			"drain_deadline_at": time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
		},
	}
	ps.frames <- map[string]any{
		"type":     "cancel",
		"sequence": 3,
		"payload":  map[string]any{"attempt_id": "att_user_cancel"},
	}

	select {
	case rec := <-ps.completeCh:
		if rec.AttemptID != "att_user_cancel" || rec.OutcomeClass != string(domain.OutcomeClassCancelled) {
			t.Fatalf("completion=%+v; want att_user_cancel with outcome_class=cancelled", rec)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cancelled completion")
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("daemon.Run err=%v; want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for daemon exit")
	}
}

func testDaemonReconnectsDuringDrainForForceEscalation(t *testing.T) {
	ps, srv := newEscalationPushServer(t)
	cancel, done := startEscalationDaemon(t, srv.URL, []string{"/bin/sh", "-c", "sleep 30"})
	defer cancel()

	<-ps.connected
	ps.frames <- map[string]any{"type": "offer", "sequence": 1, "payload": map[string]any{"attempt_id": "att_reconn"}}
	select {
	case <-ps.claimed:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for claim")
	}

	ps.frames <- map[string]any{
		"type":     "drain",
		"sequence": 2,
		"payload": map[string]any{
			"reason":            "graceful maint",
			"drain_deadline_at": time.Now().Add(time.Hour).UTC().Format(time.RFC3339),
		},
	}
	// Wait for drain ack before dropping socket.
	deadline := time.After(5 * time.Second)
	for {
		select {
		case ack := <-ps.acks:
			if payload, ok := ack["payload"].(map[string]any); ok && payload["ack_type"] == "drain" {
				goto dropSocket
			}
			if ack["ack_type"] == "drain" {
				goto dropSocket
			}
		case <-deadline:
			t.Fatal("timed out waiting for drain ack")
		}
	}
dropSocket:
	ps.dropConn <- struct{}{}

	// Wait for daemon to reconnect while att_reconn is still running.
	select {
	case n := <-ps.connected:
		if n < 2 {
			t.Fatalf("connCount=%d; want >= 2", n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for daemon reconnect during drain")
	}

	// Send escalated force drain on the reconnected socket.
	ps.frames <- map[string]any{
		"type":     "drain",
		"sequence": 3,
		"payload":  map[string]any{"force": true},
	}

	select {
	case rec := <-ps.completeCh:
		if rec.AttemptID != "att_reconn" || rec.OutcomeClass != string(domain.OutcomeClassEvicted) {
			t.Fatalf("completion=%+v; want att_reconn with outcome_class=evicted", rec)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for evicted completion after reconnect")
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("daemon.Run err=%v; want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for daemon exit")
	}
}

func TestDrainControllerNilDeadlineInvalidatesStaleTimerGeneration(t *testing.T) {
	t.Parallel()
	entry := &inFlightAttempt{cancelSig: newOnceSignal(), evictSig: newOnceSignal()}
	inFlight := &daemonInFlight{
		inFlight: map[string]*inFlightAttempt{"att_stale_gen": entry},
	}
	ctrl := newDrainController(t.Context(), daemonTestClock{}, inFlight) // flake-guard:allow (deterministic direct fire invocation)
	defer ctrl.Stop()

	future := time.Now().Add(time.Hour).UTC()
	ctrl.Apply(NodeFrame{Type: "drain", DrainDeadlineAt: &future})
	ctrl.mu.Lock()
	staleGen := ctrl.gen
	ctrl.mu.Unlock()

	// Applying a nil-deadline drain frame must invalidate any already-fired timer callback.
	ctrl.Apply(NodeFrame{Type: "drain"})
	ctrl.fire(staleGen)

	select {
	case <-entry.evictSig.ch:
		t.Fatal("stale timer callback must not evict after nil-deadline drain frame")
	default:
	}
}
