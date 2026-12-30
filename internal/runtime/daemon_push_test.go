package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

type pushDaemonServer struct {
	mu          sync.Mutex
	frames      chan map[string]any
	acks        chan map[string]any
	claimed     chan string
	completions []recordedCompletion
	completeCh  chan string
}

func newPushDaemonServer(t *testing.T) (*pushDaemonServer, *httptest.Server) {
	t.Helper()
	ps := &pushDaemonServer{
		frames:     make(chan map[string]any, 16),
		acks:       make(chan map[string]any, 16),
		claimed:    make(chan string, 16),
		completeCh: make(chan string, 16),
	}
	srv := httptest.NewServer(http.HandlerFunc(ps.serveHTTP))
	t.Cleanup(srv.Close)
	return ps, srv
}

func (ps *pushDaemonServer) serveHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch {
	case strings.HasSuffix(r.URL.Path, "/ws-ticket"):
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ticket":     "push-test-ticket",
			"expires_at": time.Now().Add(time.Minute).UTC().Format(time.RFC3339),
		})
	case strings.HasSuffix(r.URL.Path, "/channel"):
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			Subprotocols: []string{"ticket.push-test-ticket"},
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
		ps.mu.Lock()
		ps.completions = append(ps.completions, recordedCompletion{
			AttemptID:   attID,
			ExitCode:    req.ExitCode,
			LogComplete: req.LogComplete,
		})
		ps.mu.Unlock()
		select {
		case ps.completeCh <- attID:
		default:
		}
		_ = json.NewEncoder(w).Encode(Attempt{ID: attID, FenceToken: 1, State: "succeeded"})
	default:
		http.NotFound(w, r)
	}
}

func TestDaemonRemoteDrainAndImmediateCancelFrames(t *testing.T) {
	t.Run("remote cancel wakes supervisor without waiting for heartbeat interval", func(t *testing.T) {
		ps, srv := newPushDaemonServer(t)
		client := newDaemonTestClient(t, []string{srv.URL})

		// Deliberately long 5s heartbeat interval to prove cancel is push-driven.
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
				Command:        []string{"/bin/sh", "-c", "sleep 30"},
			},
			Clock:  daemonTestClock{},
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

		ps.frames <- map[string]any{
			"type":     "offer",
			"sequence": 1,
			"payload":  map[string]any{"attempt": map[string]any{"id": "att_push_cancel"}},
		}

		select {
		case got := <-ps.claimed:
			if got != "att_push_cancel" {
				t.Fatalf("claimed = %q, want att_push_cancel", got)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for attempt claim")
		}

		// Give the workload process a moment to start, then push immediate cancel.
		time.Sleep(100 * time.Millisecond)
		start := time.Now()
		ps.frames <- map[string]any{
			"type":     "cancel",
			"sequence": 2,
			"payload":  map[string]any{"attempt_id": "att_push_cancel"},
		}

		select {
		case got := <-ps.completeCh:
			if got != "att_push_cancel" {
				t.Fatalf("completed = %q, want att_push_cancel", got)
			}
			if elapsed := time.Since(start); elapsed > 3*time.Second {
				t.Fatalf("cancel took %s; expected immediate cancellation well under 10s heartbeat", elapsed)
			}
		case <-time.After(4 * time.Second):
			t.Fatalf("timed out waiting for immediate push-triggered cancellation; stderr=%s", stderr.String())
		}

		// Push remote drain frame and verify Daemon exits cleanly without intakeCtx cancel.
		ps.frames <- map[string]any{
			"type":     "drain",
			"sequence": 3,
			"payload":  map[string]any{"reason": "operator_drain"},
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("Daemon.Run after remote drain returned error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for Daemon.Run to exit after remote drain")
		}
		if !daemon.draining.Load() {
			t.Fatal("expected daemon.draining to be true after remote drain frame")
		}
	})
}
