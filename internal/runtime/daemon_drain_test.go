package runtime

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type fixedTestClock struct {
	now time.Time
}

func (c fixedTestClock) Now() time.Time { return c.now }

func TestReadNodeFrameDecodesDrainDeadlineAndForce(t *testing.T) {
	t.Parallel()
	wantDeadline := time.Date(2026, 6, 1, 12, 5, 0, 0, time.UTC)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		frame := `{"type":"drain","sequence":7,"payload":{"reason":"kernel patch","drain_deadline_at":"2026-06-01T12:05:00Z","force":true}}`
		_ = conn.Write(r.Context(), websocket.MessageText, []byte(frame))
		<-r.Context().Done()
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = conn.CloseNow() }()

	got, err := ReadNodeFrame(ctx, conn)
	if err != nil {
		t.Fatalf("ReadNodeFrame: %v", err)
	}
	if got.Type != "drain" || got.Sequence != 7 || got.Reason != "kernel patch" || !got.Force {
		t.Fatalf("frame = %+v; want type=drain seq=7 reason='kernel patch' force=true", got)
	}
	if got.DrainDeadlineAt == nil || !got.DrainDeadlineAt.Equal(wantDeadline) {
		t.Fatalf("DrainDeadlineAt = %v; want %v", got.DrainDeadlineAt, wantDeadline)
	}
}

func TestEnforceDrainDeadlineForceAndExpiryCancelInFlight(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	newDaemonWithAttempt := func(t *testing.T) (*Daemon, <-chan struct{}) {
		t.Helper()
		d := &Daemon{
			cfg:      DaemonConfig{Clock: fixedTestClock{now: now}},
			inFlight: make(map[string]*inFlightAttempt),
		}
		cancelCh, ok := d.tryRegisterInFlight("att_1")
		if !ok {
			t.Fatal("failed to register in-flight attempt")
		}
		return d, cancelCh
	}

	t.Run("force_cancels_immediately", func(t *testing.T) {
		t.Parallel()
		d, cancelCh := newDaemonWithAttempt(t)
		stop := enforceDrainDeadline(context.Background(), d.cfg.Clock, &d.daemonInFlight, NodeFrame{Type: "drain", Force: true})
		defer stop()
		select {
		case <-cancelCh:
		default:
			t.Fatal("expected force drain to cancel in-flight attempt immediately")
		}
	})

	t.Run("expired_deadline_cancels_immediately", func(t *testing.T) {
		t.Parallel()
		d, cancelCh := newDaemonWithAttempt(t)
		expired := now.Add(-time.Second)
		stop := enforceDrainDeadline(context.Background(), d.cfg.Clock, &d.daemonInFlight, NodeFrame{Type: "drain", DrainDeadlineAt: &expired})
		defer stop()
		select {
		case <-cancelCh:
		default:
			t.Fatal("expected expired drain deadline to cancel in-flight attempt immediately")
		}
	})

	t.Run("future_deadline_cancels_on_expiry", func(t *testing.T) {
		t.Parallel()
		d, cancelCh := newDaemonWithAttempt(t)
		soon := now.Add(25 * time.Millisecond)
		stop := enforceDrainDeadline(context.Background(), d.cfg.Clock, &d.daemonInFlight, NodeFrame{Type: "drain", DrainDeadlineAt: &soon})
		defer stop()
		select {
		case <-cancelCh:
		case <-time.After(time.Second):
			t.Fatal("expected future drain deadline to cancel in-flight attempt upon expiry")
		}
	})

	t.Run("plain_drain_does_not_cancel_in_flight", func(t *testing.T) {
		t.Parallel()
		d, cancelCh := newDaemonWithAttempt(t)
		stop := enforceDrainDeadline(context.Background(), d.cfg.Clock, &d.daemonInFlight, NodeFrame{Type: "drain"})
		defer stop()
		select {
		case <-cancelCh:
			t.Fatal("plain drain without force or deadline must not cancel in-flight attempts")
		default:
		}
	})
}

func TestPumpOfferConnReadsPendingDrainFrameAfterLocalIntakeCancel(t *testing.T) {
	t.Parallel()

	t.Run("reads_pending_drain_frame_when_draining_already_set", func(t *testing.T) {
		t.Parallel()
		wantDeadline := time.Date(2026, 6, 1, 12, 5, 0, 0, time.UTC)
		ackCh := make(chan string, 1)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer func() { _ = conn.CloseNow() }()
			frame := `{"type":"drain","sequence":9,"payload":{"reason":"urgent maint","drain_deadline_at":"2026-06-01T12:05:00Z","force":true}}`
			if err := conn.Write(r.Context(), websocket.MessageText, []byte(frame)); err != nil {
				return
			}
			if _, raw, err := conn.Read(r.Context()); err == nil {
				ackCh <- string(raw)
			}
		}))
		defer srv.Close()

		attemptCtx, cancelAttempt := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancelAttempt()
		conn, _, err := websocket.Dial(attemptCtx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer func() { _ = conn.CloseNow() }()

		intakeCtx, cancelIntake := context.WithCancel(attemptCtx)
		waitCtx, cancelWait := context.WithCancel(intakeCtx)
		defer cancelWait()
		cancelIntake()

		policy := daemonTestPolicy(4096)
		policy.HeartbeatIntervalMs = 50
		d := &Daemon{
			cfg: DaemonConfig{
				Runner: RunnerConfig{
					Policy: policy,
				},
			},
			stderr:   &syncBuffer{},
			hbNotify: make(chan struct{}, 1),
			inFlight: make(map[string]*inFlightAttempt),
		}
		d.draining.Store(true)

		received, drainFrame, err := d.pumpOfferConn(waitCtx, intakeCtx, attemptCtx, cancelWait, conn, newOfferIntakeQueue(4))
		if err != nil {
			t.Fatalf("pumpOfferConn err=%v; want nil", err)
		}
		if !received || drainFrame.Type != "drain" || !drainFrame.Force || drainFrame.Reason != "urgent maint" {
			t.Fatalf("received=%v drainFrame=%+v; want force drain frame", received, drainFrame)
		}
		if drainFrame.DrainDeadlineAt == nil || !drainFrame.DrainDeadlineAt.Equal(wantDeadline) {
			t.Fatalf("DrainDeadlineAt=%v; want %v", drainFrame.DrainDeadlineAt, wantDeadline)
		}
		select {
		case ack := <-ackCh:
			if !strings.Contains(ack, `"ack_type":"drain"`) {
				t.Fatalf("unexpected ack=%s", ack)
			}
		case <-time.After(time.Second):
			t.Fatal("expected drain frame ack after local intake cancellation")
		}
	})

	t.Run("exits_cleanly_without_pending_drain_frame", func(t *testing.T) {
		t.Parallel()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer func() { _ = conn.CloseNow() }()
			<-r.Context().Done()
		}))
		defer srv.Close()

		attemptCtx, cancelAttempt := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancelAttempt()
		conn, _, err := websocket.Dial(attemptCtx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer func() { _ = conn.CloseNow() }()

		intakeCtx, cancelIntake := context.WithCancel(attemptCtx)
		waitCtx, cancelWait := context.WithCancel(intakeCtx)
		defer cancelWait()
		cancelIntake()

		policy := daemonTestPolicy(4096)
		policy.HeartbeatIntervalMs = 25
		d := &Daemon{
			cfg: DaemonConfig{
				Runner: RunnerConfig{
					Policy: policy,
				},
			},
			stderr:   &syncBuffer{},
			hbNotify: make(chan struct{}, 1),
			inFlight: make(map[string]*inFlightAttempt),
		}
		d.draining.Store(true)

		received, drainFrame, err := d.pumpOfferConn(waitCtx, intakeCtx, attemptCtx, cancelWait, conn, newOfferIntakeQueue(4))
		if err != nil {
			t.Fatalf("pumpOfferConn err=%v; want nil", err)
		}
		if received || drainFrame.Type != "" {
			t.Fatalf("received=%v drainFrame=%+v; want empty clean shutdown", received, drainFrame)
		}
	})
}

func TestPumpOfferConnAppliesDrainAndCancelBeforeAck(t *testing.T) {
	t.Parallel()

	t.Run("drain_sets_draining_cancels_wait_and_clears_intake_before_ack", func(t *testing.T) {
		t.Parallel()
		attemptCtx, cancelAttempt := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancelAttempt()
		intakeCtx := attemptCtx
		waitCtx, cancelWait := context.WithCancel(intakeCtx)
		defer cancelWait()

		policy := daemonTestPolicy(4096)
		policy.HeartbeatIntervalMs = 50
		d := &Daemon{
			cfg:      DaemonConfig{Runner: RunnerConfig{Policy: policy}},
			stderr:   &syncBuffer{},
			hbNotify: make(chan struct{}, 1),
			inFlight: make(map[string]*inFlightAttempt),
		}
		intake := newOfferIntakeQueue(4)
		intake.enqueue("att_queued", nil)

		ackCheckErr := make(chan string, 1)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer func() { _ = conn.CloseNow() }()
			if err := conn.Write(r.Context(), websocket.MessageText, []byte(`{"type":"drain","sequence":1,"payload":{"reason":"operator_drain"}}`)); err != nil {
				return
			}
			_, raw, err := conn.Read(r.Context())
			if err != nil {
				ackCheckErr <- "failed reading drain ack: " + err.Error()
				return
			}
			if !strings.Contains(string(raw), `"ack_type":"drain"`) {
				ackCheckErr <- "unexpected ack: " + string(raw)
				return
			}
			if !d.draining.Load() {
				ackCheckErr <- "draining was false when drain ack was received"
				return
			}
			if waitCtx.Err() == nil {
				ackCheckErr <- "waitCtx was not cancelled when drain ack was received"
				return
			}
			if intake.remove("att_queued") {
				ackCheckErr <- "queued offer was not cleared before drain ack was received"
				return
			}
			ackCheckErr <- ""
		}))
		defer srv.Close()

		conn, _, err := websocket.Dial(attemptCtx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer func() { _ = conn.CloseNow() }()

		received, drainFrame, err := d.pumpOfferConn(waitCtx, intakeCtx, attemptCtx, cancelWait, conn, intake)
		if err != nil || !received || drainFrame.Type != "drain" {
			t.Fatalf("pumpOfferConn = (%v, %+v, %v), want drain frame with nil err", received, drainFrame, err)
		}
		if msg := <-ackCheckErr; msg != "" {
			t.Fatal(msg)
		}
	})

	t.Run("cancel_removes_queued_and_signals_in_flight_before_ack", func(t *testing.T) {
		t.Parallel()
		attemptCtx, cancelAttempt := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancelAttempt()
		intakeCtx := attemptCtx
		waitCtx, cancelWait := context.WithCancel(intakeCtx)
		defer cancelWait()

		policy := daemonTestPolicy(4096)
		policy.HeartbeatIntervalMs = 50
		d := &Daemon{
			cfg:      DaemonConfig{Runner: RunnerConfig{Policy: policy}},
			stderr:   &syncBuffer{},
			hbNotify: make(chan struct{}, 1),
			inFlight: make(map[string]*inFlightAttempt),
		}
		intake := newOfferIntakeQueue(4)
		intake.enqueue("att_queued", nil)
		inFlightCancelCh, ok := d.tryRegisterInFlight("att_running")
		if !ok {
			t.Fatal("failed to register in-flight attempt")
		}

		ackCheckErr := make(chan string, 1)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			conn, err := websocket.Accept(w, r, nil)
			if err != nil {
				return
			}
			defer func() { _ = conn.CloseNow() }()
			if err := conn.Write(r.Context(), websocket.MessageText, []byte(`{"type":"cancel","sequence":1,"payload":{"attempt_id":"att_queued"}}`)); err != nil {
				return
			}
			if _, _, err := conn.Read(r.Context()); err != nil {
				ackCheckErr <- "failed reading first cancel ack: " + err.Error()
				return
			}
			if intake.remove("att_queued") {
				ackCheckErr <- "queued attempt was still present when cancel ack was received"
				return
			}
			if err := conn.Write(r.Context(), websocket.MessageText, []byte(`{"type":"cancel","sequence":2,"payload":{"attempt_id":"att_running"}}`)); err != nil {
				return
			}
			if _, _, err := conn.Read(r.Context()); err != nil {
				ackCheckErr <- "failed reading second cancel ack: " + err.Error()
				return
			}
			select {
			case <-inFlightCancelCh:
			default:
				ackCheckErr <- "in-flight cancel channel was not closed when cancel ack was received"
				return
			}
			ackCheckErr <- ""
			_ = conn.Write(r.Context(), websocket.MessageText, []byte(`{"type":"drain","sequence":3,"payload":{"reason":"done"}}`))
			_, _, _ = conn.Read(r.Context())
		}))
		defer srv.Close()

		conn, _, err := websocket.Dial(attemptCtx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
		if err != nil {
			t.Fatalf("dial: %v", err)
		}
		defer func() { _ = conn.CloseNow() }()

		if _, _, err := d.pumpOfferConn(waitCtx, intakeCtx, attemptCtx, cancelWait, conn, intake); err != nil {
			t.Fatalf("pumpOfferConn err=%v; want nil", err)
		}
		if msg := <-ackCheckErr; msg != "" {
			t.Fatal(msg)
		}
	})
}

var _ domain.Clock = fixedTestClock{}
