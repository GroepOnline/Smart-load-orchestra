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

func TestEnforceDrainDeadlineForceAndExpiryEvictInFlight(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	newDaemonWithAttempt := func(t *testing.T) (*Daemon, inFlightSignals) {
		t.Helper()
		d := &Daemon{
			cfg:      DaemonConfig{Clock: fixedTestClock{now: now}},
			inFlight: make(map[string]*inFlightAttempt),
		}
		sigs, ok := d.tryRegisterInFlight("att_1")
		if !ok {
			t.Fatal("failed to register in-flight attempt")
		}
		return d, sigs
	}

	t.Run("force_evicts_immediately_without_user_cancel", func(t *testing.T) {
		t.Parallel()
		d, sigs := newDaemonWithAttempt(t)
		ctrl := newDrainController(context.Background(), d.cfg.Clock, &d.daemonInFlight)
		defer ctrl.Stop()
		ctrl.Apply(NodeFrame{Type: "drain", Force: true})
		select {
		case <-sigs.evictCh:
		default:
			t.Fatal("expected force drain to evict in-flight attempt immediately")
		}
		select {
		case <-sigs.cancelCh:
			t.Fatal("force drain must not signal user cancellation")
		default:
		}
	})

	t.Run("expired_deadline_evicts_immediately", func(t *testing.T) {
		t.Parallel()
		d, sigs := newDaemonWithAttempt(t)
		expired := now.Add(-time.Second)
		ctrl := newDrainController(context.Background(), d.cfg.Clock, &d.daemonInFlight)
		defer ctrl.Stop()
		ctrl.Apply(NodeFrame{Type: "drain", DrainDeadlineAt: &expired})
		select {
		case <-sigs.evictCh:
		default:
			t.Fatal("expected expired drain deadline to evict in-flight attempt immediately")
		}
	})

	t.Run("future_deadline_evicts_on_expiry", func(t *testing.T) {
		t.Parallel()
		d, sigs := newDaemonWithAttempt(t)
		soon := now.Add(25 * time.Millisecond)
		ctrl := newDrainController(context.Background(), d.cfg.Clock, &d.daemonInFlight)
		defer ctrl.Stop()
		ctrl.Apply(NodeFrame{Type: "drain", DrainDeadlineAt: &soon})
		select {
		case <-sigs.evictCh:
		case <-time.After(time.Second):
			t.Fatal("expected future drain deadline to evict in-flight attempt upon expiry")
		}
	})

	t.Run("plain_drain_does_not_evict_in_flight", func(t *testing.T) {
		t.Parallel()
		d, sigs := newDaemonWithAttempt(t)
		ctrl := newDrainController(context.Background(), d.cfg.Clock, &d.daemonInFlight)
		defer ctrl.Stop()
		ctrl.Apply(NodeFrame{Type: "drain"})
		select {
		case <-sigs.evictCh:
			t.Fatal("plain drain without force or deadline must not evict in-flight attempts")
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
				Clock: fixedTestClock{now: wantDeadline.Add(-time.Minute)},
				Runner: RunnerConfig{
					Policy: policy,
				},
			},
			stderr:   &syncBuffer{},
			hbNotify: make(chan struct{}, 1),
			inFlight: make(map[string]*inFlightAttempt),
		}
		d.draining.Store(true)
		sigs, ok := d.tryRegisterInFlight("att_pending_drain")
		if !ok {
			t.Fatal("failed to register in-flight attempt")
		}
		drainCtrl := newDrainController(attemptCtx, d.cfg.Clock, &d.daemonInFlight)
		defer drainCtrl.Stop()

		received, err := d.pumpOfferConn(waitCtx, waitCtx, intakeCtx, attemptCtx, cancelWait, conn, newOfferIntakeQueue(4), drainCtrl)
		if err != nil {
			t.Fatalf("pumpOfferConn err=%v; want nil", err)
		}
		if !received {
			t.Fatalf("received=%v; want true for force drain frame", received)
		}
		select {
		case <-sigs.evictCh:
		default:
			t.Fatal("expected pending force drain frame to evict in-flight attempt")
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

		received, err := d.pumpOfferConn(waitCtx, waitCtx, intakeCtx, attemptCtx, cancelWait, conn, newOfferIntakeQueue(4), nil)
		if err != nil {
			t.Fatalf("pumpOfferConn err=%v; want nil", err)
		}
		if received {
			t.Fatalf("received=%v; want false for empty clean shutdown", received)
		}
	})
}

var _ domain.Clock = fixedTestClock{}
