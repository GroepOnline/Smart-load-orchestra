package nodeapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func seedActiveCancelledAttempt(t *testing.T, env *nodeTestEnv, poolID, sysID, jobID, attID string, deferRetry bool) {
	t.Helper()
	ctx := context.Background()
	nowMs := env.clock.Now().UnixMilli()
	attKey, err := redisstore.PoolAttemptKey(poolID, attID)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.Mu.Lock()
	env.fake.DB[attKey] = map[string]string{
		"state":     string(domain.AttemptRunning),
		"job":       jobID,
		"sys":       sysID,
		"fence":     "1",
		"lease_exp": fmt.Sprintf("%d", nowMs+60_000),
		"revision":  "1",
	}
	env.fake.Mu.Unlock()

	if _, err := env.store.ActivateAttemptCancellation(ctx, poolID, attID, jobID, redisstore.Pin{}); err != nil {
		t.Fatalf("ActivateAttemptCancellation: %v", err)
	}
	if deferRetry {
		if err := env.store.DeferCancellationAction(ctx, poolID, attID, nowMs+300_000, redisstore.Pin{}); err != nil {
			t.Fatalf("DeferCancellationAction: %v", err)
		}
	}
}

func markSystemDraining(t *testing.T, env *nodeTestEnv, sysID string) {
	t.Helper()
	ctx := context.Background()
	raw, rev, err := env.entities.Load(ctx, domain.KindSystem, sysID)
	if err != nil {
		t.Fatalf("get system %q: %v", sysID, err)
	}
	var sys domain.System
	if err := json.Unmarshal(raw, &sys); err != nil {
		t.Fatal(err)
	}
	sys.Status = domain.SystemDraining
	sys.Revision = rev + 1
	updated, err := json.Marshal(sys)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(ctx, domain.KindSystem, updated, rev); err != nil {
		t.Fatalf("save draining system %q: %v", sysID, err)
	}
}

func dialNodeChannelV2(t *testing.T, env *nodeTestEnv, srv *httptest.Server, sysID string) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ticket, err := env.svc.deps.Tickets.Issue(ctx, sysID, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/node/" + sysID + "/channel?protocol=2"
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		Subprotocols: []string{"ticket." + ticket.Token},
	})
	if err != nil {
		t.Fatalf("dial v2 channel: %v", err)
	}
	t.Cleanup(func() { _ = conn.CloseNow() })
	return conn
}

func readNodeFrameWithTimeout(t *testing.T, conn *websocket.Conn, timeout time.Duration) nodeFrame {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_, raw, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read node frame: %v", err)
	}
	var frame nodeFrame
	if err := json.Unmarshal(raw, &frame); err != nil {
		t.Fatalf("decode node frame: %v", err)
	}
	return frame
}

func assertNoNodeFrame(t *testing.T, conn *websocket.Conn, wait time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	if _, raw, err := conn.Read(ctx); err == nil {
		t.Fatalf("unexpected duplicate node frame: %s", string(raw))
	}
}

func TestNodeChannelReconcilesDrainAndCancelAfterQueueOverflow(t *testing.T) {
	env := newNodeTestEnv(t)
	env.svc.deps.Push = nil
	env.svc.deps.Tickets = &syncNodeTickets{}
	env.svc.cfg.ChannelPollInterval = 10 * time.Second

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	hub := newNodeChannelHub(nil)
	defer func() { _ = hub.Close() }()
	tr := &transport{svc: env.svc, hub: hub}

	// Simulate an already-connected v2 subscriber whose bounded 64-item queue
	// overflows while system drain and a deferred active cancel are persisted.
	sub := hub.Subscribe(poolID, sysID)
	defer sub.Close()

	markSystemDraining(t, env, sysID)
	seedActiveCancelledAttempt(t, env, poolID, sysID, "job_ovf", "att_ovf_1", true)

	// Force >64 signals into sub.ch so nodeChannelHub replaces dropped entries
	// with nodeConnSignal{overflow: true}.
	for range nodeConnSignalQueueSize + 5 {
		hub.deliver(poolID, redisstore.NodePushSignal{Type: "offer", PoolID: poolID, SystemID: sysID})
	}

	overflowSeen := false
	for !overflowSeen {
		select {
		case sig := <-sub.Signals():
			if sig.overflow {
				overflowSeen = true
			}
		default:
			t.Fatal("expected overflow marker in hub subscriber queue")
		}
	}

	// Verify handleNodeSignal on overflow delivers both drain and deferred cancel,
	// and deduplicates them on a subsequent overflow reconcile pass.
	serverConnCh := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		serverConnCh <- conn
		<-r.Context().Done()
	}))
	defer srv.Close()

	clientCtx, cancelClient := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelClient()
	clientConn, _, err := websocket.Dial(clientCtx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = clientConn.CloseNow() }()
	serverConn := <-serverConnCh
	defer func() { _ = serverConn.CloseNow() }()

	state := newNodeChannelState(poolID, true)
	if err := tr.handleNodeSignal(clientCtx, serverConn, sysID, state, time.Second, nodeConnSignal{overflow: true}); err != nil {
		t.Fatalf("handleNodeSignal(overflow): %v", err)
	}

	f1 := readNodeFrameWithTimeout(t, clientConn, 2*time.Second)
	f2 := readNodeFrameWithTimeout(t, clientConn, 2*time.Second)
	types := map[string]nodeFrame{f1.Type: f1, f2.Type: f2}
	if _, ok := types["drain"]; !ok {
		t.Fatalf("missing drain frame after overflow reconcile: got %+v, %+v", f1, f2)
	}
	cancelFrame, ok := types["cancel"]
	if !ok || cancelFrame.Payload["attempt_id"] != "att_ovf_1" || cancelFrame.Payload["job_id"] != "job_ovf" {
		t.Fatalf("missing or wrong cancel frame after overflow reconcile: got %+v, %+v", f1, f2)
	}

	// Second overflow reconcile pass must not re-send already-delivered drain or cancel.
	if err := tr.handleNodeSignal(clientCtx, serverConn, sysID, state, time.Second, nodeConnSignal{overflow: true}); err != nil {
		t.Fatalf("second handleNodeSignal(overflow): %v", err)
	}
	assertNoNodeFrame(t, clientConn, 150*time.Millisecond)
}

func TestNodeChannelReconcilesDrainAndCancelAfterPubSubDisconnect(t *testing.T) {
	env := newNodeTestEnv(t)
	push := &scriptedPushSubscriber{
		firstSub:   newScriptedPushSub(),
		renewedSub: newScriptedPushSub(),
		firstReady: make(chan struct{}),
		outageHit:  make(chan struct{}),
		allowRenew: make(chan struct{}),
	}
	env.svc.deps.Push = nil
	env.svc.deps.Tickets = &syncNodeTickets{}
	env.svc.cfg.ChannelPollInterval = 10 * time.Second

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	hub := newNodeChannelHub(push)
	defer func() { _ = hub.Close() }()
	tr := &transport{svc: env.svc, hub: hub}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tr.OpenNodeChannel(w, r, sysID)
	}))
	defer srv.Close()

	conn := dialNodeChannelV2(t, env, srv, sysID)
	select {
	case <-push.firstReady:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial Pub/Sub subscription")
	}

	// Simulate Pub/Sub disconnect; while disconnected, drain system and cancel an active attempt.
	push.firstSub.errCh <- fmt.Errorf("valkey pubsub disconnect")
	select {
	case <-push.outageHit:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for reconnect outage attempt")
	}

	markSystemDraining(t, env, sysID)
	seedActiveCancelledAttempt(t, env, poolID, sysID, "job_reconn", "att_reconn_1", false)

	// Allow Pub/Sub to reconnect; hub broadcasts reconcile which must deliver drain + cancel.
	close(push.allowRenew)

	f1 := readNodeFrameWithTimeout(t, conn, 3*time.Second)
	f2 := readNodeFrameWithTimeout(t, conn, 3*time.Second)
	types := map[string]nodeFrame{f1.Type: f1, f2.Type: f2}
	if _, ok := types["drain"]; !ok {
		t.Fatalf("missing drain frame after Pub/Sub reconnect: got %+v, %+v", f1, f2)
	}
	cancelFrame, ok := types["cancel"]
	if !ok || cancelFrame.Payload["attempt_id"] != "att_reconn_1" {
		t.Fatalf("missing cancel frame after Pub/Sub reconnect: got %+v, %+v", f1, f2)
	}

	// A subsequent reconcile signal must not flood duplicate drain or cancel frames.
	reconcilePayload, err := redisstore.EncodeNodePushSignal(redisstore.NodePushSignal{
		Type:   "reconcile",
		PoolID: poolID,
	})
	if err != nil {
		t.Fatal(err)
	}
	push.renewedSub.ch <- redisstore.PushMessage{Payload: reconcilePayload}
	assertNoNodeFrame(t, conn, 150*time.Millisecond)
}

func TestNodeChannelInitialConnectReconcilesActiveCancel(t *testing.T) {
	env := newNodeTestEnv(t)
	env.svc.deps.Push = redisstore.NewMemoryPushFabric(16)
	env.svc.deps.Tickets = &syncNodeTickets{}
	env.svc.cfg.ChannelPollInterval = 10 * time.Second

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	seedActiveCancelledAttempt(t, env, poolID, sysID, "job_init", "att_init_cancel", false)

	h := testHandler(t, env, sysID)
	srv := httptest.NewServer(h)
	defer srv.Close()

	conn := dialNodeChannelV2(t, env, srv, sysID)
	frame := readNodeFrameWithTimeout(t, conn, 2*time.Second)
	if frame.Type != "cancel" || frame.Payload["attempt_id"] != "att_init_cancel" || frame.Payload["job_id"] != "job_init" {
		t.Fatalf("initial connect frame = %+v, want cancel for att_init_cancel", frame)
	}
}

func TestActiveCancelObligationsPaginatesPastOtherSystems(t *testing.T) {
	env := newNodeTestEnv(t)
	env.svc.cfg.ChannelPageLimit = 2
	env.svc.cfg.ReaperBatchSize = 2

	poolID, sysTarget := env.createSystem(t, domain.SystemOnline)
	otherSys := "sys_other_prefix"
	for i := range 3 {
		seedActiveCancelledAttempt(t, env, poolID, otherSys, fmt.Sprintf("job_other_%d", i), fmt.Sprintf("att_other_%d", i), false)
	}
	seedActiveCancelledAttempt(t, env, poolID, sysTarget, "job_target", "att_target_after_prefix", false)

	items, _, truncated, err := activeCancelObligations(t.Context(), env.svc, poolID, sysTarget, nil)
	if err != nil {
		t.Fatalf("activeCancelObligations: %v", err)
	}
	if truncated {
		t.Fatalf("truncated = true, want false")
	}
	if len(items) != 1 || items[0].AttemptID != "att_target_after_prefix" || items[0].JobID != "job_target" {
		t.Fatalf("items = %+v, want single att_target_after_prefix", items)
	}
}

func TestActiveCancelObligationsDoesNotSkipOnConcurrentRemovals(t *testing.T) {
	env := newNodeTestEnv(t)
	env.svc.cfg.ChannelPageLimit = 2
	env.svc.cfg.ReaperBatchSize = 2

	poolID, sysTarget := env.createSystem(t, domain.SystemOnline)
	otherSys := "sys_other_prefix"
	seedActiveCancelledAttempt(t, env, poolID, otherSys, "job_other_0", "att_other_0", false)
	seedActiveCancelledAttempt(t, env, poolID, otherSys, "job_other_1", "att_other_1", false)
	seedActiveCancelledAttempt(t, env, poolID, sysTarget, "job_target", "att_target_mid", false)
	seedActiveCancelledAttempt(t, env, poolID, otherSys, "job_other_2", "att_other_2", false)

	cancelKey, err := redisstore.PoolCancelActionsKey(poolID)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate a concurrent removal of an earlier entry from the cancel ZSET
	// while the first HMGET batch is in flight. Offset-based ZRANGEBYSCORE paging
	// would shift att_target_mid left and skip it on the next page.
	removed := false
	env.fake.Mu.Lock()
	env.fake.OnCommand = func(args []string) {
		if !removed && len(args) > 0 && strings.EqualFold(args[0], "HMGET") {
			removed = true
			delete(env.fake.ZSet(cancelKey), "att_other_0")
		}
	}
	env.fake.Mu.Unlock()

	items, _, truncated, err := activeCancelObligations(t.Context(), env.svc, poolID, sysTarget, nil)
	if err != nil {
		t.Fatalf("activeCancelObligations: %v", err)
	}
	if truncated {
		t.Fatalf("truncated = true, want false")
	}
	if len(items) != 1 || items[0].AttemptID != "att_target_mid" || items[0].JobID != "job_target" {
		t.Fatalf("items = %+v, want single att_target_mid", items)
	}
}

func TestReconcileActiveCancelsDeliversBatchesBeyondLimit(t *testing.T) {
	env := newNodeTestEnv(t)
	env.svc.cfg.ChannelPageLimit = 2
	env.svc.cfg.ReaperBatchSize = 2

	poolID, sysTarget := env.createSystem(t, domain.SystemOnline)
	wantIDs := []string{"att_batch_0", "att_batch_1", "att_batch_2", "att_batch_3", "att_batch_4"}
	for i, attID := range wantIDs {
		seedActiveCancelledAttempt(t, env, poolID, sysTarget, fmt.Sprintf("job_batch_%d", i), attID, false)
	}

	serverConnCh := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		serverConnCh <- conn
		<-r.Context().Done()
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	clientConn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = clientConn.CloseNow() }()
	serverConn := <-serverConnCh
	defer func() { _ = serverConn.CloseNow() }()

	state := newNodeChannelState(poolID, true)
	seen := make(map[string]int, len(wantIDs))
	// Three passes with limit=2 must deliver all 5 non-terminal cancellations
	// without starving later entries behind earlier already-sent ones.
	for _, wantBatch := range []int{2, 2, 1} {
		if err := reconcileActiveCancels(ctx, serverConn, env.svc, sysTarget, state, time.Second); err != nil {
			t.Fatalf("reconcileActiveCancels: %v", err)
		}
		for range wantBatch {
			frame := readNodeFrameWithTimeout(t, clientConn, 2*time.Second)
			if frame.Type != "cancel" {
				t.Fatalf("frame type = %q, want cancel", frame.Type)
			}
			id, _ := frame.Payload["attempt_id"].(string)
			seen[id]++
		}
	}
	for _, attID := range wantIDs {
		if seen[attID] != 1 {
			t.Fatalf("attempt %s delivered %d times, want 1 (seen=%v)", attID, seen[attID], seen)
		}
	}

	// Fourth pass must emit no duplicate cancel frames.
	if err := reconcileActiveCancels(ctx, serverConn, env.svc, sysTarget, state, time.Second); err != nil {
		t.Fatalf("fourth reconcileActiveCancels: %v", err)
	}
	assertNoNodeFrame(t, clientConn, 150*time.Millisecond)
}

func TestNodeChannelForwardsDrainDeadlineAndForce(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)

	wantDeadline := time.Date(2026, 6, 1, 12, 30, 0, 0, time.UTC)
	wantDeadlineStr := wantDeadline.Format(time.RFC3339Nano)
	raw, rev, err := env.entities.Load(t.Context(), domain.KindSystem, sysID)
	if err != nil {
		t.Fatalf("load system: %v", err)
	}
	var sys domain.System
	if err := json.Unmarshal(raw, &sys); err != nil {
		t.Fatal(err)
	}
	sys.Status = domain.SystemDraining
	sys.MaintenanceReason = new("scheduled node replacement")
	sys.DrainDeadlineAt = &wantDeadline
	sys.DrainForce = new(true)
	sys.Revision = rev + 1
	updated, err := json.Marshal(sys)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(t.Context(), domain.KindSystem, updated, rev); err != nil {
		t.Fatalf("save system: %v", err)
	}

	serverConnCh := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		serverConnCh <- conn
		<-r.Context().Done()
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	clientConn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = clientConn.CloseNow() }()
	serverConn := <-serverConnCh
	defer func() { _ = serverConn.CloseNow() }()

	// 1. Reconcile path reads persisted drain metadata from System entity.
	state := newNodeChannelState(poolID, true)
	if err := reconcileDrainState(ctx, serverConn, env.svc, sysID, state, time.Second); err != nil {
		t.Fatalf("reconcileDrainState: %v", err)
	}
	frame := readNodeFrameWithTimeout(t, clientConn, 2*time.Second)
	if frame.Type != "drain" || frame.Payload["reason"] != "scheduled node replacement" ||
		frame.Payload["drain_deadline_at"] != wantDeadlineStr || frame.Payload["force"] != true {
		t.Fatalf("reconcile drain frame = %+v; want reason/deadline/force", frame)
	}

	// 2. Push-signal path forwards metadata from NodePushSignal.
	pushState := newNodeChannelState(poolID, true)
	tr := &transport{svc: env.svc}
	if err := tr.handleNodeSignal(ctx, serverConn, sysID, pushState, time.Second, nodeConnSignal{
		signal: redisstore.NodePushSignal{
			Type:            "drain",
			PoolID:          poolID,
			SystemID:        sysID,
			Reason:          "push drain",
			DrainDeadlineAt: wantDeadlineStr,
			DrainForce:      new(true),
		},
	}); err != nil {
		t.Fatalf("handleNodeSignal: %v", err)
	}
	pushFrame := readNodeFrameWithTimeout(t, clientConn, 2*time.Second)
	if pushFrame.Type != "drain" || pushFrame.Payload["reason"] != "push drain" ||
		pushFrame.Payload["drain_deadline_at"] != wantDeadlineStr || pushFrame.Payload["force"] != true {
		t.Fatalf("push drain frame = %+v; want reason/deadline/force", pushFrame)
	}
}

func TestNodeChannelResendsDrainFrameWhenOptionsChange(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)

	saveDrain := func(reason *string, deadline *time.Time, force *bool) {
		t.Helper()
		raw, rev, err := env.entities.Load(t.Context(), domain.KindSystem, sysID)
		if err != nil {
			t.Fatalf("load system: %v", err)
		}
		var sys domain.System
		if err := json.Unmarshal(raw, &sys); err != nil {
			t.Fatal(err)
		}
		sys.Status = domain.SystemDraining
		sys.MaintenanceReason = reason
		sys.DrainDeadlineAt = deadline
		sys.DrainForce = force
		sys.Revision = rev + 1
		updated, err := json.Marshal(sys)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := env.entities.Save(t.Context(), domain.KindSystem, updated, rev); err != nil {
			t.Fatalf("save system: %v", err)
		}
	}

	serverConnCh := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		serverConnCh <- conn
		<-r.Context().Done()
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	clientConn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = clientConn.CloseNow() }()
	serverConn := <-serverConnCh
	defer func() { _ = serverConn.CloseNow() }()

	t1 := time.Date(2026, 6, 1, 12, 30, 0, 0, time.UTC)
	t2 := time.Date(2026, 6, 1, 12, 35, 0, 0, time.UTC)
	state := newNodeChannelState(poolID, true)

	// 1. Initial drain frame sent.
	saveDrain(new("initial drain"), &t1, new(false))
	if err := reconcileDrainState(ctx, serverConn, env.svc, sysID, state, time.Second); err != nil {
		t.Fatalf("initial reconcileDrainState: %v", err)
	}
	f1 := readNodeFrameWithTimeout(t, clientConn, 2*time.Second)
	if f1.Type != "drain" || f1.Payload["reason"] != "initial drain" ||
		f1.Payload["drain_deadline_at"] != t1.Format(time.RFC3339Nano) || f1.Payload["force"] != false {
		t.Fatalf("first drain frame = %+v", f1)
	}

	// 2. Identical options are deduplicated without advancing the frame sequence.
	seqAfterFirst := state.sequence
	if err := reconcileDrainState(ctx, serverConn, env.svc, sysID, state, time.Second); err != nil {
		t.Fatalf("duplicate reconcileDrainState: %v", err)
	}
	if state.sequence != seqAfterFirst {
		t.Fatalf("sequence advanced on identical drain options: got %d, want %d", state.sequence, seqAfterFirst)
	}

	// 3. Updated deadline/force/reason while staying draining resends the drain frame.
	saveDrain(new("escalated drain"), &t2, new(true))
	if err := reconcileDrainState(ctx, serverConn, env.svc, sysID, state, time.Second); err != nil {
		t.Fatalf("updated reconcileDrainState: %v", err)
	}
	f2 := readNodeFrameWithTimeout(t, clientConn, 2*time.Second)
	if f2.Type != "drain" || f2.Payload["reason"] != "escalated drain" ||
		f2.Payload["drain_deadline_at"] != t2.Format(time.RFC3339Nano) || f2.Payload["force"] != true {
		t.Fatalf("updated drain frame = %+v", f2)
	}

	// 4. Clearing optional drain fields while staying draining resends default drain frame.
	saveDrain(nil, nil, nil)
	if err := reconcileDrainState(ctx, serverConn, env.svc, sysID, state, time.Second); err != nil {
		t.Fatalf("cleared reconcileDrainState: %v", err)
	}
	f3 := readNodeFrameWithTimeout(t, clientConn, 2*time.Second)
	if f3.Type != "drain" || f3.Payload["reason"] != "system_draining" ||
		f3.Payload["drain_deadline_at"] != nil || f3.Payload["force"] != nil {
		t.Fatalf("cleared drain frame = %+v", f3)
	}
	assertNoNodeFrame(t, clientConn, 100*time.Millisecond)
}
