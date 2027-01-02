package nodeapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/wsticket"
)

type syncNodeTickets struct {
	mu    sync.Mutex
	next  atomic.Int64
	items map[string]wsticket.Record
}

func (m *syncNodeTickets) Issue(_ context.Context, subject string, ttl time.Duration) (wsticket.Record, error) {
	id := m.next.Add(1)
	tok := fmt.Sprintf("node-ticket-%d", id)
	rec := wsticket.Record{
		Token:     tok,
		Subject:   subject,
		ExpiresAt: time.UnixMilli(1700000000000).UTC().Add(ttl),
	}
	m.mu.Lock()
	if m.items == nil {
		m.items = make(map[string]wsticket.Record)
	}
	m.items[tok] = rec
	m.mu.Unlock()
	return rec, nil
}

func (m *syncNodeTickets) Consume(_ context.Context, token string) (wsticket.Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.items[token]
	if !ok {
		return wsticket.Record{}, wsticket.ErrNotFound
	}
	delete(m.items, token)
	return rec, nil
}

func TestNodeChannelHubMultiplexes100ConcurrentWebSocketsToOneSubscription(t *testing.T) {
	env := newNodeTestEnv(t)
	push := redisstore.NewMemoryPushFabric(128)
	env.svc.deps.Push = push
	env.svc.deps.Tickets = &syncNodeTickets{}
	env.svc.cfg.ChannelPollInterval = 10 * time.Second

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)
	srv := httptest.NewServer(h)
	defer srv.Close()

	wsBase := "ws" + strings.TrimPrefix(srv.URL, "http")
	const numConns = 100
	conns := make([]*websocket.Conn, 0, numConns)
	defer func() {
		for _, c := range conns {
			_ = c.CloseNow()
		}
	}()

	var wg sync.WaitGroup
	var mu sync.Mutex
	errCh := make(chan error, numConns)
	for range numConns {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			ticket, err := env.svc.deps.Tickets.Issue(ctx, sysID, time.Minute)
			if err != nil {
				errCh <- err
				return
			}
			conn, _, err := websocket.Dial(ctx, wsBase+"/v1/node/"+sysID+"/channel?protocol=2", &websocket.DialOptions{
				Subprotocols: []string{"ticket." + ticket.Token},
			})
			if err != nil {
				errCh <- err
				return
			}
			mu.Lock()
			conns = append(conns, conn)
			mu.Unlock()
		})
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("dial concurrent websocket: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for push.ActiveSubscriptions() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := push.ActiveSubscriptions(); got != 1 {
		t.Fatalf("ActiveSubscriptions across %d WebSockets in pool %s = %d, want 1", numConns, poolID, got)
	}

	// Publish a single drain signal on the pool channel and verify connections receive it.
	poolCh, err := redisstore.PoolNotifyChannel(poolID)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := redisstore.EncodeNodePushSignal(redisstore.NodePushSignal{
		Type:     "drain",
		PoolID:   poolID,
		SystemID: sysID,
		Reason:   "operator_drain",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Publish(context.Background(), poolCh, payload); err != nil {
		t.Fatal(err)
	}

	readCtx, cancelRead := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelRead()
	for i := range 5 {
		_, raw, err := conns[i].Read(readCtx)
		if err != nil {
			t.Fatalf("conn[%d] read drain frame: %v", i, err)
		}
		var frame nodeFrame
		if err := json.Unmarshal(raw, &frame); err != nil {
			t.Fatalf("decode frame: %v", err)
		}
		if frame.Type != "drain" || frame.Sequence < 0 {
			t.Fatalf("conn[%d] frame = %+v, want drain with non-negative sequence", i, frame)
		}
	}
}

func TestNodeChannelProtocolNegotiationV2AndLegacyV1(t *testing.T) {
	env := newNodeTestEnv(t)
	push := redisstore.NewMemoryPushFabric(32)
	env.svc.deps.Push = push
	env.svc.deps.Tickets = &syncNodeTickets{}
	env.svc.cfg.ChannelPollInterval = 10 * time.Second

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	authenticator := auth.AuthenticatorFunc(func(_ context.Context, _ *http.Request, _ string) (*auth.Principal, error) {
		return &auth.Principal{Subject: sysID, Method: auth.MethodNodeJWT}, nil
	})
	h, err := NewHandler(env.svc, authenticator)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	wsBase := "ws" + strings.TrimPrefix(srv.URL, "http")

	dial := func(query string) *websocket.Conn {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		ticket, err := env.svc.deps.Tickets.Issue(ctx, sysID, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		conn, _, err := websocket.Dial(ctx, wsBase+"/v1/node/"+sysID+"/channel"+query, &websocket.DialOptions{
			Subprotocols: []string{"ticket." + ticket.Token},
		})
		if err != nil {
			t.Fatal(err)
		}
		return conn
	}

	v2Conn := dial("?protocol=2")
	defer func() { _ = v2Conn.CloseNow() }()
	v1Conn := dial("")
	defer func() { _ = v1Conn.CloseNow() }()

	deadline := time.Now().Add(2 * time.Second)
	for push.ActiveSubscriptions() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	poolCh, err := redisstore.PoolNotifyChannel(poolID)
	if err != nil {
		t.Fatal(err)
	}
	cancelPayload, err := redisstore.EncodeNodePushSignal(redisstore.NodePushSignal{
		Type:      "cancel",
		PoolID:    poolID,
		SystemID:  sysID,
		AttemptID: "att_cancel_1",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := push.Publish(context.Background(), poolCh, cancelPayload); err != nil {
		t.Fatal(err)
	}

	// Protocol v2 client receives cancel frame and can send ack cleanly.
	readCtx, cancelRead := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelRead()
	_, raw, err := v2Conn.Read(readCtx)
	if err != nil {
		t.Fatalf("v2 read cancel frame: %v", err)
	}
	var frame nodeFrame
	if err := json.Unmarshal(raw, &frame); err != nil {
		t.Fatal(err)
	}
	if frame.Type != "cancel" || frame.Payload["attempt_id"] != "att_cancel_1" {
		t.Fatalf("v2 frame = %+v, want cancel for att_cancel_1", frame)
	}
	ackRaw, _ := json.Marshal(map[string]any{"type": "ack", "sequence": frame.Sequence, "payload": map[string]any{"ack_type": "cancel"}})
	if err := v2Conn.Write(readCtx, websocket.MessageText, ackRaw); err != nil {
		t.Fatalf("v2 write ack: %v", err)
	}

	// Legacy v1 client must NOT receive cancel frames.
	v1Ctx, cancelV1 := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancelV1()
	if _, unexpected, err := v1Conn.Read(v1Ctx); err == nil {
		t.Fatalf("legacy v1 client unexpectedly received control frame: %s", string(unexpected))
	}
}

type scriptedPushSub struct {
	ch     chan redisstore.PushMessage
	errCh  chan error
	closed atomic.Bool
}

func newScriptedPushSub() *scriptedPushSub {
	return &scriptedPushSub{
		ch:    make(chan redisstore.PushMessage, 8),
		errCh: make(chan error, 1),
	}
}

func (s *scriptedPushSub) Channel() <-chan redisstore.PushMessage { return s.ch }
func (s *scriptedPushSub) Err() <-chan error                      { return s.errCh }
func (s *scriptedPushSub) Close() error {
	if s.closed.CompareAndSwap(false, true) {
		close(s.ch)
	}
	return nil
}

type scriptedPushSubscriber struct {
	mu           sync.Mutex
	attempts     int
	firstSub     *scriptedPushSub
	renewedSub   *scriptedPushSub
	firstReady   chan struct{}
	outageHit    chan struct{}
	allowRenew   chan struct{}
	renewActive  atomic.Bool
	outageUpdate atomic.Bool
}

func (p *scriptedPushSubscriber) Subscribe(ctx context.Context, _ ...string) (redisstore.PushSubscription, error) {
	p.mu.Lock()
	p.attempts++
	attempt := p.attempts
	p.mu.Unlock()

	switch attempt {
	case 1:
		close(p.firstReady)
		return p.firstSub, nil
	case 2:
		close(p.outageHit)
		select {
		case <-p.allowRenew:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("valkey pubsub outage")
	default:
		p.renewActive.Store(true)
		return p.renewedSub, nil
	}
}

func TestNodeChannelHubDeliversReconcileAfterRenewedSubscriptionIsActive(t *testing.T) {
	t.Parallel()

	push := &scriptedPushSubscriber{
		firstSub:   newScriptedPushSub(),
		renewedSub: newScriptedPushSub(),
		firstReady: make(chan struct{}),
		outageHit:  make(chan struct{}),
		allowRenew: make(chan struct{}),
	}
	hub := newNodeChannelHub(push)
	defer func() { _ = hub.Close() }()

	sub := hub.Subscribe("pool_reconcile", "sys_1")
	defer sub.Close()

	select {
	case <-push.firstReady:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial subscription")
	}

	// Simulate Pub/Sub disconnect on the first subscription.
	push.firstSub.errCh <- fmt.Errorf("pubsub disconnect")

	// Wait until the hub enters the reconnect/outage window.
	select {
	case <-push.outageHit:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for reconnect outage attempt")
	}

	// Inject an update during the disconnect/backoff window and verify no
	// premature reconcile signal was delivered before re-subscribe succeeds.
	push.outageUpdate.Store(true)
	select {
	case sig := <-sub.Signals():
		t.Fatalf("received premature signal during outage/backoff before re-subscribe: %+v", sig)
	case <-time.After(50 * time.Millisecond):
	}
	if push.renewActive.Load() {
		t.Fatal("renewed subscription should not be active yet")
	}

	// Release outage so the next Subscribe succeeds and activates renewedSub.
	close(push.allowRenew)

	select {
	case sig := <-sub.Signals():
		if sig.overflow || sig.signal.Type != "reconcile" || sig.signal.PoolID != "pool_reconcile" {
			t.Fatalf("post-reconnect signal = %+v, want reconcile for pool_reconcile", sig)
		}
		if !push.renewActive.Load() {
			t.Fatal("reconcile delivered before renewed subscription became active")
		}
		if !push.outageUpdate.Load() {
			t.Fatal("expected outage update to precede reconcile")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for post-reconnect reconcile signal")
	}

	// Confirm live signals on the renewed subscription flow immediately afterward.
	payload, err := redisstore.EncodeNodePushSignal(redisstore.NodePushSignal{
		Type:     "offer",
		PoolID:   "pool_reconcile",
		SystemID: "sys_1",
	})
	if err != nil {
		t.Fatal(err)
	}
	push.renewedSub.ch <- redisstore.PushMessage{Payload: payload}
	select {
	case sig := <-sub.Signals():
		if sig.overflow || sig.signal.Type != "offer" {
			t.Fatalf("live signal after reconnect = %+v, want offer", sig)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for live signal on renewed subscription")
	}
}
