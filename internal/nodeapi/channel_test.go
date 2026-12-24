package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func issueTestChannelTicket(t *testing.T, h http.Handler, sysID, idemKey string) string {
	t.Helper()
	rec := doJSON(t, h, "POST", "/v1/node/"+sysID+"/ws-ticket", nil, map[string]string{"Idempotency-Key": idemKey})
	if rec.Code != http.StatusOK {
		t.Fatalf("ticket status=%d body=%s", rec.Code, rec.Body.String())
	}
	var ticketResp struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &ticketResp); err != nil {
		t.Fatal(err)
	}
	return ticketResp.Ticket
}

func dialTestNodeChannelWithTicket(t *testing.T, h http.Handler, sysID, ticket string) (*httptest.Server, *websocket.Conn) {
	t.Helper()
	srv := httptest.NewServer(h)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/node/" + sysID + "/channel"
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		Subprotocols: []string{"ticket." + ticket},
	})
	if err != nil {
		srv.Close()
		t.Fatalf("dial channel: %v", err)
	}
	return srv, conn
}

func updateTestSystemEntity(t *testing.T, env *nodeTestEnv, sysID string, edit func(*domain.System)) {
	t.Helper()
	raw, rev, err := env.entities.Load(context.Background(), domain.KindSystem, sysID)
	if err != nil {
		t.Fatal(err)
	}
	var sys domain.System
	if err := json.Unmarshal(raw, &sys); err != nil {
		t.Fatal(err)
	}
	edit(&sys)
	sys.Revision = rev + 1
	nextRaw, err := json.Marshal(sys)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := env.entities.Save(context.Background(), domain.KindSystem, nextRaw, rev); err != nil {
		t.Fatal(err)
	}
}

func TestResolveSystemPoolRejectsDecommissionedSystem(t *testing.T) {
	env := newNodeTestEnv(t)
	_, sysID := env.createSystem(t, domain.SystemDecommissioned)

	if _, err := env.svc.ResolveSystemPool(context.Background(), sysID); !errors.Is(err, ErrSystemDecommissioned) {
		t.Fatalf("ResolveSystemPool(decommissioned) err=%v, want %v", err, ErrSystemDecommissioned)
	}
}

func TestOpenNodeChannelClosesOnInitialDecommissionedSystem(t *testing.T) {
	env := newNodeTestEnv(t)
	_, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)

	ticket := issueTestChannelTicket(t, h, sysID, "ws-init-decomm")
	updateTestSystemEntity(t, env, sysID, func(sys *domain.System) {
		sys.Status = domain.SystemDecommissioned
	})

	srv, conn := dialTestNodeChannelWithTicket(t, h, sysID, ticket)
	defer srv.Close()
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _, err := conn.Read(ctx)
	if err == nil {
		t.Fatal("expected WebSocket close for decommissioned system")
	}
	if got := websocket.CloseStatus(err); got != websocket.StatusGoingAway {
		t.Fatalf("close status=%v (err=%v), want %v", got, err, websocket.StatusGoingAway)
	}
}

func armInitialChannelPollSignal(t *testing.T, env *nodeTestEnv, poolID, sysID string) <-chan struct{} {
	t.Helper()
	offersKey, err := redisstore.PoolSystemOffersKey(poolID, sysID)
	if err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{})
	var once sync.Once
	env.fake.mu.Lock()
	env.fake.onCommand = func(args []string) {
		if len(args) >= 2 && (strings.EqualFold(args[0], "ZRANGE") || strings.EqualFold(args[0], "ZRANGEBYSCORE")) && args[1] == offersKey {
			once.Do(func() { close(ready) })
		}
	}
	env.fake.mu.Unlock()
	return ready
}

func waitInitialChannelPoll(t *testing.T, ready <-chan struct{}) {
	t.Helper()
	select {
	case <-ready:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial node channel offer poll")
	}
}

func TestOpenNodeChannelClosesCleanlyOnBindingDriftOrDecommission(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(t *testing.T, env *nodeTestEnv, sysID string)
	}{
		{
			name: "decommissioned",
			mutate: func(t *testing.T, env *nodeTestEnv, sysID string) {
				t.Helper()
				updateTestSystemEntity(t, env, sysID, func(sys *domain.System) {
					sys.Status = domain.SystemDecommissioned
				})
			},
		},
		{
			name: "missing",
			mutate: func(t *testing.T, env *nodeTestEnv, sysID string) {
				t.Helper()
				if err := env.entities.Remove(context.Background(), domain.KindSystem, sysID, 1); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "pool_mismatch",
			mutate: func(t *testing.T, env *nodeTestEnv, sysID string) {
				t.Helper()
				nextPool := env.id(t, domain.KindPool)
				updateTestSystemEntity(t, env, sysID, func(sys *domain.System) {
					sys.PoolID = nextPool
				})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newNodeTestEnv(t)
			poolID, sysID := env.createSystem(t, domain.SystemOnline)
			h := testHandler(t, env, sysID)

			initialPoll := armInitialChannelPollSignal(t, env, poolID, sysID)
			ticket := issueTestChannelTicket(t, h, sysID, "ws-drift-"+tc.name)
			srv, conn := dialTestNodeChannelWithTicket(t, h, sysID, ticket)
			defer srv.Close()
			defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

			waitInitialChannelPoll(t, initialPoll)
			tc.mutate(t, env, sysID)

			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, _, err := conn.Read(ctx)
			if err == nil {
				t.Fatalf("%s: expected WebSocket closure", tc.name)
			}
			if got := websocket.CloseStatus(err); got != websocket.StatusGoingAway {
				t.Fatalf("%s: close status=%v (err=%v), want %v", tc.name, got, err, websocket.StatusGoingAway)
			}
		})
	}
}

func assertWebSocketClose(t *testing.T, err error, wantCode websocket.StatusCode, wantReason string) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected WebSocket close (%v %q), got nil", wantCode, wantReason)
	}
	var closeErr websocket.CloseError
	if !errors.As(err, &closeErr) {
		t.Fatalf("expected websocket.CloseError, got %T (%v)", err, err)
	}
	if closeErr.Code != wantCode || closeErr.Reason != wantReason {
		t.Fatalf("close=(%v, %q), want (%v, %q)", closeErr.Code, closeErr.Reason, wantCode, wantReason)
	}
}

func TestOpenNodeChannelBlocksOldPoolOffersImmediatelyOnPoolChange(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)

	initialPoll := armInitialChannelPollSignal(t, env, poolID, sysID)
	ticket := issueTestChannelTicket(t, h, sysID, "ws-pool-change-no-old-offer")
	srv, conn := dialTestNodeChannelWithTicket(t, h, sysID, ticket)
	defer srv.Close()
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

	waitInitialChannelPoll(t, initialPoll)

	nextPool := env.id(t, domain.KindPool)
	updateTestSystemEntity(t, env, sysID, func(sys *domain.System) {
		sys.PoolID = nextPool
	})
	// Immediately enqueue an offer in the old pool; the very next poll tick must
	// detect the pool change and close without sending this stale-pool offer.
	offerTestAttempt(t, env.store, poolID, sysID, env.id(t, domain.KindAttempt), env.id(t, domain.KindJob))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, payload, readErr := conn.Read(ctx)
	if readErr == nil {
		t.Fatalf("unexpected frame delivered from old pool after pool change: %s", string(payload))
	}
	assertWebSocketClose(t, readErr, websocket.StatusGoingAway, "system pool binding changed")
}

func TestOpenNodeChannelClosesWithLookupReasonOnTransientPoolError(t *testing.T) {
	env := newNodeTestEnv(t)
	_, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)

	ticket := issueTestChannelTicket(t, h, sysID, "ws-transient-pool-lookup")
	env.fake.mu.Lock()
	env.fake.failCommand = func(args []string) string {
		if len(args) >= 2 && (strings.EqualFold(args[0], "HGETALL") || strings.EqualFold(args[0], "HMGET") || strings.EqualFold(args[0], "HGET")) && strings.Contains(args[1], ":ent:"+sysID) {
			return "ERR transient db failure"
		}
		return ""
	}
	env.fake.mu.Unlock()

	srv, conn := dialTestNodeChannelWithTicket(t, h, sysID, ticket)
	defer srv.Close()
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _, err := conn.Read(ctx)
	assertWebSocketClose(t, err, websocket.StatusInternalError, "system pool lookup failed")
}

func TestOpenNodeChannelClosesWithInternalErrorOnPollProjectionFailure(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)

	offersKey, err := redisstore.PoolSystemOffersKey(poolID, sysID)
	if err != nil {
		t.Fatal(err)
	}
	var offerScans atomic.Int64
	env.fake.mu.Lock()
	env.fake.failCommand = func(args []string) string {
		if len(args) >= 2 && (strings.EqualFold(args[0], "ZRANGE") || strings.EqualFold(args[0], "ZRANGEBYSCORE")) && args[1] == offersKey {
			if offerScans.Add(1) >= 2 {
				return "ERR transient offer index failure"
			}
		}
		return ""
	}
	env.fake.mu.Unlock()

	ticket := issueTestChannelTicket(t, h, sysID, "ws-poll-offer-fail")
	srv, conn := dialTestNodeChannelWithTicket(t, h, sysID, ticket)
	defer srv.Close()
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _, readErr := conn.Read(ctx)
	assertWebSocketClose(t, readErr, websocket.StatusInternalError, "offer projection failed")
}

func TestWriteOfferFramesPrunesInactiveSentOffers(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)

	serverConnCh := make(chan *websocket.Conn, 1)
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		serverConnCh <- c
		<-done
	}))
	defer srv.Close()
	defer close(done)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	clientConn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial test ws: %v", err)
	}
	defer func() { _ = clientConn.CloseNow() }()

	serverConn := <-serverConnCh
	defer func() { _ = serverConn.CloseNow() }()

	var sequence int64
	sent := make(map[string]int64)
	ioTimeout := 200 * time.Millisecond

	att1 := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, att1, env.id(t, domain.KindJob))
	if err := writeOfferFrames(ctx, serverConn, env.svc, sysID, poolID, &sequence, sent, ioTimeout); err != nil {
		t.Fatalf("writeOfferFrames(att1): %v", err)
	}
	if _, _, err := clientConn.Read(ctx); err != nil {
		t.Fatalf("read att1 frame: %v", err)
	}
	if len(sent) != 1 {
		t.Fatalf("len(sent) after att1 = %d, want 1", len(sent))
	}

	// Expire att1 and offer att2: att1 must be pruned from sent so the map stays bounded.
	env.clock.Advance(31 * time.Second)
	att2 := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, att2, env.id(t, domain.KindJob))
	if err := writeOfferFrames(ctx, serverConn, env.svc, sysID, poolID, &sequence, sent, ioTimeout); err != nil {
		t.Fatalf("writeOfferFrames(att2): %v", err)
	}
	if _, _, err := clientConn.Read(ctx); err != nil {
		t.Fatalf("read att2 frame: %v", err)
	}
	if _, stillTracked := sent[att1]; stillTracked {
		t.Fatalf("expired offer %q was not pruned from sent map", att1)
	}
	if len(sent) != 1 {
		t.Fatalf("len(sent) after att2 = %d, want 1", len(sent))
	}

	// Expire att2: sent map must return to empty.
	env.clock.Advance(31 * time.Second)
	if err := writeOfferFrames(ctx, serverConn, env.svc, sysID, poolID, &sequence, sent, ioTimeout); err != nil {
		t.Fatalf("writeOfferFrames(empty): %v", err)
	}
	if len(sent) != 0 {
		t.Fatalf("len(sent) after all offers expired = %d, want 0", len(sent))
	}
}
