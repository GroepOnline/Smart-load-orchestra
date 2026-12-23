package nodeapi

import (
	"context"
	"encoding/json"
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

func reassignTestSystemPool(t *testing.T, env *nodeTestEnv, sysID, newPoolID string) {
	t.Helper()
	ctx := context.Background()
	raw, rev, err := env.entities.Load(ctx, domain.KindSystem, sysID)
	if err != nil {
		t.Fatalf("load system: %v", err)
	}
	var prev domain.System
	if err := json.Unmarshal(raw, &prev); err != nil {
		t.Fatalf("decode system: %v", err)
	}
	next := prev
	next.PoolID = newPoolID
	next.Status = domain.SystemOnline
	next.Revision = rev + 1
	nextRaw, err := json.Marshal(next)
	if err != nil {
		t.Fatalf("marshal system: %v", err)
	}
	if _, err := env.entities.Save(ctx, domain.KindSystem, nextRaw, rev); err != nil {
		t.Fatalf("save system: %v", err)
	}
	decommissioned := prev
	decommissioned.Status = domain.SystemDecommissioned
	decommissioned.Revision = next.Revision
	if err := env.entities.SyncPoolSystem(ctx, decommissioned, next.Revision); err != nil {
		t.Fatalf("decommission old pool projection: %v", err)
	}
	if err := env.entities.SyncPoolSystem(ctx, next, next.Revision); err != nil {
		t.Fatalf("sync new pool projection: %v", err)
	}
}

func dialTestNodeChannel(t *testing.T, env *nodeTestEnv, sysID, idemKey string) (*httptest.Server, *websocket.Conn) {
	t.Helper()
	h := testHandler(t, env, sysID)
	rec := doJSON(t, h, "POST", "/v1/node/"+sysID+"/ws-ticket", nil, map[string]string{"Idempotency-Key": idemKey})
	if rec.Code != 200 {
		t.Fatalf("ticket status=%d body=%s", rec.Code, rec.Body.String())
	}
	var ticketResp struct {
		Ticket string `json:"ticket"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &ticketResp); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http") + "/v1/node/" + sysID + "/channel"
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		Subprotocols: []string{"ticket." + ticketResp.Ticket},
	})
	if err != nil {
		srv.Close()
		t.Fatalf("dial channel: %v", err)
	}
	return srv, conn
}

func readOfferAttemptFrame(ctx context.Context, t *testing.T, conn *websocket.Conn) (nodeFrame, Attempt) {
	t.Helper()
	_, payload, err := conn.Read(ctx)
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	var frame nodeFrame
	if err := json.Unmarshal(payload, &frame); err != nil {
		t.Fatalf("decode frame: %v", err)
	}
	rawAtt, err := json.Marshal(frame.Payload["attempt"])
	if err != nil {
		t.Fatalf("re-marshal attempt: %v", err)
	}
	var att Attempt
	if err := json.Unmarshal(rawAtt, &att); err != nil {
		t.Fatalf("decode attempt: %v", err)
	}
	return frame, att
}

func watchPoolOfferPolls(t *testing.T, env *nodeTestEnv, poolID, sysID string, targetPolls int64) (<-chan struct{}, func()) {
	t.Helper()
	offersKey, err := redisstore.PoolSystemOffersKey(poolID, sysID)
	if err != nil {
		t.Fatalf("offers key: %v", err)
	}
	done := make(chan struct{})
	var once sync.Once
	var count atomic.Int64
	env.fake.mu.Lock()
	env.fake.onCommand = func(args []string) {
		if len(args) >= 2 && (strings.EqualFold(args[0], "ZRANGE") || strings.EqualFold(args[0], "ZRANGEBYSCORE")) && args[1] == offersKey {
			if count.Add(1) >= targetPolls {
				once.Do(func() { close(done) })
			}
		}
	}
	env.fake.mu.Unlock()
	cleanup := func() {
		env.fake.mu.Lock()
		env.fake.onCommand = nil
		env.fake.mu.Unlock()
	}
	t.Cleanup(cleanup)
	return done, cleanup
}

func TestOpenNodeChannelSwitchesPoolWhenOldOffersEmpty(t *testing.T) {
	env := newNodeTestEnv(t)
	poolA, sysID := env.createSystem(t, domain.SystemOnline)
	poolB := env.id(t, domain.KindPool)

	// Wait until the channel has polled pool-a (with empty offers) before
	// reassigning the system to pool-b; ticker Ping completes once conn.Read runs.
	polledPoolA, stopWatch := watchPoolOfferPolls(t, env, poolA, sysID, 1)

	srv, conn := dialTestNodeChannel(t, env, sysID, "ws-pool-switch-empty")
	defer srv.Close()
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

	select {
	case <-polledPoolA:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for channel to poll pool-a")
	}
	stopWatch()
	reassignTestSystemPool(t, env, sysID, poolB)

	attID := env.id(t, domain.KindAttempt)
	jobID := env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolB, sysID, attID, jobID)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	frame, att := readOfferAttemptFrame(ctx, t, conn)
	if frame.Type != "offer" || att.ID != attID || att.JobID != jobID {
		t.Fatalf("frame=%+v attempt=%+v, want attempt %s job %s from %s", frame, att, attID, jobID, poolB)
	}
}

func TestOpenNodeChannelDropsOffersWhenPoolDecommissionedWithoutReassign(t *testing.T) {
	env := newNodeTestEnv(t)
	poolA, sysID := env.createSystem(t, domain.SystemOnline)
	poolB := env.id(t, domain.KindPool)

	// Seed an unexpired offer in pool-a, then mark pool-a's system projection
	// decommissioned while the system entity still resolves to pool-a.
	staleAttID := env.id(t, domain.KindAttempt)
	staleJobID := env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolA, sysID, staleAttID, staleJobID)

	ctx := context.Background()
	raw, rev, err := env.entities.Load(ctx, domain.KindSystem, sysID)
	if err != nil {
		t.Fatalf("load system: %v", err)
	}
	var sys domain.System
	if err := json.Unmarshal(raw, &sys); err != nil {
		t.Fatalf("decode system: %v", err)
	}
	decommissioned := sys
	decommissioned.Status = domain.SystemDecommissioned
	decommissioned.Revision = rev + 1
	if err := env.entities.SyncPoolSystem(ctx, decommissioned, rev+1); err != nil {
		t.Fatalf("decommission pool-a projection: %v", err)
	}

	polledPoolA, stopWatch := watchPoolOfferPolls(t, env, poolA, sysID, 1)
	srv, conn := dialTestNodeChannel(t, env, sysID, "ws-decommissioned-same-pool")
	defer srv.Close()
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

	select {
	case <-polledPoolA:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for channel to poll decommissioned pool-a")
	}
	stopWatch()

	// Reassign to pool-b and offer a fresh attempt. Receiving freshAttID at
	// sequence 0 proves staleAttID from decommissioned pool-a was suppressed.
	reassignTestSystemPool(t, env, sysID, poolB)
	freshAttID := env.id(t, domain.KindAttempt)
	freshJobID := env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolB, sysID, freshAttID, freshJobID)

	readCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	frame, att := readOfferAttemptFrame(readCtx, t, conn)
	if frame.Type != "offer" || frame.Sequence != 0 || att.ID != freshAttID || att.JobID != freshJobID {
		t.Fatalf("first frame=%+v attempt=%+v, want seq=0 fresh attempt %s job %s", frame, att, freshAttID, freshJobID)
	}
}

func TestOpenNodeChannelClosesWithInternalErrorOnTickerPollFailure(t *testing.T) {
	env := newNodeTestEnv(t)
	poolA, sysID := env.createSystem(t, domain.SystemOnline)

	polledPoolA, stopWatch := watchPoolOfferPolls(t, env, poolA, sysID, 1)
	srv, conn := dialTestNodeChannel(t, env, sysID, "ws-ticker-poll-failure")
	defer srv.Close()
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

	select {
	case <-polledPoolA:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial pool-a poll")
	}
	stopWatch()

	// Decommission the pool projection and remove the system entity so the next
	// ticker poll fails ResolveSystemPool inside writeOfferFrames.
	ctx := context.Background()
	raw, rev, err := env.entities.Load(ctx, domain.KindSystem, sysID)
	if err != nil {
		t.Fatalf("load system: %v", err)
	}
	var sys domain.System
	if err := json.Unmarshal(raw, &sys); err != nil {
		t.Fatalf("decode system: %v", err)
	}
	decommissioned := sys
	decommissioned.Status = domain.SystemDecommissioned
	decommissioned.Revision = rev + 1
	if err := env.entities.SyncPoolSystem(ctx, decommissioned, rev+1); err != nil {
		t.Fatalf("decommission pool-a projection: %v", err)
	}
	if err := env.entities.Remove(ctx, domain.KindSystem, sysID, rev); err != nil {
		t.Fatalf("remove system entity: %v", err)
	}

	readCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _, err = conn.Read(readCtx)
	if err == nil {
		t.Fatal("expected websocket close error after ticker poll failure")
	}
	if got := websocket.CloseStatus(err); got != websocket.StatusInternalError {
		t.Fatalf("close status=%v (err=%v), want %v", got, err, websocket.StatusInternalError)
	}
}

func TestOpenNodeChannelResetsSentDedupStateOnPoolSwitch(t *testing.T) {
	env := newNodeTestEnv(t)
	poolA, sysID := env.createSystem(t, domain.SystemOnline)
	poolB := env.id(t, domain.KindPool)

	// Offer an attempt in pool-a so its ID is recorded in the channel's sent map.
	reusedAttID := env.id(t, domain.KindAttempt)
	jobA := env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolA, sysID, reusedAttID, jobA)

	srv, conn := dialTestNodeChannel(t, env, sysID, "ws-pool-switch-reset-sent")
	defer srv.Close()
	defer func() { _ = conn.Close(websocket.StatusNormalClosure, "") }()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	frame1, att1 := readOfferAttemptFrame(ctx, t, conn)
	if frame1.Type != "offer" || att1.ID != reusedAttID || att1.JobID != jobA {
		t.Fatalf("initial frame=%+v attempt=%+v, want %s job %s", frame1, att1, reusedAttID, jobA)
	}

	// Clear old pool offers, reassign system to pool-b, and offer the same
	// attempt ID with a new job in pool-b. Delivery proves the channel cleared its sent map.
	offersKeyA, err := redisstore.PoolSystemOffersKey(poolA, sysID)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.mu.Lock()
	delete(env.fake.zsets, offersKeyA)
	env.fake.mu.Unlock()

	reassignTestSystemPool(t, env, sysID, poolB)
	jobB := env.id(t, domain.KindJob)
	offerTestAttempt(t, env.store, poolB, sysID, reusedAttID, jobB)

	frame2, att2 := readOfferAttemptFrame(ctx, t, conn)
	if frame2.Type != "offer" || att2.ID != reusedAttID || att2.JobID != jobB || frame2.Sequence != 1 {
		t.Fatalf("post-switch frame=%+v attempt=%+v, want seq=1 %s job %s", frame2, att2, reusedAttID, jobB)
	}
}
