package redisstore

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest"
)

type (
	fakeServer = redistest.Server
	replyError = redistest.ReplyError
)

func errReply(msg string) *replyError { return redistest.ErrReply(msg) }

func allScriptSpecs() []redistest.ScriptSpec {
	specs := make([]redistest.ScriptSpec, 0, len(Scripts)+len(ControlScripts))
	for _, s := range Scripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	for _, s := range ControlScripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	return specs
}

func newFakeServer(t *testing.T) *fakeServer {
	t.Helper()
	return newFakeServerTB(t)
}

func newFakeServerTB(tb testing.TB) *fakeServer {
	tb.Helper()
	return redistest.NewServer(tb, allScriptSpecs()...)
}

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newTestClock() *testClock {
	return &testClock{now: time.UnixMilli(1_700_000_000_000)}
}

type env struct {
	fake     *fakeServer
	store    *Store
	entities *EntityStore
	clock    *testClock
}

func newEnv(t *testing.T, dial func(addr string) DurabilityPin) *env {
	t.Helper()
	f := newFakeServer(t)
	var pin DurabilityPin
	if dial != nil {
		pin = dial(f.Addr)
	} else {
		pin = NewStandalonePin(newClient(t, f.Addr))
	}
	clock := newTestClock()
	store, err := NewStore(pin, clock)
	if err != nil {
		t.Fatal(err)
	}
	var entities *EntityStore
	if scp, ok := pin.(SlotClientProvider); ok {
		entities, err = NewEntityStore(scp, clock, Pin{})
		if err != nil {
			t.Fatal(err)
		}
	}
	return &env{fake: f, store: store, entities: entities, clock: clock}
}

func (e *env) claimWithTTL(ctx context.Context, poolID, sysID, attemptID string, leaseTTL time.Duration, claimRequest string, pin Pin) (int64, int64, error) {
	leaseExpiresAt, err := e.store.LeaseExpiryMs(leaseTTL)
	if err != nil {
		return 0, 0, err
	}
	return e.store.ClaimAttemptWithRecoveryAt(ctx, poolID, sysID, attemptID, leaseExpiresAt, claimRequest, pin)
}

func (e *env) renewWithTTL(ctx context.Context, poolID, sysID, attemptID string, fence int64, leaseTTL time.Duration, pin Pin) (int64, error) {
	leaseExpiresAt, err := e.store.LeaseExpiryMs(leaseTTL)
	if err != nil {
		return 0, err
	}
	return e.store.RenewLeaseAt(ctx, poolID, sysID, attemptID, fence, leaseExpiresAt, pin)
}

func (e *env) reserveWithTTL(ctx context.Context, budgetID, resvID string, est int64, resvTTL time.Duration) (int64, int64, error) {
	return e.entities.ReserveBudget(ctx, budgetID, resvID, est, e.clock.Now().Add(resvTTL).UnixMilli())
}

func (e *env) seedSystem(t *testing.T, pool, sys, status string) {
	t.Helper()
	key, err := PoolSystemKey(pool, sys)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.Mu.Lock()
	e.fake.Hash(key)["status"] = status
	e.fake.Mu.Unlock()
}

func (e *env) seedAttempt(t *testing.T, pool, aid, state, kind string) {
	t.Helper()
	key, err := PoolAttemptKey(pool, aid)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.Mu.Lock()
	h := e.fake.Hash(key)
	h["state"] = state
	h["kind"] = kind
	if state == "offered" {
		expires := e.clock.Now().Add(time.Minute).UnixMilli()
		h["lease_exp"] = strconv.FormatInt(expires, 10)
		leases, err := PoolLeasesKey(pool)
		if err != nil {
			t.Fatal(err)
		}
		e.fake.ZSet(leases)[aid] = expires
	}
	e.fake.Mu.Unlock()
}

func (e *env) seedBudget(t *testing.T, bud string, limit int64) {
	t.Helper()
	key, err := BudgetKey(bud)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.Mu.Lock()
	e.fake.Hash(key)["limit"] = strconv.FormatInt(limit, 10)
	e.fake.Mu.Unlock()
}

func (e *env) attemptField(t *testing.T, pool, aid, field string) (string, bool) {
	t.Helper()
	key, err := PoolAttemptKey(pool, aid)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.Mu.Lock()
	defer e.fake.Mu.Unlock()
	v, ok := e.fake.DB[key][field]
	return v, ok
}

func (e *env) hashField(t *testing.T, key, field string) string {
	t.Helper()
	e.fake.Mu.Lock()
	defer e.fake.Mu.Unlock()
	return e.fake.DB[key][field]
}

type controlTestEnv struct {
	fake     *fakeServer
	clock    *testClock
	pin      SlotClientProvider
	entities *EntityStore
	leases   *ExclusiveLeaseStore
	outbox   *OutboxStore
	idem     *IdempotencyStore
}

func newControlTestEnv(t *testing.T, shardCount int) *controlTestEnv {
	t.Helper()
	f := newFakeServer(t)
	clock := newTestClock()
	pin := NewStandalonePin(newClient(t, f.Addr))
	entities, err := NewEntityStore(pin, clock, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	leases, err := NewExclusiveLeaseStore(pin, clock, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	outbox, err := NewOutboxStore(pin, clock, shardCount, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	idem, err := NewIdempotencyStore(pin, clock, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	return &controlTestEnv{
		fake:     f,
		clock:    clock,
		pin:      pin,
		entities: entities,
		leases:   leases,
		outbox:   outbox,
		idem:     idem,
	}
}
