package redisstore

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisfake"
)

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
	fake  *redisfake.Server
	store *Store
	clock *testClock
}

func newEnv(t *testing.T, dial func(addr string) DurabilityPin) *env {
	t.Helper()
	f := redisfake.New(t)
	var pin DurabilityPin
	if dial != nil {
		pin = dial(f.Addr())
	} else {
		pin = NewStandalonePin(newClient(t, f.Addr()))
	}
	clock := newTestClock()
	store, err := NewStore(pin, clock)
	if err != nil {
		t.Fatal(err)
	}
	return &env{fake: f, store: store, clock: clock}
}

func (e *env) seedSystem(t *testing.T, pool, sys, status string) {
	t.Helper()
	key, err := PoolSystemKey(pool, sys)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.HashSet(key, "status", status)
}

func (e *env) seedAttempt(t *testing.T, pool, aid, state, kind string) {
	t.Helper()
	key, err := PoolAttemptKey(pool, aid)
	if err != nil {
		t.Fatal(err)
	}
	var leases string
	if state == "offered" {
		leases, err = PoolLeasesKey(pool)
		if err != nil {
			t.Fatal(err)
		}
	}
	e.fake.Mutate(func(st *redisfake.State) {
		h := st.Hash(key)
		h["state"] = state
		h["kind"] = kind
		if state == "offered" {
			expires := e.clock.Now().Add(time.Minute).UnixMilli()
			h["lease_exp"] = strconv.FormatInt(expires, 10)
			st.ZSet(leases)[aid] = expires
		}
	})
}

func (e *env) seedBudget(t *testing.T, bud string, limit int64) {
	t.Helper()
	key, err := BudgetKey(bud)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.HashSet(key, "limit", strconv.FormatInt(limit, 10))
}

func (e *env) attemptField(t *testing.T, pool, aid, field string) (string, bool) {
	t.Helper()
	key, err := PoolAttemptKey(pool, aid)
	if err != nil {
		t.Fatal(err)
	}
	return e.fake.HashGet(key, field)
}

func (e *env) hashField(t *testing.T, key, field string) string {
	t.Helper()
	v, _ := e.fake.HashGet(key, field)
	return v
}

type controlTestEnv struct {
	fake     *redisfake.Server
	clock    *testClock
	pin      SlotClientProvider
	entities *EntityStore
	leases   *ExclusiveLeaseStore
	outbox   *OutboxStore
	idem     *IdempotencyStore
}

func newControlTestEnv(t *testing.T, shardCount int) *controlTestEnv {
	t.Helper()
	f := redisfake.New(t)
	clock := newTestClock()
	pin := NewStandalonePin(newClient(t, f.Addr()))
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
