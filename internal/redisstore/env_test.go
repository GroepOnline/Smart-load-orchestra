package redisstore_test

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore/redistest"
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

func newClient(t *testing.T, addr string) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: addr, Protocol: 2})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

type env struct {
	fake  *redistest.Server
	pin   redisstore.DurabilityPin
	store *redisstore.Store
	clock *testClock
}

func newEnv(t *testing.T, dial func(addr string) redisstore.DurabilityPin) *env {
	t.Helper()
	f := redistest.NewServer(t)
	var pin redisstore.DurabilityPin
	if dial != nil {
		pin = dial(f.Addr())
	} else {
		pin = redisstore.NewStandalonePin(newClient(t, f.Addr()))
	}
	clock := newTestClock()
	store, err := redisstore.NewStore(pin, clock)
	if err != nil {
		t.Fatal(err)
	}
	return &env{fake: f, pin: pin, store: store, clock: clock}
}

func (e *env) seedSystem(t *testing.T, pool, sys, status string) {
	t.Helper()
	key, err := redisstore.PoolSystemKey(pool, sys)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.HashSet(key, "status", status)
}

func (e *env) seedAttempt(t *testing.T, pool, aid, state, kind string) {
	t.Helper()
	key, err := redisstore.PoolAttemptKey(pool, aid)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.WithLock(func(st *redistest.State) {
		h := st.Hash(key)
		h["state"] = state
		h["kind"] = kind
		if state == "offered" {
			expires := e.clock.Now().Add(time.Minute).UnixMilli()
			h["lease_exp"] = strconv.FormatInt(expires, 10)
			leases, err := redisstore.PoolLeasesKey(pool)
			if err != nil {
				t.Fatal(err)
			}
			st.ZSet(leases)[aid] = expires
		}
	})
}

func (e *env) seedBudget(t *testing.T, bud string, limit int64) {
	t.Helper()
	key, err := redisstore.BudgetKey(bud)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.HashSet(key, "limit", strconv.FormatInt(limit, 10))
}

func (e *env) attemptField(t *testing.T, pool, aid, field string) (string, bool) {
	t.Helper()
	key, err := redisstore.PoolAttemptKey(pool, aid)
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
	fake     *redistest.Server
	clock    *testClock
	pin      redisstore.SlotClientProvider
	entities *redisstore.EntityStore
	leases   *redisstore.ExclusiveLeaseStore
	outbox   *redisstore.OutboxStore
	idem     *redisstore.IdempotencyStore
}

func newControlTestEnv(t *testing.T, shardCount int) *controlTestEnv {
	t.Helper()
	f := redistest.NewServer(t)
	clock := newTestClock()
	pin := redisstore.NewStandalonePin(newClient(t, f.Addr()))
	entities, err := redisstore.NewEntityStore(pin, clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	leases, err := redisstore.NewExclusiveLeaseStore(pin, clock, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	outbox, err := redisstore.NewOutboxStore(pin, clock, shardCount, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	idem, err := redisstore.NewIdempotencyStore(pin, clock, redisstore.Pin{})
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
