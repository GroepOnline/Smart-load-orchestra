package redisstore

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/valkeytest"
)

func TestMain(m *testing.M) {
	valkeytest.Main(m)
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
	srv    *valkeytest.Server
	direct *redis.Client
	store  *Store
	clock  *testClock
}

func newEnv(t *testing.T, dial func(addr string) DurabilityPin) *env {
	t.Helper()
	srv := valkeytest.Start(t)
	var pin DurabilityPin
	if dial != nil {
		pin = dial(srv.Addr())
	} else {
		pin = NewStandalonePin(newClient(t, srv.Addr()))
	}
	clock := newTestClock()
	store, err := NewStore(pin, clock)
	if err != nil {
		t.Fatal(err)
	}
	return &env{srv: srv, direct: srv.DirectClient(), store: store, clock: clock}
}

func (e *env) seedSystem(t *testing.T, pool, sys, status string) {
	t.Helper()
	key, err := PoolSystemKey(pool, sys)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.direct.HSet(context.Background(), key, "status", status).Err(); err != nil {
		t.Fatal(err)
	}
}

func (e *env) seedAttempt(t *testing.T, pool, aid, state, kind string) {
	t.Helper()
	ctx := context.Background()
	key, err := PoolAttemptKey(pool, aid)
	if err != nil {
		t.Fatal(err)
	}
	fields := []any{"state", state, "kind", kind}
	if state == "offered" {
		expires := e.clock.Now().Add(time.Minute).UnixMilli()
		fields = append(fields, "lease_exp", strconv.FormatInt(expires, 10))
		leases, err := PoolLeasesKey(pool)
		if err != nil {
			t.Fatal(err)
		}
		if err := e.direct.ZAdd(ctx, leases, redis.Z{Score: float64(expires), Member: aid}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.direct.HSet(ctx, key, fields...).Err(); err != nil {
		t.Fatal(err)
	}
}

func (e *env) seedBudget(t *testing.T, bud string, limit int64) {
	t.Helper()
	key, err := BudgetKey(bud)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.direct.HSet(context.Background(), key, "limit", strconv.FormatInt(limit, 10)).Err(); err != nil {
		t.Fatal(err)
	}
}

func (e *env) attemptField(t *testing.T, pool, aid, field string) (string, bool) {
	t.Helper()
	key, err := PoolAttemptKey(pool, aid)
	if err != nil {
		t.Fatal(err)
	}
	val, err := e.direct.HGet(context.Background(), key, field).Result()
	if errors.Is(err, redis.Nil) {
		return "", false
	}
	if err != nil {
		t.Fatal(err)
	}
	return val, true
}

func (e *env) hashField(t *testing.T, key, field string) string {
	t.Helper()
	val, err := e.direct.HGet(context.Background(), key, field).Result()
	if errors.Is(err, redis.Nil) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	return val
}

func (e *env) zscore(t *testing.T, key, member string) (int64, bool) {
	t.Helper()
	score, err := e.direct.ZScore(context.Background(), key, member).Result()
	if errors.Is(err, redis.Nil) {
		return 0, false
	}
	if err != nil {
		t.Fatal(err)
	}
	return int64(score), true
}

type controlTestEnv struct {
	srv      *valkeytest.Server
	direct   *redis.Client
	clock    *testClock
	pin      SlotClientProvider
	entities *EntityStore
	leases   *ExclusiveLeaseStore
	outbox   *OutboxStore
	idem     *IdempotencyStore
}

func newControlTestEnv(t *testing.T, shardCount int) *controlTestEnv {
	t.Helper()
	srv := valkeytest.Start(t)
	clock := newTestClock()
	pin := NewStandalonePin(newClient(t, srv.Addr()))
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
		srv:      srv,
		direct:   srv.DirectClient(),
		clock:    clock,
		pin:      pin,
		entities: entities,
		leases:   leases,
		outbox:   outbox,
		idem:     idem,
	}
}
