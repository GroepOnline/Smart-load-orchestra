package nodeapi

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/valkeytest"
)

func TestMain(m *testing.M) {
	valkeytest.Main(m)
}

func newClient(t testing.TB, addr string) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = client.Close() })
	return client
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

type controlTestEnv struct {
	srv      *valkeytest.Server
	direct   *redis.Client
	clock    *testClock
	pin      redisstore.SlotClientProvider
	entities *redisstore.EntityStore
	leases   *redisstore.ExclusiveLeaseStore
	outbox   *redisstore.OutboxStore
	idem     *redisstore.IdempotencyStore
}

func newControlTestEnv(t testing.TB, shardCount int) *controlTestEnv {
	t.Helper()
	srv := valkeytest.Start(t)
	clock := newTestClock()
	pin := redisstore.NewStandalonePin(newClient(t, srv.Addr()))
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

func (e *nodeTestEnv) hashField(t *testing.T, key, field string) string {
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

func (e *nodeTestEnv) zscore(t *testing.T, key, member string) (int64, bool) {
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
