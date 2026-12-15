package nodeapi

import (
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
