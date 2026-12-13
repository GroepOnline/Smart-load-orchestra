package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type fixedWorkerClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fixedWorkerClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fixedWorkerClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type fakeOutbox struct {
	mu      sync.Mutex
	shards  map[int64][]domain.Event
	acked   []string
	pendErr error
	ackErr  error
}

func (f *fakeOutbox) Pending(_ context.Context, shard int64, _ string, limit int) ([]domain.Event, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pendErr != nil {
		return nil, f.pendErr
	}
	evs := f.shards[shard]
	if len(evs) > limit {
		evs = evs[:limit]
	}
	out := make([]domain.Event, len(evs))
	copy(out, evs)
	return out, nil
}

func (f *fakeOutbox) Ack(_ context.Context, ids []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ackErr != nil {
		return f.ackErr
	}
	f.acked = append(f.acked, ids...)
	drop := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		drop[id] = struct{}{}
	}
	for shard, evs := range f.shards {
		kept := evs[:0]
		for _, ev := range evs {
			if _, ok := drop[ev.ID]; !ok {
				kept = append(kept, ev)
			}
		}
		f.shards[shard] = kept
	}
	return nil
}

type fakeDestScanner struct {
	pages [][]json.RawMessage
	err   error
}

func (f *fakeDestScanner) Scan(_ context.Context, _ domain.EntityKind, cursor string, _ int) ([]json.RawMessage, string, error) {
	if f.err != nil {
		return nil, "", f.err
	}
	idx := 0
	if cursor != "" {
		idx = 1
	}
	if idx >= len(f.pages) {
		return nil, "", nil
	}
	next := ""
	if idx+1 < len(f.pages) {
		next = "page-next"
	}
	return f.pages[idx], next, nil
}

type fakeLeaseStore struct {
	mu        sync.Mutex
	holder    string
	fence     int64
	expiresAt time.Time
	clock     *fixedWorkerClock
	released  int
}

func (l *fakeLeaseStore) AcquireNext(_ context.Context, _, holderID string, expiresAt time.Time) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.holder != "" && l.expiresAt.After(l.clock.Now()) {
		return 0, redisstore.ErrLeaseHeld
	}
	l.fence++
	l.holder = holderID
	l.expiresAt = expiresAt
	return l.fence, nil
}

func (l *fakeLeaseStore) Renew(_ context.Context, _, holderID string, fenceToken int64, expiresAt time.Time) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.holder == "" {
		return redisstore.ErrNoLease
	}
	if !l.expiresAt.After(l.clock.Now()) {
		return domain.ErrLeaseExpired
	}
	if l.holder != holderID {
		return redisstore.ErrNotHolder
	}
	if l.fence != fenceToken {
		return redisstore.ErrFenceMismatch
	}
	if !expiresAt.After(l.expiresAt) {
		return redisstore.ErrBadInput
	}
	l.expiresAt = expiresAt
	return nil
}

func (l *fakeLeaseStore) Release(_ context.Context, _, holderID string, fenceToken int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.holder == "" {
		return redisstore.ErrNoLease
	}
	if l.holder != holderID {
		return redisstore.ErrNotHolder
	}
	if l.fence != fenceToken {
		return redisstore.ErrFenceMismatch
	}
	l.holder = ""
	l.released++
	return nil
}

type fakeDeliverer struct {
	mu   sync.Mutex
	seen []Delivery
	fn   func(Delivery) Result
}

func (d *fakeDeliverer) Deliver(_ context.Context, del Delivery) Result {
	d.mu.Lock()
	d.seen = append(d.seen, del)
	d.mu.Unlock()
	if d.fn != nil {
		return d.fn(del)
	}
	return Result{DeliveryID: del.ID, OK: true, StatusCode: 204}
}

func TestDeliveryID(t *testing.T) {
	if got := DeliveryID("sub_1", "evt_1"); got != "sub_1:evt_1" {
		t.Fatalf("DeliveryID = %q", got)
	}
	if got := DeliveryID("", "evt_1"); got != "evt_1" {
		t.Fatalf("unscoped DeliveryID = %q", got)
	}
}

func TestNewOutboxWorkerValidation(t *testing.T) {
	clock := &fixedWorkerClock{now: time.UnixMilli(1700000000000).UTC()}
	validCfg := OutboxWorkerConfig{
		ShardCount:     2,
		BatchSize:      10,
		ScanPageLimit:  10,
		PollInterval:   10 * time.Millisecond,
		LeaseKey:       "worker:webhook:outbox",
		LeaseTTL:       time.Second,
		HolderID:       "chef-server:1",
		ReleaseTimeout: 100 * time.Millisecond,
	}
	validDeps := OutboxWorkerDeps{
		Outbox:       &fakeOutbox{},
		Destinations: &fakeDestScanner{},
		Leases:       &fakeLeaseStore{clock: clock},
		Deliverer:    &fakeDeliverer{},
		Clock:        clock,
	}
	if _, err := NewOutboxWorker(validCfg, validDeps); err != nil {
		t.Fatalf("valid worker rejected: %v", err)
	}
	for i, mutate := range []func(*OutboxWorkerConfig){
		func(c *OutboxWorkerConfig) { c.ShardCount = 0 },
		func(c *OutboxWorkerConfig) { c.BatchSize = 0 },
		func(c *OutboxWorkerConfig) { c.ScanPageLimit = 0 },
		func(c *OutboxWorkerConfig) { c.PollInterval = 0 },
		func(c *OutboxWorkerConfig) { c.LeaseKey = "" },
		func(c *OutboxWorkerConfig) { c.LeaseTTL = c.PollInterval },
		func(c *OutboxWorkerConfig) { c.HolderID = "" },
		func(c *OutboxWorkerConfig) { c.ReleaseTimeout = 0 },
	} {
		cfg := validCfg
		mutate(&cfg)
		if _, err := NewOutboxWorker(cfg, validDeps); err == nil {
			t.Fatalf("bad cfg case %d accepted", i)
		}
	}
	for i, mutate := range []func(*OutboxWorkerDeps){
		func(d *OutboxWorkerDeps) { d.Outbox = nil },
		func(d *OutboxWorkerDeps) { d.Destinations = nil },
		func(d *OutboxWorkerDeps) { d.Leases = nil },
		func(d *OutboxWorkerDeps) { d.Deliverer = nil },
		func(d *OutboxWorkerDeps) { d.Clock = nil },
	} {
		deps := validDeps
		mutate(&deps)
		if _, err := NewOutboxWorker(validCfg, deps); err == nil {
			t.Fatalf("bad deps case %d accepted", i)
		}
	}
}

func TestOutboxWorkerFanOutAckAndDLQRetention(t *testing.T) {
	now := time.UnixMilli(1700000000000).UTC()
	clock := &fixedWorkerClock{now: now}
	destA, _ := json.Marshal(domain.WebhookDestination{
		Envelope:   domain.Envelope{ID: "sub_A", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Endpoint:   "https://a.example/hook",
		SecretRefs: []string{"sec_1"},
		EventTypes: []string{"job.queued"},
	})
	destB, _ := json.Marshal(domain.WebhookDestination{
		Envelope:   domain.Envelope{ID: "sub_B", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Endpoint:   "https://b.example/hook",
		SecretRefs: []string{"sec_2"},
		EventTypes: []string{"job.queued", "attempt.completed"},
	})
	outbox := &fakeOutbox{shards: map[int64][]domain.Event{
		0: {
			{Envelope: domain.Envelope{ID: "evt_sub", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Type: "job.queued", Shard: 0},
			{Envelope: domain.Envelope{ID: "evt_unsub", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Type: "pool.created", Shard: 0},
		},
		1: {
			{Envelope: domain.Envelope{ID: "evt_dlq_fail", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Type: "attempt.completed", Shard: 1},
		},
	}}
	deliverer := &fakeDeliverer{fn: func(del Delivery) Result {
		switch del.ID {
		case "sub_A:evt_sub":
			return Result{DeliveryID: del.ID, OK: true, StatusCode: 204}
		case "sub_B:evt_sub":
			// 503 durably written to DLQ -> should still ack outbox event.
			return Result{DeliveryID: del.ID, StatusCode: 503, Retryable: true, DeadLettered: true, Err: errors.New("503")}
		case "sub_B:evt_dlq_fail":
			// Retryable failure where DLQ write failed -> must NOT ack outbox event.
			return Result{DeliveryID: del.ID, StatusCode: 503, Retryable: true, DeadLettered: false, Err: errors.New("dlq write failed")}
		default:
			return Result{DeliveryID: del.ID, OK: true, StatusCode: 200}
		}
	}}
	worker, err := NewOutboxWorker(OutboxWorkerConfig{
		ShardCount:     2,
		BatchSize:      10,
		ScanPageLimit:  1,
		PollInterval:   10 * time.Millisecond,
		LeaseKey:       "worker:webhook:outbox",
		LeaseTTL:       time.Second,
		HolderID:       "chef-server:1",
		ReleaseTimeout: 100 * time.Millisecond,
	}, OutboxWorkerDeps{
		Outbox:       outbox,
		Destinations: &fakeDestScanner{pages: [][]json.RawMessage{{destA}, {destB}}},
		Leases:       &fakeLeaseStore{clock: clock},
		Deliverer:    deliverer,
		Clock:        clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := worker.DrainOnce(t.Context()); err != nil {
		t.Fatalf("DrainOnce: %v", err)
	}
	if len(deliverer.seen) != 3 {
		t.Fatalf("delivered %d messages; want 3", len(deliverer.seen))
	}
	if len(outbox.acked) != 2 || outbox.acked[0] != "evt_sub" || outbox.acked[1] != "evt_unsub" {
		t.Fatalf("acked = %v; want [evt_sub evt_unsub]", outbox.acked)
	}
	if len(outbox.shards[1]) != 1 || outbox.shards[1][0].ID != "evt_dlq_fail" {
		t.Fatalf("unhandled DLQ-write-failure event should remain pending: %+v", outbox.shards[1])
	}
}

func TestOutboxWorkerLeaseCoordinationFailoverAndShutdown(t *testing.T) {
	now := time.UnixMilli(1700000000000).UTC()
	clock := &fixedWorkerClock{now: now}
	leases := &fakeLeaseStore{clock: clock}
	outbox := &fakeOutbox{shards: map[int64][]domain.Event{
		0: {{Envelope: domain.Envelope{ID: "evt_1", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Type: "unsubscribed", Shard: 0}},
	}}
	mkWorker := func(holder string) *OutboxWorker {
		w, err := NewOutboxWorker(OutboxWorkerConfig{
			ShardCount:     1,
			BatchSize:      10,
			ScanPageLimit:  10,
			PollInterval:   15 * time.Millisecond,
			LeaseKey:       "worker:webhook:outbox",
			LeaseTTL:       time.Second,
			HolderID:       holder,
			ReleaseTimeout: 100 * time.Millisecond,
		}, OutboxWorkerDeps{
			Outbox:       outbox,
			Destinations: &fakeDestScanner{},
			Leases:       leases,
			Deliverer:    &fakeDeliverer{},
			Clock:        clock,
		})
		if err != nil {
			t.Fatal(err)
		}
		return w
	}

	leader := mkWorker("chef-server:leader")
	standby := mkWorker("chef-server:standby")

	// Leader acquires and drains.
	if err := leader.DrainOnce(t.Context()); err != nil {
		t.Fatalf("leader DrainOnce: %v", err)
	}
	// Leader renews cleanly even on same clock timestamp.
	if err := leader.DrainOnce(t.Context()); err != nil {
		t.Fatalf("leader renew DrainOnce: %v", err)
	}
	// Standby sees ErrLeaseHeld and stands by without error.
	outbox.shards[0] = []domain.Event{{Envelope: domain.Envelope{ID: "evt_2", SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now}, Type: "unsubscribed", Shard: 0}}
	if err := standby.DrainOnce(t.Context()); err != nil {
		t.Fatalf("standby DrainOnce: %v", err)
	}
	if len(outbox.shards[0]) != 1 {
		t.Fatal("standby drained while leader held lease")
	}

	// Expire leader lease -> standby takes over cleanly.
	clock.Advance(2 * time.Second)
	if err := standby.DrainOnce(t.Context()); err != nil {
		t.Fatalf("standby failover DrainOnce: %v", err)
	}
	if len(outbox.shards[0]) != 0 {
		t.Fatal("standby did not drain after leader lease expired")
	}

	// Run + cancel releases lease gracefully.
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		standby.Run(ctx)
	}()
	time.Sleep(25 * time.Millisecond)
	cancel()
	<-done
	if leases.released == 0 {
		t.Fatal("expected graceful lease release on shutdown")
	}
}
