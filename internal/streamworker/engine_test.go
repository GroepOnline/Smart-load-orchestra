package streamworker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestNewEngineValidation(t *testing.T) {
	store := newFakeStore()
	noop := func(context.Context, context.Context, redis.Cmdable, int, string, []redis.XMessage, bool) (int, bool, error) {
		return 0, false, nil
	}
	if _, err := NewEngine(Config{}, Options{Slots: store, Outbox: store, ProcessBatch: noop}); err == nil {
		t.Fatal("expected error for invalid config")
	}
	if _, err := NewEngine(validConfig(), Options{Outbox: store, ProcessBatch: noop}); err == nil {
		t.Fatal("expected error for nil Slots")
	}
	if _, err := NewEngine(validConfig(), Options{Slots: store, ProcessBatch: noop}); err == nil {
		t.Fatal("expected error for nil Outbox")
	}
	if _, err := NewEngine(validConfig(), Options{Slots: store, Outbox: store}); err == nil {
		t.Fatal("expected error for nil ProcessBatch")
	}
}

func TestEnsureGroupsAndBootstrapStartID(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	cfg := validConfig()
	cfg.Shards = []int{0, 1}

	e, err := NewEngine(cfg, Options{
		Component:        "control",
		Slots:            store,
		Outbox:           store,
		Logger:           discardLogger(),
		BootstrapStartID: func() string { return "$" },
		ProcessBatch: func(context.Context, context.Context, redis.Cmdable, int, string, []redis.XMessage, bool) (int, bool, error) {
			return 0, false, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.EnsureGroups(ctx); err != nil {
		t.Fatalf("first EnsureGroups: %v", err)
	}
	// Second call hits BUSYGROUP and must succeed.
	if err := e.EnsureGroups(ctx); err != nil {
		t.Fatalf("second EnsureGroups (BUSYGROUP): %v", err)
	}
	if got := store.groups["{ev:0}:stream"][cfg.StreamGroup]; got != "$" {
		t.Fatalf("group startID = %q, want $", got)
	}
	if !IsBusyGroupError(errors.New("BUSYGROUP exists")) || IsBusyGroupError(nil) {
		t.Fatal("unexpected IsBusyGroupError behavior")
	}
}

func TestRunRetryEnsureGroupsVsFailFast(t *testing.T) {
	t.Run("fail fast returns startup error", func(t *testing.T) {
		store := newFakeStore()
		errDown := errors.New("valkey unavailable")
		store.createErrs = []error{errDown}
		e, err := NewEngine(validConfig(), Options{
			Component:         "relay",
			Slots:             store,
			Outbox:            store,
			Logger:            discardLogger(),
			RetryEnsureGroups: false,
			ProcessBatch: func(context.Context, context.Context, redis.Cmdable, int, string, []redis.XMessage, bool) (int, bool, error) {
				return 0, false, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := e.Run(context.Background()); !errors.Is(err, errDown) {
			t.Fatalf("Run err = %v, want %v", err, errDown)
		}
	})

	t.Run("retry ensure groups succeeds after transient failure", func(t *testing.T) {
		store := newFakeStore()
		store.createErrs = []error{errors.New("transient")}
		var logs syncBuffer
		e, err := NewEngine(validConfig(), Options{
			Component:         "control",
			Slots:             store,
			Outbox:            store,
			Logger:            slog.New(slog.NewTextHandler(&logs, nil)),
			RetryEnsureGroups: true,
			ProcessBatch: func(context.Context, context.Context, redis.Cmdable, int, string, []redis.XMessage, bool) (int, bool, error) {
				return 0, false, nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- e.Run(ctx) }()

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			store.mu.Lock()
			created := store.groups["{ev:0}:stream"]["chef-workers"] != ""
			store.mu.Unlock()
			if created {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Run err = %v, want nil", err)
		}
		if !strings.Contains(logs.String(), "control EnsureGroups retrying") {
			t.Fatalf("expected retry warning log, got:\n%s", logs.String())
		}
	})
}

func TestBridgeConsumeAndNoGroupRecovery(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	store.outboxPending[0] = []domain.Event{{ID: "evt_1", Type: "job.failed", Shard: 0}}
	store.readErrs = []error{errors.New("NOGROUP missing")}

	var gotBatch int
	var logs syncBuffer
	e, err := NewEngine(validConfig(), Options{
		Component: "relay",
		Slots:     store,
		Outbox:    store,
		Logger:    slog.New(slog.NewTextHandler(&logs, nil)),
		ProcessBatch: func(_ context.Context, _ context.Context, _ redis.Cmdable, _ int, _ string, msgs []redis.XMessage, isReclaim bool) (int, bool, error) {
			if isReclaim {
				t.Error("expected isReclaim=false during ConsumeShard")
			}
			gotBatch = len(msgs)
			return len(msgs), false, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	e.SetReclaimCursor(0, "9-0")

	bridged, err := e.BridgeShard(ctx, 0)
	if err != nil || bridged != 1 {
		t.Fatalf("BridgeShard = %d, %v; want 1, nil", bridged, err)
	}
	consumed, err := e.ConsumeShard(ctx, 0)
	if err != nil || consumed != 1 || gotBatch != 1 {
		t.Fatalf("ConsumeShard = %d, %v (gotBatch=%d); want 1, nil", consumed, err, gotBatch)
	}
	if got := e.ReclaimCursor(0); got != "0-0" {
		t.Fatalf("ReclaimCursor(0) = %q, want 0-0 after NOGROUP recovery", got)
	}
	if store.createCallCnt != 1 || store.createStarts[0] != "0" {
		t.Fatalf("unexpected group recreation calls=%d starts=%v", store.createCallCnt, store.createStarts)
	}
	if !strings.Contains(logs.String(), "relay recreating missing stream consumer group") {
		t.Fatalf("missing recovery log:\n%s", logs.String())
	}
}

func TestReclaimShardCursorSafetyOnCancellationAndHooks(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	store.pending["{ev:0}:stream"] = []redis.XMessage{{ID: "1-0"}, {ID: "2-0"}}
	store.claimNext = "2-0"

	var reclaimedCalls int
	e, err := NewEngine(validConfig(), Options{
		Component: "control",
		Slots:     store,
		Outbox:    store,
		Logger:    discardLogger(),
		OnReclaimed: func(shard, count int) {
			if shard == 0 {
				reclaimedCalls += count
			}
		},
		ProcessBatch: func(_ context.Context, _ context.Context, _ redis.Cmdable, _ int, _ string, msgs []redis.XMessage, isReclaim bool) (int, bool, error) {
			if !isReclaim {
				t.Error("expected isReclaim=true")
			}
			// Simulate cancellation mid-batch without error: cursor must NOT advance.
			return 1, true, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	e.SetReclaimCursor(0, "0-0")
	processed, err := e.ReclaimShard(ctx, 0)
	if err != nil || processed != 1 {
		t.Fatalf("ReclaimShard = %d, %v; want 1, nil", processed, err)
	}
	if reclaimedCalls != 2 {
		t.Fatalf("reclaimedCalls = %d, want 2", reclaimedCalls)
	}
	if got := e.ReclaimCursor(0); got != "0-0" {
		t.Fatalf("ReclaimCursor(0) = %q after canceled batch, want 0-0 preserved", got)
	}

	// BeforePass returning an error skips consume/reclaim passes cleanly.
	e.Configure(nil, func() error { return errors.New("not leader") })
	store.pending["{ev:0}:stream"] = []redis.XMessage{{ID: "3-0"}}
	if n, err := e.ReclaimShard(ctx, 0); err != nil || n != 0 {
		t.Fatalf("ReclaimShard with BeforePass err = %d, %v; want 0, nil", n, err)
	}
}

func TestRunLogsDrainErrorAfterPollCancelAndStreamLag(t *testing.T) {
	store := newFakeStore()
	store.streams["{ev:0}:stream"] = []redis.XMessage{{ID: "1-0"}}
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	var logs syncBuffer

	e, err := NewEngine(validConfig(), Options{
		Component: "control",
		Slots:     store,
		Outbox:    store,
		Logger:    slog.New(slog.NewTextHandler(&logs, nil)),
		ProcessBatch: func(_ context.Context, drainCtx context.Context, _ redis.Cmdable, _ int, _ string, _ []redis.XMessage, _ bool) (int, bool, error) {
			once.Do(func() { close(started) })
			select {
			case <-release:
			case <-drainCtx.Done():
				return 0, false, DrainError{Err: drainCtx.Err()}
			}
			return 0, false, DrainError{Err: errors.New("dlq persist failed during drain")}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- e.Run(runCtx) }()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for batch processing to start")
	}
	cancel()
	close(release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run err = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Run to exit")
	}

	gotLogs := logs.String()
	if !strings.Contains(gotLogs, "control shard consume error") || !strings.Contains(gotLogs, "dlq persist failed during drain") {
		t.Fatalf("expected DrainError to be logged after pollCtx cancel, got:\n%s", gotLogs)
	}

	// Verify StreamLag reports pending + lag and returns error when group is missing.
	lags, err := e.StreamLag(context.Background())
	if err != nil {
		t.Fatalf("StreamLag: %v", err)
	}
	if lags[0] != 1 {
		t.Fatalf("lags[0] = %d, want 1 pending", lags[0])
	}
	delete(store.groups["{ev:0}:stream"], "chef-workers")
	if _, err := e.StreamLag(context.Background()); err == nil {
		t.Fatal("expected error from StreamLag when group is missing")
	}
}

func TestNewDrainContextExpiresAfterParentCancel(t *testing.T) {
	called := make(chan struct{})
	parent, cancel := context.WithCancel(context.Background())
	drainCtx, stopDrain := NewDrainContext(parent, 30*time.Millisecond)
	defer stopDrain()
	context.AfterFunc(drainCtx, func() { close(called) })

	if drainCtx.Err() != nil {
		t.Fatal("drainCtx canceled before parent cancel")
	}
	cancel()
	select {
	case <-drainCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("drainCtx did not expire after parent cancel")
	}
	select {
	case <-called:
	case <-time.After(time.Second):
		t.Fatal("drainCtx AfterFunc not invoked")
	}
}

func TestEngineErrorPathsAndReclaimCursorAdvanceOnError(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	e, err := NewEngine(validConfig(), Options{
		Slots:  store,
		Outbox: store,
		Logger: discardLogger(),
		ProcessBatch: func(context.Context, context.Context, redis.Cmdable, int, string, []redis.XMessage, bool) (int, bool, error) {
			return 0, false, DrainError{Err: errors.New("poison entry")}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// DrainError empty/unwrap behavior.
	if (DrainError{}).Error() != "" {
		t.Fatal("expected empty string for zero DrainError")
	}
	if !errors.Is(DrainError{Err: redis.Nil}, redis.Nil) {
		t.Fatal("expected DrainError.Unwrap to expose wrapped error")
	}

	// BridgeShard error paths and empty pending.
	if n, err := e.BridgeShard(ctx, 0); err != nil || n != 0 {
		t.Fatalf("empty BridgeShard = %d, %v; want 0, nil", n, err)
	}
	store.pendingErr = errors.New("pending boom")
	if _, err := e.BridgeShard(ctx, 0); err == nil {
		t.Fatal("expected BridgeShard pending error")
	}
	store.pendingErr = nil
	store.outboxPending[0] = []domain.Event{{ID: "evt_1", Shard: 0}}
	store.bridgeErr = errors.New("bridge boom")
	if _, err := e.BridgeShard(ctx, 0); err == nil {
		t.Fatal("expected BridgeShard bridge error")
	}
	store.bridgeErr = nil

	// ReclaimShard NOGROUP recovery resets cursor to 0-0.
	e.SetReclaimCursor(0, "5-0")
	store.claimErrs = []error{errors.New("NOGROUP missing")}
	if n, err := e.ReclaimShard(ctx, 0); err != nil || n != 0 {
		t.Fatalf("ReclaimShard NOGROUP = %d, %v; want 0, nil", n, err)
	}
	if got := e.ReclaimCursor(0); got != "0-0" {
		t.Fatalf("ReclaimCursor(0) = %q, want 0-0", got)
	}

	// ReclaimShard advances cursor on processing error so poison entries do not stall scans.
	store.pending["{ev:0}:stream"] = []redis.XMessage{{ID: "10-0"}}
	store.claimNext = "10-0"
	if _, err := e.ReclaimShard(ctx, 0); err == nil {
		t.Fatal("expected ReclaimShard error from ProcessBatch")
	}
	if got := e.ReclaimCursor(0); got != "10-0" {
		t.Fatalf("ReclaimCursor(0) = %q, want 10-0 after error", got)
	}

	// Empty ReclaimShard advances cursor to next.
	store.pending["{ev:0}:stream"] = nil
	store.claimNext = "0-0"
	if n, err := e.ReclaimShard(ctx, 0); err != nil || n != 0 {
		t.Fatalf("empty ReclaimShard = %d, %v; want 0, nil", n, err)
	}
	if got := e.ReclaimCursor(0); got != "0-0" {
		t.Fatalf("ReclaimCursor(0) = %q, want 0-0", got)
	}
}

func TestNoGroupRecoveryReplaysFromZeroEvenWithBootstrapStartID(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	store.readErrs = []error{errors.New("NOGROUP missing on read")}
	store.claimErrs = []error{errors.New("NOGROUP missing on claim")}

	e, err := NewEngine(validConfig(), Options{
		Component:        "control",
		Slots:            store,
		Outbox:           store,
		Logger:           discardLogger(),
		BootstrapStartID: func() string { return "$" },
		ProcessBatch: func(context.Context, context.Context, redis.Cmdable, int, string, []redis.XMessage, bool) (int, bool, error) {
			return 0, false, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	e.SetReclaimCursor(0, "9-0")
	if _, err := e.ConsumeShard(ctx, 0); err != nil {
		t.Fatalf("ConsumeShard NOGROUP recovery: %v", err)
	}
	if got := store.groups["{ev:0}:stream"]["chef-workers"]; got != "0" {
		t.Fatalf("recreated group startID after XREADGROUP = %q, want 0", got)
	}
	if got := e.ReclaimCursor(0); got != "0-0" {
		t.Fatalf("ReclaimCursor(0) = %q, want 0-0", got)
	}

	delete(store.groups["{ev:0}:stream"], "chef-workers")
	e.SetReclaimCursor(0, "12-0")
	if _, err := e.ReclaimShard(ctx, 0); err != nil {
		t.Fatalf("ReclaimShard NOGROUP recovery: %v", err)
	}
	if got := store.groups["{ev:0}:stream"]["chef-workers"]; got != "0" {
		t.Fatalf("recreated group startID after XAUTOCLAIM = %q, want 0", got)
	}
	if len(store.createStarts) != 2 || store.createStarts[0] != "0" || store.createStarts[1] != "0" {
		t.Fatalf("createStarts = %v, want [0 0]", store.createStarts)
	}
}

func TestBoundedBatchingAndReclaimCursorProgression(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	for i := range 12 {
		store.outboxPending[0] = append(store.outboxPending[0], domain.Event{
			ID:    fmt.Sprintf("evt_%d", i),
			Shard: 0,
		})
	}

	cfg := validConfig()
	cfg.OutboxBatchSize = 11
	cfg.StreamReadBatchSize = 4
	cfg.StreamClaimBatchSize = 2

	var batchSizes []int
	var claimedIDs []string
	e, err := NewEngine(cfg, Options{
		Component: "control",
		Slots:     store,
		Outbox:    store,
		Logger:    discardLogger(),
		ProcessBatch: func(_ context.Context, _ context.Context, _ redis.Cmdable, _ int, _ string, msgs []redis.XMessage, isReclaim bool) (int, bool, error) {
			if isReclaim {
				for _, m := range msgs {
					claimedIDs = append(claimedIDs, m.ID)
				}
			} else {
				batchSizes = append(batchSizes, len(msgs))
			}
			return len(msgs), false, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Partial bridge keeps remaining outbox events and formats numeric stream IDs past index 9.
	if n, err := e.BridgeShard(ctx, 0); err != nil || n != 11 {
		t.Fatalf("first BridgeShard = %d, %v; want 11, nil", n, err)
	}
	if len(store.outboxPending[0]) != 1 || store.outboxPending[0][0].ID != "evt_11" {
		t.Fatalf("remaining outboxPending = %+v, want [evt_11]", store.outboxPending[0])
	}
	if got := store.streams["{ev:0}:stream"][10].ID; got != "1-10" {
		t.Fatalf("11th bridged stream ID = %q, want 1-10", got)
	}
	if n, err := e.BridgeShard(ctx, 0); err != nil || n != 1 {
		t.Fatalf("second BridgeShard = %d, %v; want 1, nil", n, err)
	}

	// XREADGROUP honors Count=4 across 3 calls.
	for i := range 3 {
		if n, err := e.ConsumeShard(ctx, 0); err != nil || n != 4 {
			t.Fatalf("ConsumeShard call %d = %d, %v; want 4, nil", i, n, err)
		}
	}
	if len(batchSizes) != 3 || batchSizes[0] != 4 || batchSizes[1] != 4 || batchSizes[2] != 4 {
		t.Fatalf("batchSizes = %v, want [4 4 4]", batchSizes)
	}

	// XAUTOCLAIM honors Start and Count=2 and advances cursor numerically.
	e.SetReclaimCursor(0, "1-9")
	if n, err := e.ReclaimShard(ctx, 0); err != nil || n != 2 {
		t.Fatalf("first ReclaimShard = %d, %v; want 2, nil", n, err)
	}
	if got := e.ReclaimCursor(0); got != "1-11" {
		t.Fatalf("ReclaimCursor(0) after first reclaim = %q, want 1-11", got)
	}
	if n, err := e.ReclaimShard(ctx, 0); err != nil || n != 1 {
		t.Fatalf("second ReclaimShard = %d, %v; want 1, nil", n, err)
	}
	if got := e.ReclaimCursor(0); got != "0-0" {
		t.Fatalf("ReclaimCursor(0) after final reclaim = %q, want 0-0", got)
	}
	if strings.Join(claimedIDs, ",") != "1-9,1-10,1-11" {
		t.Fatalf("claimedIDs = %v, want [1-9 1-10 1-11]", claimedIDs)
	}
	if len(store.pending["{ev:0}:stream"]) != 12 {
		t.Fatalf("pending len after unacked reclaim = %d, want 12 entries still pending until XACK", len(store.pending["{ev:0}:stream"]))
	}
}

func TestReclaimKeepsPendingEntriesUntilAck(t *testing.T) {
	ctx := context.Background()
	store := newFakeStore()
	const streamKey = "{ev:0}:stream"
	store.pending[streamKey] = []redis.XMessage{
		{ID: "1-0"},
		{ID: "1-1"},
		{ID: "1-2"},
	}
	store.pendingOwners[streamKey] = map[string]string{
		"1-0": "worker-a",
		"1-1": "worker-a",
		"1-2": "worker-a",
	}

	cfg := validConfig()
	cfg.ConsumerName = "worker-b"
	cfg.StreamClaimBatchSize = 2

	ackReclaimed := false
	e, err := NewEngine(cfg, Options{
		Component: "control",
		Slots:     store,
		Outbox:    store,
		Logger:    discardLogger(),
		ProcessBatch: func(_ context.Context, drainCtx context.Context, c redis.Cmdable, _ int, stream string, msgs []redis.XMessage, _ bool) (int, bool, error) {
			if ackReclaimed {
				ids := make([]string, len(msgs))
				for i, m := range msgs {
					ids[i] = m.ID
				}
				if err := c.XAck(drainCtx, stream, cfg.StreamGroup, ids...).Err(); err != nil {
					return 0, false, err
				}
			}
			return len(msgs), false, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.EnsureGroups(ctx); err != nil {
		t.Fatalf("EnsureGroups: %v", err)
	}

	// Reclaim without XACK: pending count stays 3 and ownership moves to worker-b.
	if n, err := e.ReclaimShard(ctx, 0); err != nil || n != 2 {
		t.Fatalf("ReclaimShard (no ack) = %d, %v; want 2, nil", n, err)
	}
	lags, err := e.StreamLag(ctx)
	if err != nil {
		t.Fatalf("StreamLag after unacked reclaim: %v", err)
	}
	if lags[0] != 3 {
		t.Fatalf("lags[0] after unacked reclaim = %d, want 3", lags[0])
	}
	if store.pendingOwners[streamKey]["1-0"] != "worker-b" || store.pendingOwners[streamKey]["1-1"] != "worker-b" || store.pendingOwners[streamKey]["1-2"] != "worker-a" {
		t.Fatalf("unexpected pendingOwners after reclaim: %+v", store.pendingOwners[streamKey])
	}

	// Reclaim with XACK removes only the acked entry from pending.
	ackReclaimed = true
	if n, err := e.ReclaimShard(ctx, 0); err != nil || n != 1 {
		t.Fatalf("ReclaimShard (with ack) = %d, %v; want 1, nil", n, err)
	}
	lags, err = e.StreamLag(ctx)
	if err != nil {
		t.Fatalf("StreamLag after partial ack: %v", err)
	}
	if lags[0] != 2 {
		t.Fatalf("lags[0] after partial ack = %d, want 2", lags[0])
	}

	// Acking the remaining reclaimed entries drains pending to 0.
	if n, err := e.ReclaimShard(ctx, 0); err != nil || n != 2 {
		t.Fatalf("ReclaimShard (drain ack) = %d, %v; want 2, nil", n, err)
	}
	lags, err = e.StreamLag(ctx)
	if err != nil {
		t.Fatalf("StreamLag after full ack: %v", err)
	}
	if lags[0] != 0 {
		t.Fatalf("lags[0] after full ack = %d, want 0", lags[0])
	}
}
