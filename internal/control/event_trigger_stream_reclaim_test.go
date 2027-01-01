package control

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type triggerSyncBuf struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *triggerSyncBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *triggerSyncBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type triggerReclaimCursorCmdable struct {
	redis.Cmdable
	mu          sync.Mutex
	starts      []string
	pending     []redis.XMessage
	nextID      string
	onAutoClaim func()
}

func (c *triggerReclaimCursorCmdable) XAutoClaim(_ context.Context, a *redis.XAutoClaimArgs) *redis.XAutoClaimCmd {
	cmd := redis.NewXAutoClaimCmd(context.Background())
	c.mu.Lock()
	c.starts = append(c.starts, a.Start)
	msgs := append([]redis.XMessage(nil), c.pending...)
	nextID := c.nextID
	hook := c.onAutoClaim
	c.mu.Unlock()
	if hook != nil {
		hook()
	}
	cmd.SetVal(msgs, nextID)
	return cmd
}

type triggerStaticSlots struct {
	redisstore.SlotClientProvider
	cmd redis.Cmdable
}

func (s triggerStaticSlots) Cmdable(context.Context, string) (redis.Cmdable, error) {
	return s.cmd, nil
}

func TestEventTriggerStreamFileConfigDurationOverflowBounds(t *testing.T) {
	base := EventTriggerStreamFileConfig{
		StreamGroup:             "chef-event-triggers",
		OutboxPollIntervalMS:    100,
		OutboxBatchSize:         64,
		StreamMaxLen:            10000,
		StreamReadBlockMS:       250,
		StreamReadBatchSize:     32,
		StreamClaimMinIdleMS:    30000,
		StreamClaimIntervalMS:   5000,
		StreamClaimBatchSize:    32,
		MaxDeliveryAttempts:     3,
		BootstrapPolicy:         "tail",
		BootstrapReplayWindowMS: 0,
		DLQMaxLen:               10000,
		WorkerShutdownTimeoutMS: 15000,
	}
	overflow := redisstore.MaxDurationMillis + 1
	cases := []struct {
		name   string
		mutate func(*EventTriggerStreamFileConfig)
		ttlMS  int64
	}{
		{"outbox_poll", func(c *EventTriggerStreamFileConfig) { c.OutboxPollIntervalMS = overflow }, 60000},
		{"stream_read_block", func(c *EventTriggerStreamFileConfig) { c.StreamReadBlockMS = overflow }, 60000},
		{"stream_claim_idle", func(c *EventTriggerStreamFileConfig) { c.StreamClaimMinIdleMS = overflow }, 60000},
		{"stream_claim_interval", func(c *EventTriggerStreamFileConfig) { c.StreamClaimIntervalMS = overflow }, 60000},
		{"bootstrap_replay", func(c *EventTriggerStreamFileConfig) { c.BootstrapReplayWindowMS = overflow }, overflow},
		{"worker_shutdown", func(c *EventTriggerStreamFileConfig) { c.WorkerShutdownTimeoutMS = overflow }, 60000},
		{"idempotency_ttl", func(*EventTriggerStreamFileConfig) {}, overflow},
	}
	for _, tc := range cases {
		cfg := base
		tc.mutate(&cfg)
		if err := cfg.Validate(tc.ttlMS); err == nil {
			t.Fatalf("case %s: expected overflow error, got nil", tc.name)
		}
	}
}

func TestEventTriggerStreamReclaimPreservesCursorOnCancellation(t *testing.T) {
	clk := &testClock{now: time.UnixMilli(1700000000000).UTC()}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := newFakeTriggerStreamStore()
	rawEv, err := json.Marshal(domain.Event{ID: "evt_01J00000000000000000000051", Type: "job.failed", Shard: 0})
	if err != nil {
		t.Fatal(err)
	}
	cmd := &triggerReclaimCursorCmdable{
		Cmdable: &fakeTriggerStreamCmdable{store: store},
		pending: []redis.XMessage{{ID: "1-0", Values: map[string]any{"payload": string(rawEv)}}},
		nextID:  "2-0",
	}

	t.Run("does not advance cursor when drainCtx is canceled during processing", func(t *testing.T) {
		drainCtx, cancelDrain := context.WithCancel(context.Background())
		w, err := NewEventTriggerStreamConsumer(validTriggerStreamConfig(), EventTriggerStreamDeps{
			Slots:  triggerStaticSlots{cmd: cmd},
			Outbox: store,
			Clock:  clk,
			Logger: logger,
			Evaluator: stubBatchEvaluator{fn: func(_ context.Context, _ []domain.Event) ([]InternalEventEvalOutcome, error) {
				cancelDrain()
				return nil, context.Canceled
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.reclaimShard(context.Background(), drainCtx, 0); !errors.Is(err, context.Canceled) {
			t.Fatalf("reclaimShard err=%v, want context.Canceled", err)
		}
		if got := w.getReclaimCursor(0); got != "0-0" {
			t.Fatalf("reclaim cursor=%q, want 0-0 unchanged on cancellation", got)
		}
	})

	t.Run("does not claim or advance cursor when pollCtx is already canceled", func(t *testing.T) {
		pollCtx, cancelPoll := context.WithCancel(context.Background())
		cancelPoll()
		w, err := NewEventTriggerStreamConsumer(validTriggerStreamConfig(), EventTriggerStreamDeps{
			Slots:  triggerStaticSlots{cmd: cmd},
			Outbox: store,
			Clock:  clk,
			Logger: logger,
			Evaluator: stubBatchEvaluator{fn: func(_ context.Context, _ []domain.Event) ([]InternalEventEvalOutcome, error) {
				t.Fatal("evaluator must not run when pollCtx is already canceled")
				return nil, nil
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if n, err := w.reclaimShard(pollCtx, context.Background(), 0); !errors.Is(err, context.Canceled) || n != 0 {
			t.Fatalf("reclaimShard n=%d err=%v, want 0 context.Canceled", n, err)
		}
		if got := w.getReclaimCursor(0); got != "0-0" {
			t.Fatalf("reclaim cursor=%q, want 0-0 unchanged when pollCtx canceled", got)
		}
	})

	t.Run("processes claimed entries and advances cursor when pollCtx cancels right after XAUTOCLAIM", func(t *testing.T) {
		pollCtx, cancelPoll := context.WithCancel(context.Background())
		defer cancelPoll()
		claimCmd := &triggerReclaimCursorCmdable{
			Cmdable:     &fakeTriggerStreamCmdable{store: store},
			pending:     []redis.XMessage{{ID: "1-0", Values: map[string]any{"payload": string(rawEv)}}},
			nextID:      "2-0",
			onAutoClaim: cancelPoll,
		}
		evaluated := 0
		w, err := NewEventTriggerStreamConsumer(validTriggerStreamConfig(), EventTriggerStreamDeps{
			Slots:  triggerStaticSlots{cmd: claimCmd},
			Outbox: store,
			Clock:  clk,
			Logger: logger,
			Evaluator: stubBatchEvaluator{fn: func(_ context.Context, evs []domain.Event) ([]InternalEventEvalOutcome, error) {
				evaluated += len(evs)
				return []InternalEventEvalOutcome{{EventID: evs[0].ID}}, nil
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		n, err := w.reclaimShard(pollCtx, context.Background(), 0)
		if err != nil || n != 1 {
			t.Fatalf("reclaimShard n=%d err=%v, want 1 nil", n, err)
		}
		if evaluated != 1 {
			t.Fatalf("evaluated=%d, want 1 claimed event processed before shutdown", evaluated)
		}
		if got := w.getReclaimCursor(0); got != "2-0" {
			t.Fatalf("reclaim cursor=%q, want 2-0 advanced after processing claimed batch", got)
		}
	})

	t.Run("advances cursor on non-cancellation processing error", func(t *testing.T) {
		errEval := errors.New("eval failed")
		w, err := NewEventTriggerStreamConsumer(validTriggerStreamConfig(), EventTriggerStreamDeps{
			Slots:  triggerStaticSlots{cmd: cmd},
			Outbox: store,
			Clock:  clk,
			Logger: logger,
			Evaluator: stubBatchEvaluator{fn: func(_ context.Context, _ []domain.Event) ([]InternalEventEvalOutcome, error) {
				return nil, errEval
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.reclaimShard(context.Background(), context.Background(), 0); !errors.Is(err, errEval) {
			t.Fatalf("reclaimShard err=%v, want errEval", err)
		}
		if got := w.getReclaimCursor(0); got != "2-0" {
			t.Fatalf("reclaim cursor=%q, want 2-0 on non-cancellation error", got)
		}
	})
}

func TestEventTriggerStreamRunLogsDrainErrorAfterPollCancel(t *testing.T) {
	clk := &testClock{now: time.UnixMilli(1700000000000).UTC()}
	store := newFakeTriggerStreamStore()
	cfg := validTriggerStreamConfig()
	cfg.BootstrapPolicy = EventTriggerBootstrapBoundedReplay
	cfg.BootstrapReplayWindow = time.Minute
	cfg.WorkerShutdownTimeout = 2 * time.Second

	streamKey, err := redisstore.OutboxStreamKey(0)
	if err != nil {
		t.Fatal(err)
	}
	rawEv, err := json.Marshal(domain.Event{ID: "evt_01J00000000000000000000052", Type: "job.failed", Shard: 0})
	if err != nil {
		t.Fatal(err)
	}
	store.streams[streamKey] = []redis.XMessage{{ID: "30-0", Values: map[string]any{"payload": string(rawEv)}}}

	started := make(chan struct{})
	release := make(chan struct{})
	var logs triggerSyncBuf
	w, err := NewEventTriggerStreamConsumer(cfg, EventTriggerStreamDeps{
		Slots:  store,
		Outbox: store,
		Clock:  clk,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
		Evaluator: stubBatchEvaluator{fn: func(ctx context.Context, _ []domain.Event) ([]InternalEventEvalOutcome, error) {
			close(started)
			select {
			case <-release:
				return nil, errors.New("eval failed during drain")
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx) }()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for evaluation to start")
	}
	cancel()
	close(release)

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for Run to finish")
	}

	gotLogs := logs.String()
	if !strings.Contains(gotLogs, "control event trigger shard consume error") || !strings.Contains(gotLogs, "eval failed during drain") {
		t.Fatalf("expected drain error log after poll cancel, got:\n%s", gotLogs)
	}
}
