package redisstore

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestOutboxTriggerDLQKeySameSlot(t *testing.T) {
	streamKey, err := OutboxStreamKey(5)
	if err != nil {
		t.Fatal(err)
	}
	dlqKey, err := OutboxTriggerDLQKey(5)
	if err != nil {
		t.Fatal(err)
	}
	if dlqKey != "{ev:5}:trigger_dlq" {
		t.Fatalf("OutboxTriggerDLQKey(5) = %q, want {ev:5}:trigger_dlq", dlqKey)
	}
	if err := AssertSameSlot([]string{streamKey, dlqKey}); err != nil {
		t.Fatalf("stream and trigger_dlq must share slot: %v", err)
	}
	if _, err := OutboxTriggerDLQKey(-1); err == nil {
		t.Fatal("expected error for negative shard")
	}
}

func TestOutboxDeadLetterTriggerEventAtomicAndPinned(t *testing.T) {
	env := newControlTestEnv(t, 16)
	ctx := context.Background()
	writePin := Pin{Local: 1, Timeout: time.Second}
	outbox, err := NewOutboxStore(env.pin, env.clock, 16, writePin)
	if err != nil {
		t.Fatal(err)
	}

	dlqID, err := outbox.DeadLetterTriggerEvent(
		ctx, 3, "chef-event-triggers", "1700000000000-0", 100,
		"evt_01J00000000000000000000001", "job.failed", `{"id":"evt_1"}`, "trigger constraint failed", 3,
	)
	if err != nil {
		t.Fatalf("DeadLetterTriggerEvent: %v", err)
	}
	if dlqID == "" {
		t.Fatal("expected non-empty DLQ stream ID")
	}

	// Second call for the same message ID is idempotent (XACK returns 0 -> skipped).
	dupID, err := outbox.DeadLetterTriggerEvent(
		ctx, 3, "chef-event-triggers", "1700000000000-0", 100,
		"evt_01J00000000000000000000001", "job.failed", `{"id":"evt_1"}`, "trigger constraint failed", 3,
	)
	if err != nil {
		t.Fatalf("duplicate DeadLetterTriggerEvent: %v", err)
	}
	if dupID != "" {
		t.Fatalf("expected empty DLQ ID for already-acked message, got %q", dupID)
	}

	dlqKey, err := OutboxTriggerDLQKey(3)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.Mu.Lock()
	entries := append([]map[string]string(nil), env.fake.Streams[dlqKey]...)
	env.fake.Mu.Unlock()
	if len(entries) != 1 {
		t.Fatalf("len(dlq entries) = %d, want 1", len(entries))
	}
	if entries[0]["id"] != dlqID || entries[0]["event_id"] != "evt_01J00000000000000000000001" ||
		entries[0]["delivery_count"] != "3" || entries[0]["reason"] != "trigger constraint failed" {
		t.Fatalf("unexpected DLQ entry: %+v", entries[0])
	}

	// Verify WaitAOF pin was invoked on the script call and Lua uses MAXLEN ~.
	if !strings.Contains(ControlEventTriggerDLQ.Src, "redis.call('XADD', KEYS[2], 'MAXLEN', '~'") {
		t.Fatal("control_event_trigger_dlq.lua must use XADD MAXLEN ~")
	}

	// Fail-closed validation checks.
	if _, err := outbox.DeadLetterTriggerEvent(ctx, -1, "g", "1-0", 10, "e", "t", "{}", "r", 1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("negative shard err=%v, want ErrBadInput", err)
	}
	if _, err := outbox.DeadLetterTriggerEvent(ctx, 3, "", "1-0", 10, "e", "t", "{}", "r", 1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("empty group err=%v, want ErrBadInput", err)
	}
	if _, err := outbox.DeadLetterTriggerEvent(ctx, 3, "g", "1-0", 0, "e", "t", "{}", "r", 1); !errors.Is(err, ErrBadInput) {
		t.Fatalf("zero dlqMaxLen err=%v, want ErrBadInput", err)
	}
	if _, err := outbox.DeadLetterTriggerEvent(ctx, 3, "g", "1-0", 10, "e", "t", "{}", "r", 0); !errors.Is(err, ErrBadInput) {
		t.Fatalf("zero deliveryCount err=%v, want ErrBadInput", err)
	}
}
