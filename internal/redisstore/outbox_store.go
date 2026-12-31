package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// OutboxStore implements domain.EventOutbox over shard-isolated {ev:<shard>} slots.
type OutboxStore struct {
	pin        SlotClientProvider
	clock      domain.Clock
	shardCount int
	writePin   Pin
}

var _ domain.EventOutbox = (*OutboxStore)(nil)

// NewOutboxStore constructs a shard-routed EventOutbox with an injected shardCount.
func NewOutboxStore(pin SlotClientProvider, clock domain.Clock, shardCount int, writePin Pin) (*OutboxStore, error) {
	if pin == nil {
		return nil, errors.New("redisstore: nil SlotClientProvider")
	}
	if clock == nil {
		return nil, errors.New("redisstore: nil Clock")
	}
	if !domain.ValidEventShardCount(shardCount) {
		return nil, fmt.Errorf("%w: shardCount %d must be between 1 and %d", ErrBadInput, shardCount, domain.EventShardCount)
	}
	if err := writePin.Validate(); err != nil {
		return nil, err
	}
	return &OutboxStore{
		pin:        pin,
		clock:      clock,
		shardCount: shardCount,
		writePin:   writePin,
	}, nil
}

// Append validates event and writes it to its shard's single-slot outbox.
func (s *OutboxStore) Append(ctx context.Context, event domain.Event) error {
	if err := event.Validate(); err != nil {
		return err
	}
	shard := int(event.Shard)
	if shard < 0 || shard >= s.shardCount {
		return fmt.Errorf("%w: shard %d out of [0, %d)", ErrBadInput, shard, s.shardCount)
	}
	itemsKey, err := OutboxItemsKey(shard)
	if err != nil {
		return err
	}
	pendingKey, err := OutboxPendingKey(shard)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(event)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, ControlOutboxAppend,
		[]string{itemsKey, pendingKey},
		[]any{event.ID, string(raw)},
		s.writePin)
	if err != nil {
		return translateControl(err)
	}
	return nil
}

// Pending returns up to limit pending events on shard strictly after afterID.
func (s *OutboxStore) Pending(ctx context.Context, shard int64, afterID string, limit int) ([]domain.Event, error) {
	if shard < 0 || int(shard) >= s.shardCount || limit < 1 {
		return nil, ErrBadInput
	}
	if afterID != "" {
		if err := checkID("after_id", afterID); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	itemsKey, err := OutboxItemsKey(int(shard))
	if err != nil {
		return nil, err
	}
	pendingKey, err := OutboxPendingKey(int(shard))
	if err != nil {
		return nil, err
	}
	c, err := s.pin.Cmdable(ctx, pendingKey)
	if err != nil {
		return nil, err
	}
	start := "-"
	if afterID != "" {
		start = "(" + afterID
	}
	ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:   pendingKey,
		Start: start,
		Stop:  "+",
		ByLex: true,
		Count: int64(limit),
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("redisstore: pending shard %d: %w", shard, err)
	}
	if len(ids) == 0 {
		return []domain.Event{}, nil
	}
	vals, err := c.HMGet(ctx, itemsKey, ids...).Result()
	if err != nil {
		return nil, fmt.Errorf("redisstore: hmget outbox shard %d: %w", shard, err)
	}
	return s.decodePendingEvents(int(shard), ids, vals)
}

func (s *OutboxStore) decodePendingEvents(shard int, ids []string, vals []any) ([]domain.Event, error) {
	events := make([]domain.Event, 0, len(ids))
	_ = shard
	for i, val := range vals {
		raw, ok := val.(string)
		if !ok {
			continue
		}
		var ev domain.Event
		if err := json.Unmarshal([]byte(raw), &ev); err != nil {
			return nil, fmt.Errorf("redisstore: decode event %q: %w", ids[i], err)
		}
		events = append(events, ev)
	}
	return events, nil
}

func outboxBridgeKeys(shard int) ([]string, error) {
	itemsKey, err := OutboxItemsKey(shard)
	if err != nil {
		return nil, err
	}
	pendingKey, err := OutboxPendingKey(shard)
	if err != nil {
		return nil, err
	}
	streamKey, err := OutboxStreamKey(shard)
	if err != nil {
		return nil, err
	}
	metaKey, err := OutboxStreamMetaKey(shard)
	if err != nil {
		return nil, err
	}
	return []string{itemsKey, pendingKey, streamKey, metaKey}, nil
}

// BridgeToStream atomically moves pending events into their shard stream with
// an approximate MAXLEN cap and removes them from the outbox in the same pinned
// single-slot script. Events already bridged by a competing relay are skipped
// idempotently.
func (s *OutboxStore) BridgeToStream(ctx context.Context, shard int, events []domain.Event, streamMaxLen int64) (int64, error) {
	if shard < 0 || shard >= s.shardCount || len(events) == 0 || streamMaxLen < 1 {
		return 0, ErrBadInput
	}
	keys, err := outboxBridgeKeys(shard)
	if err != nil {
		return 0, err
	}
	args := make([]any, 0, 3+len(events)*2)
	args = append(args, s.clock.Now().UnixMilli(), streamMaxLen, len(events))
	for _, event := range events {
		if err := event.Validate(); err != nil {
			return 0, err
		}
		if event.Shard != int64(shard) {
			return 0, fmt.Errorf("%w: event %q shard %d does not match bridge shard %d", ErrBadInput, event.ID, event.Shard, shard)
		}
		args = append(args, event.ID, event.Type)
	}
	reply, err := s.pin.Run(ctx, ControlOutboxBridge, keys, args, s.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	bridged, err := int64Reply(reply)
	if err != nil {
		return 0, err
	}
	if bridged < 0 || bridged > int64(len(events)) {
		return 0, fmt.Errorf("redisstore: invalid bridge count %d for %d events", bridged, len(events))
	}
	return bridged, nil
}

// DeadLetterTriggerEvent atomically acknowledges a failing stream message in
// group and appends it to the same-slot "{ev:<shard>}:trigger_dlq" stream under
// the store's WAITAOF durability pin. Returns "" if the message was already
// acknowledged by another consumer.
func (s *OutboxStore) DeadLetterTriggerEvent(
	ctx context.Context,
	shard int,
	group, messageID string,
	dlqMaxLen int64,
	eventID, eventType, payload, reason string,
	deliveryCount int64,
) (string, error) {
	if shard < 0 || shard >= s.shardCount || group == "" || messageID == "" || dlqMaxLen < 1 || deliveryCount < 1 {
		return "", ErrBadInput
	}
	streamKey, err := OutboxStreamKey(shard)
	if err != nil {
		return "", err
	}
	dlqKey, err := OutboxTriggerDLQKey(shard)
	if err != nil {
		return "", err
	}
	args := []any{
		s.clock.Now().UnixMilli(),
		group,
		messageID,
		dlqMaxLen,
		eventID,
		eventType,
		payload,
		reason,
		deliveryCount,
	}
	reply, err := s.pin.Run(ctx, ControlEventTriggerDLQ, []string{streamKey, dlqKey}, args, s.writePin)
	if err != nil {
		return "", translateControl(err)
	}
	id, ok := reply.(string)
	if !ok {
		return "", fmt.Errorf("redisstore: unexpected trigger dlq reply %T", reply)
	}
	return id, nil
}

// Ack acknowledges and deletes event IDs, grouping by shard to avoid CROSSSLOT.
func (s *OutboxStore) Ack(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	for _, id := range ids {
		if err := checkID("event_id", id); err != nil {
			return fmt.Errorf("%w: %w", ErrBadInput, err)
		}
	}
	// Shard membership is owned by Valkey, not by unbounded process memory. A
	// batch scan over the configured shard count is bounded and also correct
	// after a control-plane restart.
	return s.ackUnknown(ctx, ids)
}

func (s *OutboxStore) ackShard(ctx context.Context, shard int, args []any) (int64, error) {
	itemsKey, err := OutboxItemsKey(shard)
	if err != nil {
		return 0, err
	}
	pendingKey, err := OutboxPendingKey(shard)
	if err != nil {
		return 0, err
	}
	reply, err := s.pin.Run(ctx, ControlOutboxAck, []string{itemsKey, pendingKey}, args, s.writePin)
	if err != nil {
		return 0, translateControl(err)
	}
	return int64Reply(reply)
}

func (s *OutboxStore) ackUnknown(ctx context.Context, unknown []string) error {
	remaining := int64(len(unknown))
	args := make([]any, len(unknown))
	for i, id := range unknown {
		args[i] = id
	}
	for shard := 0; shard < s.shardCount && remaining > 0; shard++ {
		acked, err := s.ackShard(ctx, shard, args)
		if err != nil {
			return err
		}
		remaining -= acked
	}
	return nil
}
