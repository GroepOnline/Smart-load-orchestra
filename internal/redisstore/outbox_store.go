package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// OutboxStore implements domain.EventOutbox over shard-isolated {ev:<shard>} slots.
type OutboxStore struct {
	pin        SlotClientProvider
	clock      domain.Clock
	shardCount int
	writePin   Pin

	mu     sync.RWMutex
	shards map[string]int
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
	if shardCount < 1 {
		return nil, fmt.Errorf("%w: shardCount %d must be >= 1", ErrBadInput, shardCount)
	}
	if err := writePin.validate(); err != nil {
		return nil, err
	}
	return &OutboxStore{
		pin:        pin,
		clock:      clock,
		shardCount: shardCount,
		writePin:   writePin,
		shards:     make(map[string]int),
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
	s.mu.Lock()
	s.shards[event.ID] = shard
	s.mu.Unlock()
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
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, val := range vals {
		raw, ok := val.(string)
		if !ok {
			continue
		}
		var ev domain.Event
		if err := json.Unmarshal([]byte(raw), &ev); err != nil {
			return nil, fmt.Errorf("redisstore: decode event %q: %w", ids[i], err)
		}
		s.shards[ev.ID] = shard
		events = append(events, ev)
	}
	return events, nil
}

// Ack acknowledges and deletes event IDs, grouping by shard to avoid CROSSSLOT.
func (s *OutboxStore) Ack(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	byShard := make(map[int][]any)
	var unknown []string
	s.mu.RLock()
	for _, id := range ids {
		if err := checkID("event_id", id); err != nil {
			s.mu.RUnlock()
			return fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		if shard, ok := s.shards[id]; ok {
			byShard[shard] = append(byShard[shard], id)
		} else {
			unknown = append(unknown, id)
		}
	}
	s.mu.RUnlock()

	for shard, args := range byShard {
		if _, err := s.ackShard(ctx, shard, args); err != nil {
			return err
		}
	}
	if len(unknown) > 0 {
		if err := s.ackUnknown(ctx, unknown); err != nil {
			return err
		}
	}
	s.mu.Lock()
	for _, id := range ids {
		delete(s.shards, id)
	}
	s.mu.Unlock()
	return nil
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
