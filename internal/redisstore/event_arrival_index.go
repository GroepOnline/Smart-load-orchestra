package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// EventArrivalIndexKey returns the same-slot insertion-ordered sorted set
// "{tenant:ctl-event}:idx:arrival" tracking event IDs scored by monotonic
// arrival sequence so live subscribers discover newly persisted events even
// when their IDs sort below the current tail or history dedupe floor.
func EventArrivalIndexKey() string {
	return "{tenant:ctl-event}:idx:arrival"
}

// EventArrivalMetaKey returns the same-slot metadata hash
// "{tenant:ctl-event}:arrival:meta" holding the monotonic arrival sequence.
func EventArrivalMetaKey() string {
	return "{tenant:ctl-event}:arrival:meta"
}

// LatestEventArrivalSeq returns the highest persisted event arrival sequence
// recorded in "{tenant:ctl-event}:arrival:meta", or 0 when no arrivals have
// been recorded yet.
func (s *EntityStore) LatestEventArrivalSeq(ctx context.Context) (int64, error) {
	key := EventArrivalMetaKey()
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return 0, err
	}
	raw, err := c.HGet(ctx, key, "seq").Result()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("redisstore: read event arrival seq: %w", err)
	}
	seq, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || seq < 0 {
		return 0, fmt.Errorf("%w: malformed event arrival seq %q", ErrBadInput, raw)
	}
	return seq, nil
}

// ScanEventArrivals returns up to limit event IDs whose arrival sequence is
// strictly greater than afterSeq in ascending arrival order, along with the
// sequence of the last returned event (or afterSeq when empty).
func (s *EntityStore) ScanEventArrivals(ctx context.Context, afterSeq int64, limit int) ([]string, int64, error) {
	if afterSeq < 0 || limit < 1 {
		return nil, afterSeq, ErrBadInput
	}
	key := EventArrivalIndexKey()
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return nil, afterSeq, err
	}
	entries, err := c.ZRangeArgsWithScores(ctx, redis.ZRangeArgs{
		Key:     key,
		Start:   "(" + strconv.FormatInt(afterSeq, 10),
		Stop:    "+inf",
		ByScore: true,
		Offset:  0,
		Count:   int64(limit),
	}).Result()
	if err != nil {
		return nil, afterSeq, fmt.Errorf("redisstore: scan event arrivals: %w", err)
	}
	ids := make([]string, 0, len(entries))
	lastSeq := afterSeq
	for _, entry := range entries {
		id, ok := entry.Member.(string)
		if !ok || id == "" {
			continue
		}
		ids = append(ids, id)
		if seq := int64(entry.Score); seq > lastSeq {
			lastSeq = seq
		}
	}
	return ids, lastSeq, nil
}

// LatestEventID returns the lexicographically highest event ID in the canonical
// event index "{tenant:ctl-event}:idx", or "" when no events are indexed.
func (s *EntityStore) LatestEventID(ctx context.Context) (string, error) {
	idxKey, err := EntityIndexKey(domain.KindEvent)
	if err != nil {
		return "", err
	}
	c, err := s.pin.Cmdable(ctx, idxKey)
	if err != nil {
		return "", err
	}
	ids, err := c.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key:    idxKey,
		Start:  "+",
		Stop:   "-",
		ByLex:  true,
		Rev:    true,
		Offset: 0,
		Count:  1,
	}).Result()
	if err != nil {
		return "", fmt.Errorf("redisstore: read latest event id: %w", err)
	}
	if len(ids) == 0 {
		return "", nil
	}
	return ids[0], nil
}
