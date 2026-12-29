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
func (s *eventIndexStore) LatestEventArrivalSeq(ctx context.Context) (int64, error) {
	key := EventArrivalMetaKey()
	c, err := s.store.pin.Cmdable(ctx, key)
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

const eventArrivalIndexBackfillMarkerVersion = "1"

// EventArrivalEntry pairs one event ID with its monotonic server-assigned
// ingestion sequence in "{tenant:ctl-event}:idx:arrival".
type EventArrivalEntry struct {
	ID  string
	Seq int64
}

// EventArrivalIndexMigrationReport summarizes one startup backfill pass for
// the same-slot monotonic event arrival sequence index.
type EventArrivalIndexMigrationReport struct {
	ScannedEvents    int
	IndexedEvents    int
	AlreadyCompleted bool
}

// EventArrivalIndexBackfillCompleteKey returns the same-slot durable
// completion marker for the one-time event arrival-sequence startup backfill.
func EventArrivalIndexBackfillCompleteKey() string {
	return "{tenant:ctl-event}:idx-arrival-backfill-complete"
}

// EventArrivalIndexBackfillCompleted reports whether the durable event
// arrival-sequence startup backfill completion marker is present and valid.
func (s *eventIndexStore) EventArrivalIndexBackfillCompleted(ctx context.Context) (bool, error) {
	key := EventArrivalIndexBackfillCompleteKey()
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read event arrival index backfill completion: %w", err)
	}
	if raw == eventArrivalIndexBackfillMarkerVersion {
		return true, nil
	}
	return false, fmt.Errorf("%w: malformed event arrival index backfill completion marker", ErrBadInput)
}

// ScanEventArrivalEntries returns up to limit event arrival entries whose
// sequence is strictly greater than afterSeq in ascending sequence order.
func (s *eventIndexStore) ScanEventArrivalEntries(ctx context.Context, afterSeq int64, limit int) ([]EventArrivalEntry, error) {
	if afterSeq < 0 || limit < 1 {
		return nil, ErrBadInput
	}
	key := EventArrivalIndexKey()
	c, err := s.store.pin.Cmdable(ctx, key)
	if err != nil {
		return nil, err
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
		return nil, fmt.Errorf("redisstore: scan event arrivals: %w", err)
	}
	out := make([]EventArrivalEntry, 0, len(entries))
	for _, entry := range entries {
		id, ok := entry.Member.(string)
		if !ok || id == "" {
			continue
		}
		seq := int64(entry.Score)
		if seq <= afterSeq {
			return nil, fmt.Errorf("%w: non-advancing event arrival seq %d after %d", ErrBadInput, seq, afterSeq)
		}
		out = append(out, EventArrivalEntry{ID: id, Seq: seq})
	}
	return out, nil
}

// ScanEventArrivals returns up to limit event IDs whose arrival sequence is
// strictly greater than afterSeq in ascending arrival order, along with the
// sequence of the last returned event (or afterSeq when empty).
func (s *eventIndexStore) ScanEventArrivals(ctx context.Context, afterSeq int64, limit int) ([]string, int64, error) {
	entries, err := s.store.ScanEventArrivalEntries(ctx, afterSeq, limit)
	if err != nil {
		return nil, afterSeq, err
	}
	ids := make([]string, 0, len(entries))
	lastSeq := afterSeq
	for _, entry := range entries {
		ids = append(ids, entry.ID)
		if entry.Seq > lastSeq {
			lastSeq = entry.Seq
		}
	}
	return ids, lastSeq, nil
}

// BackfillEventArrivalIndex performs a one-time idempotent startup backfill
// assigning monotonic arrival sequence numbers in "{tenant:ctl-event}:idx:arrival"
// for pre-existing events not yet indexed, then writes the durable completion
// marker in the same slot.
func (s *eventIndexStore) BackfillEventArrivalIndex(ctx context.Context, scanLimit int) (EventArrivalIndexMigrationReport, error) {
	var report EventArrivalIndexMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	completed, err := s.store.EventArrivalIndexBackfillCompleted(ctx)
	if err != nil {
		return report, err
	}
	if completed {
		report.AlreadyCompleted = true
		return report, nil
	}
	cursor := ""
	for {
		raws, next, err := s.store.Scan(ctx, domain.KindEvent, cursor, scanLimit)
		if err != nil {
			return report, err
		}
		for _, raw := range raws {
			report.ScannedEvents++
			id, err := extractPayloadID(raw)
			if err != nil {
				return report, err
			}
			entKey, err := EntitySlotKey(domain.KindEvent, id)
			if err != nil {
				return report, err
			}
			reply, err := s.store.pin.Run(ctx, ControlEventArrivalBackfillEntry,
				[]string{entKey, EventArrivalIndexKey(), EventArrivalMetaKey()},
				[]any{id},
				s.store.writePin)
			if err != nil {
				return report, translateControl(err)
			}
			indexed, err := int64Reply(reply)
			if err != nil {
				return report, err
			}
			if indexed == 1 {
				report.IndexedEvents++
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	completeKey := EventArrivalIndexBackfillCompleteKey()
	if _, err := s.store.pin.Run(ctx, ControlEventArrivalBackfillComplete, []string{completeKey}, nil, s.store.writePin); err != nil {
		return report, translateControl(err)
	}
	return report, nil
}

// EventRetentionFloor describes the durable retention watermark recorded in
// "{tenant:ctl-event}:arrival:meta" whenever the retention sweeper prunes events.
type EventRetentionFloor struct {
	FloorSeq  int64
	FloorID   string
	UpdatedMs int64
}

// EventRetentionFloor returns the durable event retention watermark recorded
// in "{tenant:ctl-event}:arrival:meta", or the zero value when no events have
// been pruned yet.
func (s *EntityStore) EventRetentionFloor(ctx context.Context) (EventRetentionFloor, error) {
	key := EventArrivalMetaKey()
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return EventRetentionFloor{}, err
	}
	vals, err := c.HMGet(ctx, key, "retention_floor_seq", "retention_floor_id", "retention_updated_ms").Result()
	if err != nil {
		return EventRetentionFloor{}, fmt.Errorf("redisstore: read event retention floor: %w", err)
	}
	if len(vals) != 3 {
		return EventRetentionFloor{}, fmt.Errorf("%w: unexpected event retention floor reply length %d", ErrBadInput, len(vals))
	}
	var out EventRetentionFloor
	if vals[0] != nil {
		raw, ok := vals[0].(string)
		if !ok {
			return EventRetentionFloor{}, fmt.Errorf("%w: malformed event retention floor seq", ErrBadInput)
		}
		seq, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || seq < 0 {
			return EventRetentionFloor{}, fmt.Errorf("%w: malformed event retention floor seq %q", ErrBadInput, raw)
		}
		out.FloorSeq = seq
	}
	if vals[1] != nil {
		id, ok := vals[1].(string)
		if !ok {
			return EventRetentionFloor{}, fmt.Errorf("%w: malformed event retention floor id", ErrBadInput)
		}
		out.FloorID = id
	}
	if vals[2] != nil {
		raw, ok := vals[2].(string)
		if !ok {
			return EventRetentionFloor{}, fmt.Errorf("%w: malformed event retention updated_ms", ErrBadInput)
		}
		ms, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || ms < 0 {
			return EventRetentionFloor{}, fmt.Errorf("%w: malformed event retention updated_ms %q", ErrBadInput, raw)
		}
		out.UpdatedMs = ms
	}
	return out, nil
}

// LatestEventID returns the lexicographically highest event ID in the canonical
// event index "{tenant:ctl-event}:idx", or "" when no events are indexed.
func (s *eventIndexStore) LatestEventID(ctx context.Context) (string, error) {
	idxKey, err := EntityIndexKey(domain.KindEvent)
	if err != nil {
		return "", err
	}
	c, err := s.store.pin.Cmdable(ctx, idxKey)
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
