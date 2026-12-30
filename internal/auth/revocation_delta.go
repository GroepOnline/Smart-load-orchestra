package auth

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// RevocationChangeOp identifies the mutation encoded in a {auth}:revocation:changes stream entry.
type RevocationChangeOp string

const (
	// RevocationOpSubjectSet records a subject revocation upsert (and resume-watermark removal).
	RevocationOpSubjectSet RevocationChangeOp = "sub_set"
	// RevocationOpSubjectDel records a subject unrevocation and/or resume-watermark update.
	RevocationOpSubjectDel RevocationChangeOp = "sub_del"
	// RevocationOpJTISet records a JTI/SID revocation upsert.
	RevocationOpJTISet RevocationChangeOp = "jti_set"

	revocationStreamZeroID      = "0-0"
	defaultRevocationDeltaBatch = 256
)

// RevocationChange represents one incremental mutation read from {auth}:revocation:changes.
type RevocationChange struct {
	ID              string
	Epoch           int64
	Op              RevocationChangeOp
	Key             string
	ExpiresAt       time.Time
	EventAt         time.Time
	Cleared         bool
	HasResume       bool
	ResumeExpiresAt time.Time
	ResumeEventAt   time.Time
	EvictedKey      string
	EvictedType     string
}

// ReadChanges fetches up to count incremental mutation events from {auth}:revocation:changes
// strictly after lastID. When lastID is empty or has been trimmed out of the bounded stream
// window, gap is returned as true so the caller can fall back to a full Snapshot.
func (s *ValkeyRevocationStore) ReadChanges(ctx context.Context, lastID string, count int) (events []RevocationChange, nextID string, gap bool, err error) {
	if s == nil || s.slots == nil {
		return nil, lastID, false, errors.New("auth: revocation store is not initialized")
	}
	lastID = strings.TrimSpace(lastID)
	if lastID == "" {
		return nil, "", true, nil
	}
	if count <= 0 {
		count = defaultRevocationDeltaBatch
	}
	opCtx, cancel := s.withTimeout(ctx)
	defer cancel()

	client, err := s.slots.Cmdable(opCtx, RevocationChangesKey)
	if err != nil {
		return nil, lastID, false, fmt.Errorf("auth: resolve revocation changes slot: %w", err)
	}

	if lastID == revocationStreamZeroID {
		return readChangesFromZero(opCtx, client, count)
	}
	return readChangesAfterID(opCtx, client, lastID, count)
}

func readChangesFromZero(ctx context.Context, client redis.Cmdable, count int) ([]RevocationChange, string, bool, error) {
	msgs, rangeErr := client.XRangeN(ctx, RevocationChangesKey, "-", "+", int64(count)).Result()
	if rangeErr != nil && !errors.Is(rangeErr, redis.Nil) {
		return nil, revocationStreamZeroID, false, fmt.Errorf("auth: read revocation changes: %w", rangeErr)
	}
	if len(msgs) == 0 {
		return nil, revocationStreamZeroID, false, nil
	}
	parsed, parseErr := parseRevocationChanges(msgs)
	if parseErr != nil {
		return nil, revocationStreamZeroID, true, nil //nolint:nilerr // signal full resync on unparseable delta stream
	}
	return parsed, msgs[len(msgs)-1].ID, false, nil
}

func readChangesAfterID(ctx context.Context, client redis.Cmdable, lastID string, count int) ([]RevocationChange, string, bool, error) {
	// Inclusive XRANGE from lastID with count+1 entries verifies that lastID is still
	// retained inside the bounded stream window without an extra round-trip.
	msgs, rangeErr := client.XRangeN(ctx, RevocationChangesKey, lastID, "+", int64(count+1)).Result()
	if rangeErr != nil && !errors.Is(rangeErr, redis.Nil) {
		return nil, lastID, false, fmt.Errorf("auth: read revocation changes: %w", rangeErr)
	}
	if len(msgs) == 0 || msgs[0].ID != lastID {
		return nil, lastID, true, nil
	}
	deltaMsgs := msgs[1:]
	if len(deltaMsgs) == 0 {
		return nil, lastID, false, nil
	}
	parsed, parseErr := parseRevocationChanges(deltaMsgs)
	if parseErr != nil {
		return nil, lastID, true, nil //nolint:nilerr // signal full resync on unparseable delta stream
	}
	return parsed, deltaMsgs[len(deltaMsgs)-1].ID, false, nil
}

// ApplyDelta applies incremental revocation mutations in place under d.mu.Lock()
// without reallocating the subjects, resumedAt, or jtis maps. It enforces eventAt
// ordering and prunes expired entries.
func (d *RevocationDenylist) ApplyDelta(events []RevocationChange) {
	if d == nil || len(events) == 0 {
		return
	}
	now := d.now()

	d.mu.Lock()
	defer d.mu.Unlock()
	for i := range events {
		d.applyChangeLocked(&events[i], now)
	}
	d.pruneLocked(now)
}

func (d *RevocationDenylist) applyChangeLocked(ev *RevocationChange, now time.Time) {
	if ev.EvictedKey != "" {
		switch ev.EvictedType {
		case "sub":
			delete(d.subjects, ev.EvictedKey)
		case "jti":
			delete(d.jtis, ev.EvictedKey)
		case "res":
			delete(d.resumedAt, ev.EvictedKey)
		}
	}

	switch ev.Op {
	case RevocationOpSubjectSet:
		d.applySubjectSetLocked(ev, now)
	case RevocationOpSubjectDel:
		d.applySubjectDelLocked(ev, now)
	case RevocationOpJTISet:
		d.applyJTISetLocked(ev, now)
	}
}

func (d *RevocationDenylist) applySubjectSetLocked(ev *RevocationChange, now time.Time) {
	if ev.Key == "" {
		return
	}
	if !now.Before(ev.ExpiresAt) {
		if prev, exists := d.subjects[ev.Key]; exists && !now.Before(prev.expiresAt) {
			delete(d.subjects, ev.Key)
		}
		return
	}
	if resumed, exists := d.resumedAt[ev.Key]; exists && now.Before(resumed.expiresAt) &&
		!ev.EventAt.IsZero() && !resumed.eventAt.IsZero() && ev.EventAt.Before(resumed.eventAt) {
		return
	}
	if prev, exists := d.subjects[ev.Key]; exists && now.Before(prev.expiresAt) {
		if ev.ExpiresAt.After(prev.expiresAt) {
			prev.expiresAt = ev.ExpiresAt
		}
		if ev.EventAt.After(prev.eventAt) {
			prev.eventAt = ev.EventAt
		}
		d.subjects[ev.Key] = prev
	} else {
		d.subjects[ev.Key] = subjectRevocationEntry{
			expiresAt: ev.ExpiresAt,
			eventAt:   ev.EventAt,
		}
	}
	delete(d.resumedAt, ev.Key)
}

func (d *RevocationDenylist) applySubjectDelLocked(ev *RevocationChange, now time.Time) {
	if ev.Key == "" {
		return
	}
	if ev.Cleared {
		if entry, exists := d.subjects[ev.Key]; exists {
			if ev.EventAt.IsZero() || entry.eventAt.IsZero() || !ev.EventAt.Before(entry.eventAt) {
				delete(d.subjects, ev.Key)
			}
		}
	}
	if ev.HasResume && now.Before(ev.ResumeExpiresAt) {
		d.applyResumeWatermarkDeltaLocked(ev, now)
	}
}

func (d *RevocationDenylist) applyResumeWatermarkDeltaLocked(ev *RevocationChange, now time.Time) {
	prev, exists := d.resumedAt[ev.Key]
	if !exists || !now.Before(prev.expiresAt) {
		d.resumedAt[ev.Key] = subjectRevocationEntry{
			expiresAt: ev.ResumeExpiresAt,
			eventAt:   ev.ResumeEventAt,
		}
		return
	}
	if !ev.ResumeEventAt.IsZero() && !prev.eventAt.IsZero() && ev.ResumeEventAt.Before(prev.eventAt) {
		return
	}
	if ev.ResumeExpiresAt.After(prev.expiresAt) {
		prev.expiresAt = ev.ResumeExpiresAt
	}
	if ev.ResumeEventAt.After(prev.eventAt) {
		prev.eventAt = ev.ResumeEventAt
	}
	d.resumedAt[ev.Key] = prev
}

func (d *RevocationDenylist) applyJTISetLocked(ev *RevocationChange, now time.Time) {
	if ev.Key == "" || !now.Before(ev.ExpiresAt) {
		return
	}
	if prev, exists := d.jtis[ev.Key]; !exists || !now.Before(prev) || ev.ExpiresAt.After(prev) {
		d.jtis[ev.Key] = ev.ExpiresAt
	}
}

func parseStreamHeadID(cmd *redis.XMessageSliceCmd) (string, error) {
	msgs, err := cmd.Result()
	if errors.Is(err, redis.Nil) {
		return revocationStreamZeroID, nil
	}
	if err != nil {
		return "", fmt.Errorf("auth: read revocation stream head: %w", err)
	}
	if len(msgs) == 0 {
		return revocationStreamZeroID, nil
	}
	return msgs[0].ID, nil
}

func parseRevocationChanges(msgs []redis.XMessage) ([]RevocationChange, error) {
	out := make([]RevocationChange, 0, len(msgs))
	for _, msg := range msgs {
		ev, err := parseRevocationChange(msg)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, nil
}

func parseRevocationChange(msg redis.XMessage) (RevocationChange, error) {
	ep, err := streamInt64Field(msg.Values, "ep")
	if err != nil {
		return RevocationChange{}, fmt.Errorf("stream %s missing ep: %w", msg.ID, err)
	}
	op := RevocationChangeOp(streamStringField(msg.Values, "op"))
	key := streamStringField(msg.Values, "k")
	if key == "" {
		return RevocationChange{}, fmt.Errorf("stream %s missing key", msg.ID)
	}

	ev := RevocationChange{
		ID:          msg.ID,
		Epoch:       ep,
		Op:          op,
		Key:         key,
		EvictedKey:  streamStringField(msg.Values, "ek"),
		EvictedType: streamStringField(msg.Values, "et"),
	}

	switch op {
	case RevocationOpSubjectSet:
		expMs, err := streamInt64Field(msg.Values, "exp")
		if err != nil {
			return RevocationChange{}, fmt.Errorf("stream %s missing exp: %w", msg.ID, err)
		}
		es, _ := streamInt64Field(msg.Values, "es")
		en, _ := streamInt64Field(msg.Values, "en")
		ev.ExpiresAt = time.UnixMilli(expMs).UTC()
		ev.EventAt = decodeEventTimestamp(es, en)
	case RevocationOpSubjectDel:
		ev.Cleared = streamStringField(msg.Values, "cl") == "1"
		es, _ := streamInt64Field(msg.Values, "es")
		en, _ := streamInt64Field(msg.Values, "en")
		ev.EventAt = decodeEventTimestamp(es, en)
		if rexpMs, err := streamInt64Field(msg.Values, "rexp"); err == nil {
			res, _ := streamInt64Field(msg.Values, "res")
			ren, _ := streamInt64Field(msg.Values, "ren")
			ev.HasResume = true
			ev.ResumeExpiresAt = time.UnixMilli(rexpMs).UTC()
			ev.ResumeEventAt = decodeEventTimestamp(res, ren)
		}
	case RevocationOpJTISet:
		expMs, err := streamInt64Field(msg.Values, "exp")
		if err != nil {
			return RevocationChange{}, fmt.Errorf("stream %s missing exp: %w", msg.ID, err)
		}
		ev.ExpiresAt = time.UnixMilli(expMs).UTC()
	default:
		return RevocationChange{}, fmt.Errorf("stream %s unknown op %q", msg.ID, op)
	}
	return ev, nil
}

func decodeEventTimestamp(sec, nsec int64) time.Time {
	if sec == 0 && nsec == 0 {
		return time.Time{}
	}
	return time.Unix(sec, nsec).UTC()
}

func streamStringField(vals map[string]any, field string) string {
	raw, ok := vals[field]
	if !ok || raw == nil {
		return ""
	}
	switch v := raw.(type) {
	case string:
		return v
	case []byte:
		return string(v)
	default:
		return fmt.Sprint(v)
	}
}

func streamInt64Field(vals map[string]any, field string) (int64, error) {
	raw, ok := vals[field]
	if !ok || raw == nil {
		return 0, fmt.Errorf("field %q missing", field)
	}
	switch v := raw.(type) {
	case int64:
		return v, nil
	case int:
		return int64(v), nil
	case string:
		return strconv.ParseInt(strings.TrimSpace(v), 10, 64)
	case []byte:
		return strconv.ParseInt(strings.TrimSpace(string(v)), 10, 64)
	default:
		return 0, fmt.Errorf("field %q unexpected type %T", field, raw)
	}
}
