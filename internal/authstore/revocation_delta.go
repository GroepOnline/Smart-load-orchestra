package authstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/redis/go-redis/v9"
)

// ReadChanges fetches up to count incremental mutation events from {auth}:revocation:changes
// strictly after lastID. When lastID is empty or has been trimmed out of the bounded stream
// window, gap is returned as true so the caller can fall back to a full Snapshot.
func (s *ValkeyRevocationStore) ReadChanges(ctx context.Context, lastID string, count int) (events []auth.RevocationChange, nextID string, gap bool, err error) {
	if s == nil || s.slots == nil {
		return nil, lastID, false, errors.New("auth: revocation store is not initialized")
	}
	lastID = strings.TrimSpace(lastID)
	if lastID == "" {
		return nil, "", true, nil
	}
	if count <= 0 {
		count = auth.DefaultRevocationDeltaBatch
	}
	opCtx, cancel := s.withTimeout(ctx)
	defer cancel()

	client, err := s.slots.Cmdable(opCtx, RevocationChangesKey)
	if err != nil {
		return nil, lastID, false, fmt.Errorf("auth: resolve revocation changes slot: %w", err)
	}

	if lastID == auth.RevocationStreamZeroID {
		return readChangesFromZero(opCtx, client, count)
	}
	return readChangesAfterID(opCtx, client, lastID, count)
}

func readChangesFromZero(ctx context.Context, client redis.Cmdable, count int) ([]auth.RevocationChange, string, bool, error) {
	msgs, rangeErr := client.XRangeN(ctx, RevocationChangesKey, "-", "+", int64(count)).Result()
	if rangeErr != nil && !errors.Is(rangeErr, redis.Nil) {
		return nil, auth.RevocationStreamZeroID, false, fmt.Errorf("auth: read revocation changes: %w", rangeErr)
	}
	if len(msgs) == 0 {
		return nil, auth.RevocationStreamZeroID, false, nil
	}
	parsed, parseErr := parseRevocationChanges(msgs)
	if parseErr != nil {
		return nil, auth.RevocationStreamZeroID, true, nil //nolint:nilerr // signal full resync on unparseable delta stream
	}
	return parsed, msgs[len(msgs)-1].ID, false, nil
}

func readChangesAfterID(ctx context.Context, client redis.Cmdable, lastID string, count int) ([]auth.RevocationChange, string, bool, error) {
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

func parseStreamHeadID(cmd *redis.XMessageSliceCmd) (string, error) {
	msgs, err := cmd.Result()
	if errors.Is(err, redis.Nil) {
		return auth.RevocationStreamZeroID, nil
	}
	if err != nil {
		return "", fmt.Errorf("auth: read revocation stream head: %w", err)
	}
	if len(msgs) == 0 {
		return auth.RevocationStreamZeroID, nil
	}
	return msgs[0].ID, nil
}

func parseRevocationChanges(msgs []redis.XMessage) ([]auth.RevocationChange, error) {
	out := make([]auth.RevocationChange, 0, len(msgs))
	for _, msg := range msgs {
		ev, err := parseRevocationChange(msg)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, nil
}

func parseRevocationChange(msg redis.XMessage) (auth.RevocationChange, error) {
	ep, err := streamInt64Field(msg.Values, "ep")
	if err != nil {
		return auth.RevocationChange{}, fmt.Errorf("stream %s missing ep: %w", msg.ID, err)
	}
	op := auth.RevocationChangeOp(streamStringField(msg.Values, "op"))
	key := streamStringField(msg.Values, "k")
	if key == "" {
		return auth.RevocationChange{}, fmt.Errorf("stream %s missing key", msg.ID)
	}

	ev := auth.RevocationChange{
		ID:          msg.ID,
		Epoch:       ep,
		Op:          op,
		Key:         key,
		EvictedKey:  streamStringField(msg.Values, "ek"),
		EvictedType: streamStringField(msg.Values, "et"),
	}

	switch op {
	case auth.RevocationOpSubjectSet:
		expMs, err := streamInt64Field(msg.Values, "exp")
		if err != nil {
			return auth.RevocationChange{}, fmt.Errorf("stream %s missing exp: %w", msg.ID, err)
		}
		es, _ := streamInt64Field(msg.Values, "es")
		en, _ := streamInt64Field(msg.Values, "en")
		ev.ExpiresAt = time.UnixMilli(expMs).UTC()
		ev.EventAt = decodeEventTimestamp(es, en)
	case auth.RevocationOpSubjectDel:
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
	case auth.RevocationOpJTISet:
		expMs, err := streamInt64Field(msg.Values, "exp")
		if err != nil {
			return auth.RevocationChange{}, fmt.Errorf("stream %s missing exp: %w", msg.ID, err)
		}
		ev.ExpiresAt = time.UnixMilli(expMs).UTC()
	default:
		return auth.RevocationChange{}, fmt.Errorf("stream %s unknown op %q", msg.ID, op)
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
