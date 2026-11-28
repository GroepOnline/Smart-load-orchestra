package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// IdempotencyOutcome identifies the Phase 1 result of an Idempotency-Key check.
type IdempotencyOutcome string

const (
	// IdemStarted indicates a fresh inflight lock was acquired.
	IdemStarted IdempotencyOutcome = "STARTED"
	// IdemRecover indicates a prior inflight lock expired and may have completed Phase 2.
	IdemRecover IdempotencyOutcome = "RECOVER"
	// IdemReplay indicates a completed DONE record was replayed.
	IdemReplay IdempotencyOutcome = "REPLAY"
)

// IdempotencyRecord captures the Phase 1 saga result.
type IdempotencyRecord struct {
	Outcome    IdempotencyOutcome
	ResourceID string
	PoolID     string
	StatusCode int
	ETag       string
	Body       []byte
}

// IdempotencyStore implements the 2-phase Idempotency-Key saga in {tenant:<tid>}.
type IdempotencyStore struct {
	pin      DurabilityPin
	clock    domain.Clock
	writePin Pin
}

// NewIdempotencyStore constructs an IdempotencyStore backed by pin and clock.
func NewIdempotencyStore(pin DurabilityPin, clock domain.Clock, writePin Pin) (*IdempotencyStore, error) {
	if pin == nil {
		return nil, errors.New("redisstore: nil DurabilityPin")
	}
	if clock == nil {
		return nil, errors.New("redisstore: nil Clock")
	}
	if err := writePin.validate(); err != nil {
		return nil, err
	}
	return &IdempotencyStore{pin: pin, clock: clock, writePin: writePin}, nil
}

func (s *IdempotencyStore) nowMs() int64 { return s.clock.Now().UnixMilli() }

// Begin executes Phase 1 in {tenant:<tid>}.
func (s *IdempotencyStore) Begin(ctx context.Context, tenantID, scopedKey, reqHash, resourceID, poolID string, ttl time.Duration) (IdempotencyRecord, error) {
	if reqHash == "" || ttl < time.Millisecond {
		return IdempotencyRecord{}, ErrBadInput
	}
	key, err := IdempotencySlotKey(tenantID, scopedKey)
	if err != nil {
		return IdempotencyRecord{}, err
	}
	reply, err := s.pin.Run(ctx, ControlIdemBegin,
		[]string{key},
		[]any{s.nowMs(), ttl.Milliseconds(), reqHash, resourceID, poolID},
		s.writePin)
	if err != nil {
		return IdempotencyRecord{}, translateControl(err)
	}
	return decodeIdemBegin(reply)
}

func decodeIdemBegin(reply any) (IdempotencyRecord, error) {
	items, ok := reply.([]interface{})
	if !ok || len(items) < 1 {
		return IdempotencyRecord{}, fmt.Errorf("redisstore: malformed idem begin reply %T", reply)
	}
	kind, ok := items[0].(string)
	if !ok {
		return IdempotencyRecord{}, fmt.Errorf("redisstore: malformed idem outcome %T", items[0])
	}
	switch IdempotencyOutcome(kind) {
	case IdemStarted, IdemRecover:
		if len(items) < 3 {
			return IdempotencyRecord{}, fmt.Errorf("redisstore: truncated idem reply len=%d", len(items))
		}
		resID, ok := items[1].(string)
		if !ok {
			return IdempotencyRecord{}, fmt.Errorf("redisstore: malformed idem resource_id %T", items[1])
		}
		poolID, ok := items[2].(string)
		if !ok {
			return IdempotencyRecord{}, fmt.Errorf("redisstore: malformed idem pool_id %T", items[2])
		}
		return IdempotencyRecord{Outcome: IdempotencyOutcome(kind), ResourceID: resID, PoolID: poolID}, nil
	case IdemReplay:
		if len(items) < 4 {
			return IdempotencyRecord{}, fmt.Errorf("redisstore: truncated idem replay len=%d", len(items))
		}
		statusStr, ok := items[1].(string)
		if !ok {
			return IdempotencyRecord{}, fmt.Errorf("redisstore: malformed idem status %T", items[1])
		}
		status, err := strconv.Atoi(statusStr)
		if err != nil {
			return IdempotencyRecord{}, fmt.Errorf("redisstore: invalid idem status %q", statusStr)
		}
		etag, ok := items[2].(string)
		if !ok {
			return IdempotencyRecord{}, fmt.Errorf("redisstore: malformed idem etag %T", items[2])
		}
		body, ok := items[3].(string)
		if !ok {
			return IdempotencyRecord{}, fmt.Errorf("redisstore: malformed idem body %T", items[3])
		}
		return IdempotencyRecord{
			Outcome:    IdemReplay,
			StatusCode: status,
			ETag:       etag,
			Body:       []byte(body),
		}, nil
	default:
		return IdempotencyRecord{}, fmt.Errorf("redisstore: unknown idem outcome %q", kind)
	}
}

// Commit executes Phase 3 in {tenant:<tid>}, marking the saga DONE for ttl.
func (s *IdempotencyStore) Commit(ctx context.Context, tenantID, scopedKey, reqHash string, status int, etag string, body []byte, ttl time.Duration) error {
	if reqHash == "" || status < 100 || ttl < time.Millisecond {
		return ErrBadInput
	}
	key, err := IdempotencySlotKey(tenantID, scopedKey)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, ControlIdemCommit,
		[]string{key},
		[]any{s.nowMs(), ttl.Milliseconds(), reqHash, strconv.Itoa(status), etag, string(body)},
		s.writePin)
	return translateControl(err)
}

// Abort removes an inflight lock when validation or preconditions fail before side effects.
func (s *IdempotencyStore) Abort(ctx context.Context, tenantID, scopedKey, reqHash string) error {
	if reqHash == "" {
		return ErrBadInput
	}
	key, err := IdempotencySlotKey(tenantID, scopedKey)
	if err != nil {
		return err
	}
	_, err = s.pin.Run(ctx, ControlIdemAbort,
		[]string{key},
		[]any{reqHash},
		s.writePin)
	return translateControl(err)
}
