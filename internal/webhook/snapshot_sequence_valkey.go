package webhook

import (
	"context"
	"crypto/sha1" //nolint:gosec // Redis EVALSHA protocol requires SHA-1 script digest
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

//go:embed lua/snapshot_sequence_next.lua
var snapshotSequenceNextLua string

var scriptSnapshotSequenceNext = func() *redisstore.Script {
	sum := sha1.Sum([]byte(snapshotSequenceNextLua)) //nolint:gosec // Redis EVALSHA protocol requires SHA-1 script digest
	return &redisstore.Script{
		Name: "snapshot_sequence_next",
		Src:  snapshotSequenceNextLua,
		SHA:  hex.EncodeToString(sum[:]),
	}
}()

// SnapshotSequenceKey returns the single hash-tagged Valkey key
// "{tenant:snapshot}:seq:<provider>:<scope_key>".
func SnapshotSequenceKey(provider, scopeKey string) (string, error) {
	if err := validateSnapshotKeyPart("provider", provider); err != nil {
		return "", err
	}
	if err := validateSnapshotKeyPart("scope_key", scopeKey); err != nil {
		return "", err
	}
	return "{tenant:snapshot}:seq:" + provider + ":" + scopeKey, nil
}

func validateSnapshotKeyPart(label, value string) error {
	if value == "" || strings.TrimSpace(value) != value {
		return fmt.Errorf("webhook: invalid snapshot sequence %s %q", label, value)
	}
	if strings.ContainsAny(value, "{}* \t\r\n") || strings.ContainsFunc(value, unicode.IsControl) {
		return fmt.Errorf("webhook: invalid snapshot sequence %s %q", label, value)
	}
	return nil
}

// ValkeySequenceAllocator atomically allocates strictly monotonic snapshot
// sequence IDs per (provider, scope_key) in Valkey using max(last_seq + 1, now_ms)
// and honoring WaitAOF durability pins.
type ValkeySequenceAllocator struct {
	pin      redisstore.DurabilityPin
	writePin redisstore.Pin
}

var _ SequenceAllocator = (*ValkeySequenceAllocator)(nil)

// NewValkeySequenceAllocator constructs a ValkeySequenceAllocator backed by pin
// and writePin.
func NewValkeySequenceAllocator(pin redisstore.DurabilityPin, writePin redisstore.Pin) (*ValkeySequenceAllocator, error) {
	if pin == nil {
		return nil, errors.New("webhook: nil DurabilityPin")
	}
	if err := writePin.Validate(); err != nil {
		return nil, err
	}
	return &ValkeySequenceAllocator{
		pin:      pin,
		writePin: writePin,
	}, nil
}

// NextSequence atomically allocates and persists the next strictly monotonic
// sequence_id for (provider, scopeKey) in Valkey.
func (a *ValkeySequenceAllocator) NextSequence(ctx context.Context, provider, scopeKey string, now time.Time) (int64, error) {
	if a == nil || a.pin == nil {
		return 0, errors.New("webhook: nil ValkeySequenceAllocator")
	}
	key, err := SnapshotSequenceKey(provider, scopeKey)
	if err != nil {
		return 0, err
	}
	nowMs := max(now.UTC().UnixMilli(), 1)
	reply, err := a.pin.Run(ctx, scriptSnapshotSequenceNext, []string{key}, []any{nowMs}, a.writePin)
	if err != nil {
		return 0, fmt.Errorf("webhook: allocate snapshot sequence %q: %w", key, err)
	}
	seq, err := parseSequenceReply(reply)
	if err != nil {
		return 0, fmt.Errorf("webhook: allocate snapshot sequence %q: %w", key, err)
	}
	return seq, nil
}

func parseSequenceReply(reply any) (int64, error) {
	switch v := reply.(type) {
	case int64:
		if v < 1 {
			return 0, fmt.Errorf("non-positive sequence %d", v)
		}
		return v, nil
	case int:
		if v < 1 {
			return 0, fmt.Errorf("non-positive sequence %d", v)
		}
		return int64(v), nil
	case string:
		parsed, err := strconv.ParseInt(v, 10, 64)
		if err != nil || parsed < 1 {
			return 0, fmt.Errorf("invalid sequence string %q", v)
		}
		return parsed, nil
	default:
		return 0, fmt.Errorf("unexpected reply type %T", reply)
	}
}
