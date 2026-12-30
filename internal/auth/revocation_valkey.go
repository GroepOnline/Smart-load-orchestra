package auth

import (
	"context"
	"crypto/sha1" //nolint:gosec // Redis EVALSHA protocol requires SHA-1 script digest
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"strconv"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

const (
	// RevocationEpochKey stores the monotonic revocation epoch counter in the {auth} slot.
	RevocationEpochKey = "{auth}:revocation:epoch"
	// RevocationSubjectsKey stores active subject revocations in the {auth} slot.
	RevocationSubjectsKey = "{auth}:revocation:subjects"
	// RevocationResumedKey stores bounded resume watermarks in the {auth} slot.
	RevocationResumedKey = "{auth}:revocation:resumed"
	// RevocationJTIsKey stores active jti/sid revocations in the {auth} slot.
	RevocationJTIsKey = "{auth}:revocation:jtis"
	// RevocationSubjectsExpKey stores expiry-scored subject revocations in the {auth} slot.
	RevocationSubjectsExpKey = "{auth}:revocation:subjects:exp"
	// RevocationResumedExpKey stores expiry-scored resume watermarks in the {auth} slot.
	RevocationResumedExpKey = "{auth}:revocation:resumed:exp"
	// RevocationJTIsExpKey stores expiry-scored jti/sid revocations in the {auth} slot.
	RevocationJTIsExpKey = "{auth}:revocation:jtis:exp"
	// RevocationChangesKey stores the bounded incremental revocation delta stream in the {auth} slot.
	RevocationChangesKey = "{auth}:revocation:changes"
	// RevocationWebhookKeyPrefix prefixes SHA-256 webhook-id replay markers in the {auth} slot.
	RevocationWebhookKeyPrefix = "{auth}:revocation:webhook:"

	// DefaultRevocationChangesMaxLen bounds the approximate length of the {auth}:revocation:changes stream.
	DefaultRevocationChangesMaxLen = 4096
)

//go:embed lua/auth_revocation_revoke_subject.lua
var authRevocationRevokeSubjectLua string

//go:embed lua/auth_revocation_unrevoke_subject.lua
var authRevocationUnrevokeSubjectLua string

//go:embed lua/auth_revocation_revoke_jti.lua
var authRevocationRevokeJTILua string

var (
	scriptRevokeSubject   = newAuthRedisScript("auth_revocation_revoke_subject", authRevocationRevokeSubjectLua)
	scriptUnrevokeSubject = newAuthRedisScript("auth_revocation_unrevoke_subject", authRevocationUnrevokeSubjectLua)
	scriptRevokeJTI       = newAuthRedisScript("auth_revocation_revoke_jti", authRevocationRevokeJTILua)
)

func newAuthRedisScript(name, src string) *redisstore.Script {
	sum := sha1.Sum([]byte(src)) //nolint:gosec // Redis EVALSHA protocol requires SHA-1 script digest
	return &redisstore.Script{
		Name: name,
		Src:  src,
		SHA:  hex.EncodeToString(sum[:]),
	}
}

// WebhookReplayOutcome classifies the result of checking a webhook-id in Valkey.
type WebhookReplayOutcome int

const (
	// WebhookReplayUnavailable indicates Valkey could not be reached or errored.
	WebhookReplayUnavailable WebhookReplayOutcome = iota
	// WebhookReplayFresh indicates webhook-id was not seen before and is now recorded.
	WebhookReplayFresh
	// WebhookReplayDuplicate indicates webhook-id was already recorded within TTL.
	WebhookReplayDuplicate
)

// ValkeyRevocationConfig configures a Valkey-backed revocation store operating
// within the single {auth}:revocation:* hash-tag slot.
type ValkeyRevocationConfig struct {
	Slots         redisstore.SlotClientProvider
	WritePin      redisstore.Pin
	MaxEntries    int
	ChangesMaxLen int
	Timeout       time.Duration
	Now           func() time.Time
}

// ValkeyRevocationStore persists subject revocations, resume watermarks,
// jti/sid revocations, and webhook-id replay markers in Valkey under {auth}:revocation:*.
type ValkeyRevocationStore struct {
	slots         redisstore.SlotClientProvider
	writePin      redisstore.Pin
	maxEntries    int
	changesMaxLen int
	timeout       time.Duration
	now           func() time.Time
}

// NewValkeyRevocationStore validates cfg and returns a ValkeyRevocationStore.
func NewValkeyRevocationStore(cfg ValkeyRevocationConfig) (*ValkeyRevocationStore, error) {
	if cfg.Slots == nil {
		return nil, errors.New("auth: revocation Valkey slot client provider is required")
	}
	if err := cfg.WritePin.Validate(); err != nil {
		return nil, fmt.Errorf("auth: invalid revocation write pin: %w", err)
	}
	if cfg.Timeout <= 0 {
		return nil, errors.New("auth: revocation store timeout must be positive")
	}
	maxEntries := cfg.MaxEntries
	if maxEntries <= 0 {
		maxEntries = DefaultDenylistMaxEntries
	}
	changesMaxLen := cfg.ChangesMaxLen
	if changesMaxLen <= 0 {
		changesMaxLen = DefaultRevocationChangesMaxLen
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = clock.Now
	}
	return &ValkeyRevocationStore{
		slots:         cfg.Slots,
		writePin:      cfg.WritePin,
		maxEntries:    maxEntries,
		changesMaxLen: changesMaxLen,
		timeout:       cfg.Timeout,
		now:           nowFn,
	}, nil
}

// WebhookReplayKey returns the {auth}:revocation:webhook:<sha256> key for id.
func WebhookReplayKey(webhookID string) string {
	sum := sha256.Sum256([]byte(webhookID))
	return RevocationWebhookKeyPrefix + hex.EncodeToString(sum[:])
}

// RevokeSubjectAt atomically records a subject revocation in Valkey with WAITAOF
// durability while preserving eventAt timestamp ordering against resume watermarks.
func (s *ValkeyRevocationStore) RevokeSubjectAt(ctx context.Context, sub string, ttl time.Duration, eventAt time.Time) (revoked, ok bool, epoch int64, err error) {
	sub = strings.TrimSpace(sub)
	if s == nil || s.slots == nil {
		return false, false, 0, errors.New("auth: revocation store is not initialized")
	}
	if sub == "" || ttl <= 0 {
		return false, false, 0, nil
	}
	opCtx, cancel := s.withTimeout(ctx)
	defer cancel()

	now := s.now()
	nowMs := now.UnixMilli()
	expMs := now.Add(ttl).UnixMilli()
	evSec, evNsec := encodeEventTimestamp(eventAt)

	keys := []string{
		RevocationEpochKey,
		RevocationSubjectsKey,
		RevocationResumedKey,
		RevocationJTIsKey,
		RevocationSubjectsExpKey,
		RevocationResumedExpKey,
		RevocationJTIsExpKey,
		RevocationChangesKey,
	}
	args := []any{nowMs, expMs, evSec, evNsec, s.maxEntries, sub, s.changesMaxLen}
	raw, err := s.slots.Run(opCtx, scriptRevokeSubject, keys, args, s.writePin)
	if err != nil {
		return false, false, 0, fmt.Errorf("auth: revoke subject in valkey: %w", err)
	}
	vals, err := parseInt64Slice(raw, 3)
	if err != nil {
		return false, false, 0, fmt.Errorf("auth: decode revoke subject reply: %w", err)
	}
	return vals[0] == 1, vals[1] == 1, vals[2], nil
}

// UnrevokeSubjectAt atomically clears a subject revocation and records a bounded
// resume watermark in Valkey with WAITAOF durability.
func (s *ValkeyRevocationStore) UnrevokeSubjectAt(ctx context.Context, sub string, ttl time.Duration, eventAt time.Time) (cleared, ok bool, epoch int64, err error) {
	sub = strings.TrimSpace(sub)
	if s == nil || s.slots == nil {
		return false, false, 0, errors.New("auth: revocation store is not initialized")
	}
	if sub == "" {
		return false, false, 0, nil
	}
	opCtx, cancel := s.withTimeout(ctx)
	defer cancel()

	nowMs := s.now().UnixMilli()
	ttlMs := int64(0)
	if ttl > 0 {
		ttlMs = ttl.Milliseconds()
	}
	evSec, evNsec := encodeEventTimestamp(eventAt)

	keys := []string{
		RevocationEpochKey,
		RevocationSubjectsKey,
		RevocationResumedKey,
		RevocationSubjectsExpKey,
		RevocationResumedExpKey,
		RevocationChangesKey,
	}
	args := []any{nowMs, ttlMs, evSec, evNsec, s.maxEntries, sub, s.changesMaxLen}
	raw, err := s.slots.Run(opCtx, scriptUnrevokeSubject, keys, args, s.writePin)
	if err != nil {
		return false, false, 0, fmt.Errorf("auth: unrevoke subject in valkey: %w", err)
	}
	vals, err := parseInt64Slice(raw, 3)
	if err != nil {
		return false, false, 0, fmt.Errorf("auth: decode unrevoke subject reply: %w", err)
	}
	return vals[0] == 1, vals[1] == 1, vals[2], nil
}

// RevokeJTI atomically records a jti or sid revocation in Valkey with WAITAOF durability.
func (s *ValkeyRevocationStore) RevokeJTI(ctx context.Context, jti string, ttl time.Duration) (ok bool, epoch int64, err error) {
	jti = strings.TrimSpace(jti)
	if s == nil || s.slots == nil {
		return false, 0, errors.New("auth: revocation store is not initialized")
	}
	if jti == "" || ttl <= 0 {
		return false, 0, nil
	}
	opCtx, cancel := s.withTimeout(ctx)
	defer cancel()

	now := s.now()
	nowMs := now.UnixMilli()
	expMs := now.Add(ttl).UnixMilli()

	keys := []string{
		RevocationEpochKey,
		RevocationSubjectsKey,
		RevocationJTIsKey,
		RevocationSubjectsExpKey,
		RevocationJTIsExpKey,
		RevocationChangesKey,
	}
	args := []any{nowMs, expMs, s.maxEntries, jti, s.changesMaxLen}
	raw, err := s.slots.Run(opCtx, scriptRevokeJTI, keys, args, s.writePin)
	if err != nil {
		return false, 0, fmt.Errorf("auth: revoke jti in valkey: %w", err)
	}
	vals, err := parseInt64Slice(raw, 2)
	if err != nil {
		return false, 0, fmt.Errorf("auth: decode revoke jti reply: %w", err)
	}
	return vals[0] == 1, vals[1], nil
}

// Epoch reads the current monotonic revocation epoch from Valkey.
// Missing epoch keys return 0 without error.
func (s *ValkeyRevocationStore) Epoch(ctx context.Context) (int64, error) {
	if s == nil || s.slots == nil {
		return 0, errors.New("auth: revocation store is not initialized")
	}
	opCtx, cancel := s.withTimeout(ctx)
	defer cancel()

	client, err := s.slots.Cmdable(opCtx, RevocationEpochKey)
	if err != nil {
		return 0, fmt.Errorf("auth: resolve revocation epoch slot: %w", err)
	}
	raw, err := client.Get(opCtx, RevocationEpochKey).Result()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("auth: read revocation epoch: %w", err)
	}
	epoch, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("auth: invalid revocation epoch %q: %w", raw, err)
	}
	return epoch, nil
}

// Snapshot reads the current epoch and all unexpired subject revocations, resume
// watermarks, and jti revocations from the {auth} slot in a single pipeline.
func (s *ValkeyRevocationStore) Snapshot(ctx context.Context) (RevocationSnapshot, error) {
	if s == nil || s.slots == nil {
		return RevocationSnapshot{}, errors.New("auth: revocation store is not initialized")
	}
	opCtx, cancel := s.withTimeout(ctx)
	defer cancel()

	client, err := s.slots.Cmdable(opCtx, RevocationEpochKey)
	if err != nil {
		return RevocationSnapshot{}, fmt.Errorf("auth: resolve revocation snapshot slot: %w", err)
	}
	pipe := client.Pipeline()
	epochCmd := pipe.Get(opCtx, RevocationEpochKey)
	subjectsCmd := pipe.HGetAll(opCtx, RevocationSubjectsKey)
	resumedCmd := pipe.HGetAll(opCtx, RevocationResumedKey)
	jtisCmd := pipe.HGetAll(opCtx, RevocationJTIsKey)
	streamHeadCmd := pipe.XRevRangeN(opCtx, RevocationChangesKey, "+", "-", 1)
	_, _ = pipe.Exec(opCtx)

	epoch, err := parseEpochCmd(epochCmd)
	if err != nil {
		return RevocationSnapshot{}, err
	}
	rawSubjects, err := subjectsCmd.Result()
	if err != nil {
		return RevocationSnapshot{}, fmt.Errorf("auth: read revocation subjects: %w", err)
	}
	rawResumed, err := resumedCmd.Result()
	if err != nil {
		return RevocationSnapshot{}, fmt.Errorf("auth: read revocation resumed watermarks: %w", err)
	}
	rawJTIs, err := jtisCmd.Result()
	if err != nil {
		return RevocationSnapshot{}, fmt.Errorf("auth: read revocation jtis: %w", err)
	}
	streamID, err := parseStreamHeadID(streamHeadCmd)
	if err != nil {
		return RevocationSnapshot{}, err
	}

	now := s.now()
	return RevocationSnapshot{
		Epoch:     epoch,
		StreamID:  streamID,
		Subjects:  decodeSubjectMap(rawSubjects, now),
		ResumedAt: decodeSubjectMap(rawResumed, now),
		JTIs:      decodeJTIMap(rawJTIs, now),
	}, nil
}

// CheckAndRecordWebhookID atomically deduplicates webhookID in Valkey with ttl.
func (s *ValkeyRevocationStore) CheckAndRecordWebhookID(ctx context.Context, webhookID string, ttl time.Duration) (WebhookReplayOutcome, error) {
	if s == nil || s.slots == nil {
		return WebhookReplayUnavailable, errors.New("auth: revocation store is not initialized")
	}
	webhookID = strings.TrimSpace(webhookID)
	if webhookID == "" || ttl <= 0 {
		return WebhookReplayUnavailable, errors.New("auth: invalid webhook replay arguments")
	}
	opCtx, cancel := s.withTimeout(ctx)
	defer cancel()

	key := WebhookReplayKey(webhookID)
	client, err := s.slots.Cmdable(opCtx, key)
	if err != nil {
		return WebhookReplayUnavailable, fmt.Errorf("auth: resolve webhook replay slot: %w", err)
	}
	set, err := client.SetNX(opCtx, key, "1", ttl).Result()
	if err != nil {
		return WebhookReplayUnavailable, fmt.Errorf("auth: write webhook replay marker: %w", err)
	}
	if !set {
		return WebhookReplayDuplicate, nil
	}
	return WebhookReplayFresh, nil
}

// ForgetWebhookID removes a previously recorded webhook-id marker after a failed
// persistence attempt so the sender can safely retry delivery.
func (s *ValkeyRevocationStore) ForgetWebhookID(ctx context.Context, webhookID string) error {
	if s == nil || s.slots == nil {
		return nil
	}
	webhookID = strings.TrimSpace(webhookID)
	if webhookID == "" {
		return nil
	}
	opCtx, cancel := s.withTimeout(ctx)
	defer cancel()

	key := WebhookReplayKey(webhookID)
	client, err := s.slots.Cmdable(opCtx, key)
	if err != nil {
		return err
	}
	return client.Del(opCtx, key).Err()
}

func (s *ValkeyRevocationStore) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(ctx, s.timeout)
}

func encodeEventTimestamp(t time.Time) (int64, int64) {
	if t.IsZero() {
		return 0, 0
	}
	utc := t.UTC()
	return utc.Unix(), int64(utc.Nanosecond())
}

func parseEpochCmd(cmd *redis.StringCmd) (int64, error) {
	raw, err := cmd.Result()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("auth: read revocation epoch: %w", err)
	}
	epoch, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("auth: invalid revocation epoch %q: %w", raw, err)
	}
	return epoch, nil
}

func decodeSubjectMap(raw map[string]string, now time.Time) map[string]subjectRevocationEntry {
	out := make(map[string]subjectRevocationEntry, len(raw))
	for sub, encoded := range raw {
		entry, ok := parseSubjectEntry(encoded)
		if !ok || !now.Before(entry.expiresAt) {
			continue
		}
		out[sub] = entry
	}
	return out
}

func parseSubjectEntry(encoded string) (subjectRevocationEntry, bool) {
	parts := strings.Split(encoded, ":")
	if len(parts) != 3 {
		return subjectRevocationEntry{}, false
	}
	expMs, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return subjectRevocationEntry{}, false
	}
	evSec, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return subjectRevocationEntry{}, false
	}
	evNsec, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil {
		return subjectRevocationEntry{}, false
	}
	var eventAt time.Time
	if evSec != 0 || evNsec != 0 {
		eventAt = time.Unix(evSec, evNsec).UTC()
	}
	return subjectRevocationEntry{
		expiresAt: time.UnixMilli(expMs).UTC(),
		eventAt:   eventAt,
	}, true
}

func decodeJTIMap(raw map[string]string, now time.Time) map[string]time.Time {
	out := make(map[string]time.Time, len(raw))
	for jti, encoded := range raw {
		expMs, err := strconv.ParseInt(strings.TrimSpace(encoded), 10, 64)
		if err != nil {
			continue
		}
		exp := time.UnixMilli(expMs).UTC()
		if !now.Before(exp) {
			continue
		}
		out[jti] = exp
	}
	return out
}

func parseInt64Slice(raw any, want int) ([]int64, error) {
	items, ok := raw.([]any)
	if !ok || len(items) < want {
		return nil, fmt.Errorf("unexpected reply %T (want slice len >= %d)", raw, want)
	}
	out := make([]int64, want)
	for i := range want {
		v, err := toInt64(items[i])
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

func toInt64(v any) (int64, error) {
	switch n := v.(type) {
	case int64:
		return n, nil
	case int:
		return int64(n), nil
	case string:
		return strconv.ParseInt(n, 10, 64)
	default:
		return 0, fmt.Errorf("unexpected integer type %T", v)
	}
}
