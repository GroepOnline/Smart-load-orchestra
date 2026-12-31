package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

const (
	burstWindowMs        int64 = 60_000
	burstKeyRetentionTTL       = 2 * time.Minute
	maxLearnCASRetries         = 64
)

var poolSystemTelemetryFields = []string{
	"available_slots",
	"psi_cpu_avg10_micro",
	"psi_memory_avg10_micro",
	"psi_io_avg10_micro",
	"psi_as_of_ms",
	"learn_assignments_micro",
	"learn_err_streak",
	"err_streak",
	"learn_latency_micro",
	"learn_latency_peak_micro",
	"learn_cost_micro",
	"learn_has_outcome",
	"learn_last_outcome_ms",
	"cached_image_digests",
	"learn_cache_hit_ratio_micro",
	"learn_has_cache_outcome",
}

var poolSystemAssignReadFields = []string{
	"learn_assignments_micro",
	"learn_last_assign_attempt",
	"learn_ver",
}

var poolSystemLearnReadFields = []string{
	"learn_assignments_micro",
	"learn_err_streak",
	"err_streak",
	"learn_latency_micro",
	"learn_latency_peak_micro",
	"learn_cost_micro",
	"learn_has_outcome",
	"learn_last_outcome_ms",
	"learn_gamma_micro",
	"learn_peak_gamma_micro",
	"learn_last_assign_attempt",
	"learn_last_outcome_attempt",
	"learn_ver",
	"learn_cache_hit_ratio_micro",
	"learn_has_cache_outcome",
}

// PoolSystemTelemetry carries the live per-system runtime metrics hydrated
// from the {pool:<pid>} hash slot for ILB filtering and scoring.
type PoolSystemTelemetry struct {
	InFlight           int64
	AvailableSlots     *int64
	PSI                ilb.PSI
	Learn              ilb.LearnState
	BurstStartsRecent  int64
	CachedImageDigests []string
}

// LoadPoolSystemsTelemetryBatch reads reserved slot counts from
// {pool:<pid>}:ctr, live PSI/slot/learning hashes from {pool:<pid>}:sys:<sid>,
// and recent http-burst start counts from {pool:<pid>}:sys:<sid>:burst_starts
// in one same-slot pipeline per chunk (bounded by maxJobBatchLoadChunk).
func (s *poolScheduleIndexStore) LoadPoolSystemsTelemetryBatch(ctx context.Context, poolID string, systemIDs []string, nowMs int64) ([]PoolSystemTelemetry, error) {
	if len(systemIDs) == 0 {
		return nil, nil
	}
	base, err := PoolBase(poolID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	ctrKey := base + ":ctr"
	c, err := s.store.pin.Cmdable(ctx, ctrKey)
	if err != nil {
		return nil, err
	}
	out := make([]PoolSystemTelemetry, len(systemIDs))
	minBurstScore := "(" + strconv.FormatInt(nowMs-burstWindowMs, 10)
	for start := 0; start < len(systemIDs); start += maxJobBatchLoadChunk {
		end := min(start+maxJobBatchLoadChunk, len(systemIDs))
		chunk := systemIDs[start:end]
		if err := loadPoolTelemetryChunk(ctx, c, poolID, base, ctrKey, chunk, minBurstScore, out[start:end]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func buildPoolTelemetryChunkKeys(base string, chunk []string) ([]string, []string, []string, error) {
	reservedFields := make([]string, len(chunk))
	sysKeys := make([]string, len(chunk))
	burstKeys := make([]string, len(chunk))
	for i, sid := range chunk {
		if err := checkID("system", sid); err != nil {
			return nil, nil, nil, fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		sysKey := base + ":sys:" + sid
		reservedFields[i] = "reserved:" + sid
		sysKeys[i] = sysKey
		burstKeys[i] = sysKey + ":burst_starts"
	}
	return reservedFields, sysKeys, burstKeys, nil
}

func loadPoolTelemetryChunk(
	ctx context.Context,
	c redis.Cmdable,
	poolID, base, ctrKey string,
	chunk []string,
	minBurstScore string,
	dst []PoolSystemTelemetry,
) error {
	reservedFields, sysKeys, burstKeys, err := buildPoolTelemetryChunkKeys(base, chunk)
	if err != nil {
		return err
	}
	pipe := c.Pipeline()
	ctrCmd := pipe.HMGet(ctx, ctrKey, reservedFields...)
	sysCmds := make([]*redis.SliceCmd, len(chunk))
	burstCmds := make([]*redis.IntCmd, len(chunk))
	for i := range chunk {
		sysCmds[i] = pipe.HMGet(ctx, sysKeys[i], poolSystemTelemetryFields...)
		burstCmds[i] = pipe.ZCount(ctx, burstKeys[i], minBurstScore, "+inf")
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: load pool %q system telemetry batch: %w", poolID, err)
	}
	ctrVals, err := ctrCmd.Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: read pool %q reserved counts: %w", poolID, err)
	}
	return decodePoolTelemetryChunk(poolID, chunk, ctrVals, sysCmds, burstCmds, dst)
}

func decodePoolTelemetryChunk(
	poolID string,
	chunk []string,
	ctrVals []any,
	sysCmds []*redis.SliceCmd,
	burstCmds []*redis.IntCmd,
	dst []PoolSystemTelemetry,
) error {
	for i := range chunk {
		var tel PoolSystemTelemetry
		if n, ok := parseOptionalInt64(valueAtSlice(ctrVals, i)); ok && n > 0 {
			tel.InFlight = n
		}
		sysVals, sysErr := sysCmds[i].Result()
		if sysErr != nil && !errors.Is(sysErr, redis.Nil) {
			return fmt.Errorf("redisstore: read pool %q system %q telemetry: %w", poolID, chunk[i], sysErr)
		}
		applyPoolSystemHashTelemetry(&tel, sysVals)
		count, burstErr := burstCmds[i].Result()
		if burstErr != nil && !errors.Is(burstErr, redis.Nil) {
			return fmt.Errorf("redisstore: read pool %q system %q burst starts: %w", poolID, chunk[i], burstErr)
		}
		if count > 0 {
			tel.BurstStartsRecent = count
		}
		dst[i] = tel
	}
	return nil
}

func applyPoolSystemHashTelemetry(tel *PoolSystemTelemetry, vals []any) {
	if len(vals) < len(poolSystemTelemetryFields) {
		return
	}
	if avail, ok := parseOptionalInt64(vals[0]); ok && avail >= 0 {
		tel.AvailableSlots = &avail
	}
	if asOf, ok := parseOptionalInt64(vals[4]); ok && asOf > 0 {
		cpu, _ := parseOptionalInt64(vals[1])
		mem, _ := parseOptionalInt64(vals[2])
		ioVal, _ := parseOptionalInt64(vals[3])
		tel.PSI = ilb.PSI{
			CPUAvg10:    max(0, cpu),
			MemoryAvg10: max(0, mem),
			IOAvg10:     max(0, ioVal),
			AsOfMs:      asOf,
		}
	}
	tel.Learn = decodeLearnState(vals[5:13])
	if len(vals) >= 16 {
		tel.Learn.CacheHitRatioMicro = parseNonNegativeInt64(vals[14])
		if raw, ok := vals[15].(string); ok && raw == "1" {
			tel.Learn.HasCacheOutcome = true
		}
	}
	if rawImages, ok := stringAtSlice(vals, 13); ok {
		parts := strings.Split(rawImages, ",")
		out := make([]string, 0, len(parts))
		for _, p := range parts {
			if p != "" {
				out = append(out, p)
			}
		}
		if len(out) > 0 {
			tel.CachedImageDigests = out
		}
	}
}

func parseNonNegativeInt64(raw any) int64 {
	if v, ok := parseOptionalInt64(raw); ok && v >= 0 {
		return v
	}
	return 0
}

func decodeLearnState(vals []any) ilb.LearnState {
	var st ilb.LearnState
	if len(vals) < 8 {
		return st
	}
	st.AssignmentsMicro = parseNonNegativeInt64(vals[0])
	if v, ok := parseOptionalInt64(vals[1]); ok && v >= 0 {
		st.ErrStreak = v
	} else {
		st.ErrStreak = parseNonNegativeInt64(vals[2])
	}
	st.LatencyMicro = parseNonNegativeInt64(vals[3])
	st.LatencyPeakMicro = parseNonNegativeInt64(vals[4])
	st.CostMicro = parseNonNegativeInt64(vals[5])
	if raw, ok := vals[6].(string); ok && raw == "1" {
		st.HasOutcome = true
	}
	if v, ok := parseOptionalInt64(vals[7]); ok {
		st.LastOutcomeMs = v
	}
	return st
}

func parseOptionalInt64(raw any) (int64, bool) {
	switch v := raw.(type) {
	case nil:
		return 0, false
	case int64:
		return v, true
	case string:
		if v == "" {
			return 0, false
		}
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return 0, false
		}
		return n, true
	default:
		return 0, false
	}
}

// RecordPoolSystemAssignment updates the fixed-point ILB assignment count in
// {pool:<pid>}:sys:<sid> via ilb.UpdateOnAssign (idempotent per attemptID),
// records the pool's quantized EWMA decay rates for outcome folding, and
// tracks recent http-burst starts in {pool:<pid>}:sys:<sid>:burst_starts.
func (s *poolScheduleIndexStore) RecordPoolSystemAssignment(
	ctx context.Context,
	poolID, sysID, attemptID string,
	handoffMode domain.HandoffMode,
	gammaMicro, peakGammaMicro, nowMs int64,
) error {
	if attemptID == "" {
		return ErrBadInput
	}
	sysKey, err := PoolSystemKey(poolID, sysID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	keys := []string{sysKey}
	if handoffMode == domain.HandoffHTTPBurst {
		keys = append(keys, sysKey+":burst_starts")
	}
	c, err := s.store.pin.Cmdable(ctx, sysKey)
	if err != nil {
		return err
	}
	gammaArg := ""
	if gammaMicro > 0 {
		gammaArg = strconv.FormatInt(gammaMicro, 10)
	}
	peakGammaArg := ""
	if peakGammaMicro > 0 {
		peakGammaArg = strconv.FormatInt(peakGammaMicro, 10)
	}
	var burstNowArg, burstCutoffArg, burstTTLArg string
	if len(keys) == 2 {
		burstNowArg = strconv.FormatInt(nowMs, 10)
		burstCutoffArg = strconv.FormatInt(nowMs-burstWindowMs, 10)
		burstTTLArg = strconv.FormatInt(burstKeyRetentionTTL.Milliseconds(), 10)
	}
	for range maxLearnCASRetries {
		vals, err := c.HMGet(ctx, sysKey, poolSystemAssignReadFields...).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return fmt.Errorf("redisstore: read system %q learn state: %w", sysID, err)
		}
		expectedVer := parseNonNegativeInt64(valueAtSlice(vals, 2))
		lastAssign, _ := stringAtSlice(vals, 1)
		st := ilb.LearnState{AssignmentsMicro: parseNonNegativeInt64(valueAtSlice(vals, 0))}
		if lastAssign != attemptID {
			st = ilb.UpdateOnAssign(st)
		}
		args := []any{
			strconv.FormatInt(expectedVer, 10),
			strconv.FormatInt(st.AssignmentsMicro, 10),
			attemptID,
			gammaArg,
			peakGammaArg,
		}
		if len(keys) == 2 {
			args = append(args, burstNowArg, burstCutoffArg, burstTTLArg)
		}
		res, err := s.store.pin.Run(ctx, PoolSystemAssignCAS, keys, args, Pin{})
		if err != nil {
			return fmt.Errorf("redisstore: record system %q assignment telemetry: %w", sysID, err)
		}
		if casCommitted(res) {
			return nil
		}
	}
	return fmt.Errorf("redisstore: record system %q assignment telemetry after %d CAS retries: %w", sysID, maxLearnCASRetries, ErrRevisionMismatch)
}

func casCommitted(res any) bool {
	v, ok := res.(int64)
	return ok && v == 1
}

func resolveOutcomeDecay(vals []any, gammaMicro, peakGammaMicro int64) (int64, int64) {
	if gammaMicro <= 0 {
		gammaMicro = parseNonNegativeInt64(valueAtSlice(vals, 8))
	}
	if peakGammaMicro <= 0 {
		peakGammaMicro = parseNonNegativeInt64(valueAtSlice(vals, 9))
	}
	return gammaMicro, peakGammaMicro
}

func applyOutcomeToLearnState(
	st ilb.LearnState,
	latencyMs, costMicro int64,
	failed bool,
	cacheHitRatioMicro int64,
	hasCacheSample bool,
	gammaMicro, peakGammaMicro, nowMs int64,
) ilb.LearnState {
	// On a cold tracker, UpdateOnOutcomeWithCache initializes EWMAs directly
	// without needing decay rates. On a warm tracker without configured decay
	// rates, preserve existing latency/cost EWMAs while still updating cache
	// warmth, error streak, and timestamp.
	if !st.HasOutcome || (gammaMicro > 0 && peakGammaMicro > 0) {
		return ilb.UpdateOnOutcomeWithCache(st, latencyMs, costMicro, failed, cacheHitRatioMicro, hasCacheSample, gammaMicro, peakGammaMicro, nowMs)
	}
	if hasCacheSample {
		st.CacheHitRatioMicro = min(max(0, cacheHitRatioMicro), 1_000_000)
		st.HasCacheOutcome = true
	}
	if failed {
		st.ErrStreak++
	} else {
		st.ErrStreak = 0
	}
	st.LastOutcomeMs = nowMs
	return st
}

// RecordPoolSystemOutcome folds one terminal attempt outcome into the system's
// fixed-point ilb.LearnState stored in {pool:<pid>}:sys:<sid> (idempotent per
// attemptID). When gammaMicro or peakGammaMicro is 0, the decay rates stored
// by the control plane on offer assignment are reused.
func RecordPoolSystemOutcome(
	ctx context.Context,
	slots SlotClientProvider,
	poolID, sysID, attemptID string,
	latencyMs, costMicro int64,
	failed bool,
	gammaMicro, peakGammaMicro, nowMs int64,
) error {
	return RecordPoolSystemOutcomeWithCache(ctx, slots, poolID, sysID, attemptID, latencyMs, costMicro, failed, 0, false, gammaMicro, peakGammaMicro, nowMs)
}

// RecordPoolSystemOutcomeWithCache folds one terminal attempt outcome and
// optional per-attempt cache hit ratio into the system's fixed-point
// ilb.LearnState stored in {pool:<pid>}:sys:<sid>.
func RecordPoolSystemOutcomeWithCache(
	ctx context.Context,
	slots SlotClientProvider,
	poolID, sysID, attemptID string,
	latencyMs, costMicro int64,
	failed bool,
	cacheHitRatioMicro int64,
	hasCacheSample bool,
	gammaMicro, peakGammaMicro, nowMs int64,
) error {
	if slots == nil || attemptID == "" {
		return ErrBadInput
	}
	sysKey, err := PoolSystemKey(poolID, sysID)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := slots.Cmdable(ctx, sysKey)
	if err != nil {
		return err
	}
	for range maxLearnCASRetries {
		vals, err := c.HMGet(ctx, sysKey, poolSystemLearnReadFields...).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return fmt.Errorf("redisstore: read system %q learn state for outcome: %w", sysID, err)
		}
		if lastOutcome, ok := stringAtSlice(vals, 11); ok && lastOutcome == attemptID {
			return nil
		}
		expectedVer := parseNonNegativeInt64(valueAtSlice(vals, 12))
		effGamma, effPeakGamma := resolveOutcomeDecay(vals, gammaMicro, peakGammaMicro)
		cur := decodeLearnState(vals)
		if len(vals) >= 15 {
			cur.CacheHitRatioMicro = parseNonNegativeInt64(vals[13])
			if raw, ok := vals[14].(string); ok && raw == "1" {
				cur.HasCacheOutcome = true
			}
		}
		st := applyOutcomeToLearnState(cur, latencyMs, costMicro, failed, cacheHitRatioMicro, hasCacheSample, effGamma, effPeakGamma, nowMs)
		hasOutcomeRaw := "0"
		if st.HasOutcome {
			hasOutcomeRaw = "1"
		}
		hasCacheRaw := "0"
		if st.HasCacheOutcome {
			hasCacheRaw = "1"
		}
		args := []any{
			strconv.FormatInt(expectedVer, 10),
			strconv.FormatInt(st.ErrStreak, 10),
			strconv.FormatInt(st.LatencyMicro, 10),
			strconv.FormatInt(st.LatencyPeakMicro, 10),
			strconv.FormatInt(st.CostMicro, 10),
			hasOutcomeRaw,
			strconv.FormatInt(st.LastOutcomeMs, 10),
			attemptID,
			strconv.FormatInt(st.CacheHitRatioMicro, 10),
			hasCacheRaw,
		}
		res, err := slots.Run(ctx, PoolSystemOutcomeCAS, []string{sysKey}, args, Pin{})
		if err != nil {
			return fmt.Errorf("redisstore: persist system %q outcome learn state: %w", sysID, err)
		}
		if casCommitted(res) {
			return nil
		}
	}
	return fmt.Errorf("redisstore: persist system %q outcome learn state after %d CAS retries: %w", sysID, maxLearnCASRetries, ErrRevisionMismatch)
}

func valueAtSlice(vals []any, idx int) any {
	if idx < 0 || idx >= len(vals) {
		return nil
	}
	return vals[idx]
}

func stringAtSlice(vals []any, idx int) (string, bool) {
	v, ok := valueAtSlice(vals, idx).(string)
	return v, ok && v != ""
}
