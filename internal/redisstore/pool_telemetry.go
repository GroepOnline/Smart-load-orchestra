package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

const (
	burstWindowMs        int64 = 60_000
	burstKeyRetentionTTL       = 2 * time.Minute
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
}

// PoolSystemTelemetry carries the live per-system runtime metrics hydrated
// from the {pool:<pid>} hash slot for ILB filtering and scoring.
type PoolSystemTelemetry struct {
	InFlight          int64
	AvailableSlots    *int64
	PSI               ilb.PSI
	Learn             ilb.LearnState
	BurstStartsRecent int64
}

// LoadPoolSystemsTelemetryBatch reads reserved slot counts from
// {pool:<pid>}:ctr, live PSI/slot/learning hashes from {pool:<pid>}:sys:<sid>,
// and recent http-burst start counts from {pool:<pid>}:sys:<sid>:burst_starts
// in one same-slot pipeline per chunk (bounded by maxJobBatchLoadChunk).
func (s *EntityStore) LoadPoolSystemsTelemetryBatch(ctx context.Context, poolID string, systemIDs []string, nowMs int64) ([]PoolSystemTelemetry, error) {
	if len(systemIDs) == 0 {
		return nil, nil
	}
	ctrKey, err := PoolCtrKey(poolID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	c, err := s.pin.Cmdable(ctx, ctrKey)
	if err != nil {
		return nil, err
	}
	out := make([]PoolSystemTelemetry, len(systemIDs))
	minBurstScore := "(" + strconv.FormatInt(nowMs-burstWindowMs, 10)
	for start := 0; start < len(systemIDs); start += maxJobBatchLoadChunk {
		end := min(start+maxJobBatchLoadChunk, len(systemIDs))
		chunk := systemIDs[start:end]
		if err := loadPoolTelemetryChunk(ctx, c, poolID, ctrKey, chunk, minBurstScore, out[start:end]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func buildPoolTelemetryChunkKeys(poolID string, chunk []string) ([]string, []string, []string, error) {
	reservedFields := make([]string, len(chunk))
	sysKeys := make([]string, len(chunk))
	burstKeys := make([]string, len(chunk))
	for i, sid := range chunk {
		sysKey, err := PoolSystemKey(poolID, sid)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		burstKey, err := PoolSystemBurstStartsKey(poolID, sid)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("%w: %w", ErrBadInput, err)
		}
		reservedFields[i] = "reserved:" + sid
		sysKeys[i] = sysKey
		burstKeys[i] = burstKey
	}
	return reservedFields, sysKeys, burstKeys, nil
}

func loadPoolTelemetryChunk(
	ctx context.Context,
	c redis.Cmdable,
	poolID, ctrKey string,
	chunk []string,
	minBurstScore string,
	dst []PoolSystemTelemetry,
) error {
	reservedFields, sysKeys, burstKeys, err := buildPoolTelemetryChunkKeys(poolID, chunk)
	if err != nil {
		return err
	}
	pipe := c.Pipeline()
	ctrCmd := pipe.HMGet(ctx, ctrKey, reservedFields...)
	sysCmds := make([]*redis.SliceCmd, len(chunk))
	burstCmds := make([]*redis.StringSliceCmd, len(chunk))
	burstRange := &redis.ZRangeBy{Min: minBurstScore, Max: "+inf"}
	for i := range chunk {
		sysCmds[i] = pipe.HMGet(ctx, sysKeys[i], poolSystemTelemetryFields...)
		burstCmds[i] = pipe.ZRangeByScore(ctx, burstKeys[i], burstRange)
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
	burstCmds []*redis.StringSliceCmd,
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
		if members, burstErr := burstCmds[i].Result(); burstErr == nil && len(members) > 0 {
			tel.BurstStartsRecent = int64(len(members))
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
func (s *EntityStore) RecordPoolSystemAssignment(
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
	c, err := s.pin.Cmdable(ctx, sysKey)
	if err != nil {
		return err
	}
	vals, burstKey, expiredBurst, err := readAssignmentTelemetryState(ctx, c, poolID, sysID, sysKey, handoffMode, nowMs)
	if err != nil {
		return err
	}
	lastAssign, _ := stringAtSlice(vals, 10)
	st := decodeLearnState(vals)
	if lastAssign != attemptID {
		st = ilb.UpdateOnAssign(st)
	}

	pipe := c.Pipeline()
	hsetArgs := []any{
		"learn_assignments_micro", strconv.FormatInt(st.AssignmentsMicro, 10),
		"learn_last_assign_attempt", attemptID,
	}
	if gammaMicro > 0 {
		hsetArgs = append(hsetArgs, "learn_gamma_micro", strconv.FormatInt(gammaMicro, 10))
	}
	if peakGammaMicro > 0 {
		hsetArgs = append(hsetArgs, "learn_peak_gamma_micro", strconv.FormatInt(peakGammaMicro, 10))
	}
	pipe.HSet(ctx, sysKey, hsetArgs...)

	if burstKey != "" {
		pipe.ZAdd(ctx, burstKey, redis.Z{Score: float64(nowMs), Member: attemptID})
		if rem := expiredBurstMembers(expiredBurst, attemptID); len(rem) > 0 {
			pipe.ZRem(ctx, burstKey, rem...)
		}
		pipe.PExpire(ctx, burstKey, burstKeyRetentionTTL)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: record system %q assignment telemetry: %w", sysID, err)
	}
	return nil
}

func readAssignmentTelemetryState(
	ctx context.Context,
	c redis.Cmdable,
	poolID, sysID, sysKey string,
	handoffMode domain.HandoffMode,
	nowMs int64,
) ([]any, string, []string, error) {
	if handoffMode != domain.HandoffHTTPBurst {
		vals, err := c.HMGet(ctx, sysKey, poolSystemLearnReadFields...).Result()
		if err != nil && !errors.Is(err, redis.Nil) {
			return nil, "", nil, fmt.Errorf("redisstore: read system %q learn state: %w", sysID, err)
		}
		return vals, "", nil, nil
	}
	burstKey, err := PoolSystemBurstStartsKey(poolID, sysID)
	if err != nil {
		return nil, "", nil, fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	pipe := c.Pipeline()
	learnCmd := pipe.HMGet(ctx, sysKey, poolSystemLearnReadFields...)
	expiredCmd := pipe.ZRangeByScore(ctx, burstKey, &redis.ZRangeBy{
		Min: "-inf",
		Max: strconv.FormatInt(nowMs-burstWindowMs, 10),
	})
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, "", nil, fmt.Errorf("redisstore: read system %q assignment telemetry: %w", sysID, err)
	}
	vals, err := learnCmd.Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, "", nil, fmt.Errorf("redisstore: read system %q learn state: %w", sysID, err)
	}
	expired, err := expiredCmd.Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, "", nil, fmt.Errorf("redisstore: read system %q expired burst starts: %w", sysID, err)
	}
	return vals, burstKey, expired, nil
}

func expiredBurstMembers(expired []string, keepAttemptID string) []any {
	if len(expired) == 0 {
		return nil
	}
	out := make([]any, 0, len(expired))
	for _, member := range expired {
		if member != keepAttemptID {
			out = append(out, member)
		}
	}
	return out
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
	gammaMicro, peakGammaMicro, nowMs int64,
) ilb.LearnState {
	// On a cold tracker, UpdateOnOutcome initializes EWMAs directly without
	// needing decay rates. On a warm tracker without configured decay rates,
	// preserve existing EWMAs while still updating error streak and timestamp.
	if !st.HasOutcome || (gammaMicro > 0 && peakGammaMicro > 0) {
		return ilb.UpdateOnOutcome(st, latencyMs, costMicro, failed, gammaMicro, peakGammaMicro, nowMs)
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
	vals, err := c.HMGet(ctx, sysKey, poolSystemLearnReadFields...).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: read system %q learn state for outcome: %w", sysID, err)
	}
	if lastOutcome, ok := stringAtSlice(vals, 11); ok && lastOutcome == attemptID {
		return nil
	}
	gammaMicro, peakGammaMicro = resolveOutcomeDecay(vals, gammaMicro, peakGammaMicro)
	st := applyOutcomeToLearnState(decodeLearnState(vals), latencyMs, costMicro, failed, gammaMicro, peakGammaMicro, nowMs)
	hasOutcomeRaw := "0"
	if st.HasOutcome {
		hasOutcomeRaw = "1"
	}
	err = c.HSet(ctx, sysKey,
		"learn_err_streak", strconv.FormatInt(st.ErrStreak, 10),
		"err_streak", strconv.FormatInt(st.ErrStreak, 10),
		"learn_latency_micro", strconv.FormatInt(st.LatencyMicro, 10),
		"learn_latency_peak_micro", strconv.FormatInt(st.LatencyPeakMicro, 10),
		"learn_cost_micro", strconv.FormatInt(st.CostMicro, 10),
		"learn_has_outcome", hasOutcomeRaw,
		"learn_last_outcome_ms", strconv.FormatInt(st.LastOutcomeMs, 10),
		"learn_last_outcome_attempt", attemptID,
	).Err()
	if err != nil {
		return fmt.Errorf("redisstore: persist system %q outcome learn state: %w", sysID, err)
	}
	return nil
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
