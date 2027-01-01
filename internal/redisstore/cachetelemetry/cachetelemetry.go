// Package cachetelemetry provides JSON validation and LearnState CAS argument
// helpers for attempt cache telemetry stored in Valkey.
package cachetelemetry

import (
	"encoding/json"
	"strconv"

	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
)

// ValidateJSON verifies optional JSON-encoded AttemptCacheTelemetry fits within
// maxBytes and decodes as a JSON object.
func ValidateJSON(raw string, maxBytes int, errBad error) error {
	if raw == "" {
		return nil
	}
	if len(raw) > maxBytes {
		return errBad
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(raw), &obj); err != nil || obj == nil {
		return errBad
	}
	return nil
}

// DecodeLearnCache parses optional cache hit-ratio fields appended to LearnState HMGET replies.
func DecodeLearnCache(vals []any, parseNonNeg func(any) int64) (int64, bool) {
	if len(vals) < 10 {
		return 0, false
	}
	ratio := parseNonNeg(vals[8])
	raw, ok := vals[9].(string)
	return ratio, ok && raw == "1"
}

// ApplyOutcome updates LearnState with an attempt outcome and optional cache hit ratio sample.
func ApplyOutcome(
	st ilb.LearnState,
	latencyMs, costMicro int64,
	failed bool,
	cacheHitRatioMicro int64,
	hasCacheSample bool,
	gammaMicro, peakGammaMicro, nowMs int64,
) ilb.LearnState {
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

// BuildOutcomeCASArgs formats the ARGV slice for pool_system_outcome_cas.lua.
func BuildOutcomeCASArgs(expectedVer int64, st ilb.LearnState, attemptID string) []any {
	hasOutcomeRaw := "0"
	if st.HasOutcome {
		hasOutcomeRaw = "1"
	}
	hasCacheRaw := "0"
	if st.HasCacheOutcome {
		hasCacheRaw = "1"
	}
	return []any{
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
}
