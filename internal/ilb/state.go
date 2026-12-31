package ilb

import "math"

// This file holds the pure learning-state transitions. They take and return
// values rather than mutating shared state, so the store layer can apply them
// as CAS writes or as a strictly ordered per-pool sequence and replay them
// deterministically.

// UpdateOnAssign returns the state after the arm was selected once in the
// current decision round: its discounted count grows by one whole unit. The
// engine is expected to have already discounted every arm in the pool with
// DecayCounts for this round.
func UpdateOnAssign(st LearnState) LearnState {
	st.AssignmentsMicro = addNonnegative(max(0, st.AssignmentsMicro), microScale)
	return st
}

// UpdateOnOutcome folds one measured attempt outcome into the trackers. On a
// cold tracker the first sample initializes both EWMAs directly instead of
// decaying from zero. LatencyMs and CostMicro arrive already in the store's
// units (latency converts to micro-ms internally; cost is micro billing
// units).
func UpdateOnOutcome(st LearnState, latencyMs, costMicro int64, failed bool, gammaMicro, peakGammaMicro, nowMs int64) LearnState {
	return UpdateOnOutcomeWithCache(st, latencyMs, costMicro, failed, 0, false, gammaMicro, peakGammaMicro, nowMs)
}

// UpdateOnOutcomeWithCache folds one measured attempt outcome and optional
// quantized cache hit ratio ([0, 1_000_000]) into the per-system trackers.
func UpdateOnOutcomeWithCache(st LearnState, latencyMs, costMicro int64, failed bool, cacheHitRatioMicro int64, hasCacheSample bool, gammaMicro, peakGammaMicro, nowMs int64) LearnState {
	sample := min(max(0, latencyMs), math.MaxInt64/microScale) * microScale
	if !st.hasOutcome() {
		st.LatencyMicro = sample
		st.LatencyPeakMicro = sample
		st.CostMicro = costMicro
	} else {
		st.LatencyMicro = UpdateEWMA(st.LatencyMicro, sample, gammaMicro)
		st.LatencyPeakMicro = UpdatePeakEWMA(st.LatencyPeakMicro, sample, peakGammaMicro)
		st.CostMicro = UpdateEWMA(st.CostMicro, costMicro, gammaMicro)
	}
	if hasCacheSample {
		clamped := min(max(0, cacheHitRatioMicro), microScale)
		if !st.HasCacheOutcome || gammaMicro <= 0 {
			st.CacheHitRatioMicro = clamped
		} else {
			st.CacheHitRatioMicro = UpdateEWMA(st.CacheHitRatioMicro, clamped, gammaMicro)
		}
		st.HasCacheOutcome = true
	}
	if failed {
		st.ErrStreak = addNonnegative(max(0, st.ErrStreak), 1)
	} else {
		st.ErrStreak = 0
	}
	st.LastOutcomeMs = nowMs
	st.HasOutcome = true
	return st
}
