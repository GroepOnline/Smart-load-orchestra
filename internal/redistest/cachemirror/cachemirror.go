// Package cachemirror validates and writes cache telemetry fields for the
// in-memory redistest Lua script mirrors.
package cachemirror

import "encoding/json"

const maxBytes = 4096

// ValidateJSON returns false when raw is non-empty and either exceeds maxBytes
// or is not a valid JSON object.
func ValidateJSON(raw string) bool {
	if raw == "" {
		return true
	}
	if len(raw) > maxBytes {
		return false
	}
	var obj map[string]any
	return json.Unmarshal([]byte(raw), &obj) == nil && obj != nil
}

// ApplyOutcomeCAS copies optional cache hit-ratio fields into the mirrored system hash.
func ApplyOutcomeCAS(h map[string]string, args []string) {
	if len(args) >= 10 && args[9] == "1" {
		h["learn_cache_hit_ratio_micro"] = args[8]
		h["learn_has_cache_outcome"] = "1"
	}
}

// WriteCompletedAttempt writes terminal attempt evidence fields into the mirrored attempt hash.
func WriteCompletedAttempt(att map[string]string, nowRaw, outcome, reason, outcomeClass, measuredRaw, executorDigest, measuredDurationRaw, logComplete, cacheTelemetry, revRaw string) {
	att["state"] = outcome
	att["completed_ms"] = nowRaw
	att["outcome_reason"] = reason
	att["outcome_class"] = outcomeClass
	att["measured_usage"] = measuredRaw
	if executorDigest != "" {
		att["executor_digest"] = executorDigest
	}
	if measuredDurationRaw != "" {
		att["measured_duration_ms"] = measuredDurationRaw
	}
	if logComplete != "" {
		att["log_complete"] = logComplete
	}
	if cacheTelemetry != "" {
		att["cache_telemetry"] = cacheTelemetry
	}
	att["revision"] = revRaw
	delete(att, "lease_exp")
}
