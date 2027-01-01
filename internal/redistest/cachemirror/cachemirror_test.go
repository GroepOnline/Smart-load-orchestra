package cachemirror

import (
	"strings"
	"testing"
)

func TestCacheMirrorHelpers(t *testing.T) {
	if !ValidateJSON("") || !ValidateJSON(`{"hits":1}`) {
		t.Fatal("expected valid JSON to pass")
	}
	if ValidateJSON("{bad") || ValidateJSON("[]") || ValidateJSON(strings.Repeat("a", maxBytes+1)) {
		t.Fatal("expected invalid or oversized JSON to fail")
	}
	h := map[string]string{}
	ApplyOutcomeCAS(h, make([]string, 8))
	if len(h) != 0 {
		t.Fatalf("expected no fields for short args, got %v", h)
	}
	args := make([]string, 10)
	args[8] = "600000"
	args[9] = "1"
	ApplyOutcomeCAS(h, args)
	if h["learn_cache_hit_ratio_micro"] != "600000" || h["learn_has_cache_outcome"] != "1" {
		t.Fatalf("unexpected hash: %v", h)
	}
	att := map[string]string{"lease_exp": "100"}
	WriteCompletedAttempt(att, "200", "succeeded", "0", "succeeded", "5", "sha256:abc", "12", "true", `{"hits":1}`, "2")
	if att["cache_telemetry"] != `{"hits":1}` || att["lease_exp"] != "" || att["revision"] != "2" {
		t.Fatalf("unexpected att: %v", att)
	}
}
