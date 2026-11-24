package redisstore

import (
	"strings"
	"testing"
)

// Static guards on the embedded Lua: deterministic time, single-slot keys,
// required error replies. These catch whole classes of fake/mirror drift.
func TestLuaSourceInvariants(t *testing.T) {
	needsClock := map[string]bool{
		"claim_attempt": true, "renew_lease": true, "complete_attempt": true,
		"reap_expired_leases": true, "budget_reserve": true,
		"reap_expired_reservations": true,
	}
	for _, s := range Scripts {
		if strings.Contains(s.Src, "redis.call('TIME'") ||
			strings.Contains(s.Src, `redis.call("TIME"`) ||
			strings.Contains(s.Src, "redis.time") {
			t.Errorf("%s: wall-clock read in script", s.Name)
		}
		if strings.Contains(s.Src, "math.random") {
			t.Errorf("%s: nondeterministic math.random", s.Name)
		}
		if strings.Contains(s.Src, "redis.replicate_commands") {
			t.Errorf("%s: effects replication not allowed", s.Name)
		}
		var code strings.Builder
		for _, line := range strings.Split(s.Src, "\n") {
			if !strings.HasPrefix(strings.TrimSpace(line), "--") {
				code.WriteString(line + "\n")
			}
		}
		body := code.String()
		if needsClock[s.Name] && !strings.Contains(body, "tonumber(ARGV[") {
			t.Errorf("%s: now_ms must arrive via tonumber(ARGV[1])", s.Name)
		}
		if strings.Contains(body, "{pool:") || strings.Contains(body, "{bud:") {
			t.Errorf("%s: literal slot tag in script code; keys arrive via KEYS/ARGV", s.Name)
		}
	}
}

func TestLuaRequiredErrorReplies(t *testing.T) {
	want := map[string][]string{
		"claim_attempt":             {"ERR_SYSTEM_NOT_ONLINE", "ERR_NO_ATTEMPT", "ERR_ATTEMPT_NOT_CLAIMABLE"},
		"renew_lease":               {"ERR_SYSTEM_NOT_ONLINE", "ERR_NO_LEASE", "ERR_FENCE_MISMATCH", "ERR_NOT_HOLDER", "ERR_ATTEMPT_STATE"},
		"complete_attempt":          {"ERR_NO_ATTEMPT", "ERR_NO_LEASE", "ERR_FENCE_MISMATCH", "ERR_NOT_HOLDER", "ERR_ATTEMPT_STATE", "ERR_BAD_OUTCOME"},
		"reap_expired_leases":       {"reconciling"},
		"budget_reserve":            {"ERR_BAD_EST", "ERR_DUP_RESERVATION", "ERR_BUDGET_EXCEEDED"},
		"budget_release":            {},
		"budget_settle":             {"ERR_NO_RESERVATION", "ERR_BAD_ACTUAL", "settled"},
		"reap_expired_reservations": {},
	}
	for name, tokens := range want {
		s := MustScript(name)
		for _, tok := range tokens {
			if !strings.Contains(s.Src, tok) {
				t.Errorf("%s: missing required token %q", name, tok)
			}
		}
	}
}

func TestScriptRegistry(t *testing.T) {
	if len(Scripts) != 8 {
		t.Fatalf("len(Scripts)=%d, want 8", len(Scripts))
	}
	for _, s := range Scripts {
		if ScriptBySHA(s.SHA) != s {
			t.Fatalf("ScriptBySHA(%s) mismatch", s.SHA)
		}
		if s.Name == "" || s.Src == "" || len(s.SHA) != 40 {
			t.Fatalf("script %+v malformed", s)
		}
		if scriptImpls[s.Name] == nil {
			t.Fatalf("no fake mirror registered for %s", s.Name)
		}
	}
	defer func() {
		if recover() == nil {
			t.Fatal("MustScript(unknown) did not panic")
		}
	}()
	MustScript("no_such_script")
}
