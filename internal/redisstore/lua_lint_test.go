package redisstore

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest"
)

// Static guards on the embedded Lua: deterministic time, single-slot keys,
// required error replies. These catch whole classes of fake/mirror drift.
func TestLuaSourceInvariants(t *testing.T) {
	needsClock := map[string]bool{
		"claim_attempt": true, "renew_lease": true, "complete_attempt": true,
		"reap_expired_leases": true, "reap_draining_system_leases": true, "budget_reserve": true,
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
		body := luaCode(s.Src)
		if needsClock[s.Name] && !strings.Contains(body, "tonumber(ARGV[") {
			t.Errorf("%s: now_ms must arrive via tonumber(ARGV[1])", s.Name)
		}
		if strings.Contains(body, "{pool:") || strings.Contains(body, "{bud:") {
			t.Errorf("%s: literal slot tag in script code; keys arrive via KEYS/ARGV", s.Name)
		}
	}
}

func luaCode(src string) string {
	var code strings.Builder
	for line := range strings.SplitSeq(src, "\n") {
		if !strings.HasPrefix(strings.TrimSpace(line), "--") {
			code.WriteString(line + "\n")
		}
	}
	return code.String()
}

var (
	redisCallRef    = regexp.MustCompile(`\bredis\s*(?:\.\s*p?call\b|\[)`)
	redisCallKeyArg = regexp.MustCompile(`\bredis\s*\.\s*p?call\s*\(\s*(?:'[^']*'|"[^"]*")\s*,\s*([^,)]*)`)
	declaredKeyRef  = regexp.MustCompile(`^KEYS\[[^\]]+\]$`)
)

// luaKeyArgViolations returns every redis.call/pcall key argument that is not
// a plain KEYS[...] reference. A key built in Lua (concatenation, or a local
// holding one) is invisible to per-key ACLs and cluster key declaration.
// This is a regex lint, not a Lua parser, so it fails closed: any reference
// to redis.call/pcall (or redis[...]) whose shape it cannot parse — aliasing,
// a computed command name, indexing — is reported instead of skipped.
func luaKeyArgViolations(code string) []string {
	calls := len(redisCallRef.FindAllStringIndex(code, -1))
	matches := redisCallKeyArg.FindAllStringSubmatch(code, -1)
	var bad []string
	if len(matches) != calls {
		bad = append(bad, "unparsed redis.call shape")
	}
	for _, m := range matches {
		arg := strings.TrimSpace(m[1])
		if strings.Contains(arg, "..") || !declaredKeyRef.MatchString(arg) {
			bad = append(bad, arg)
		}
	}
	return bad
}

func TestLuaKeyArgumentsAreDeclared(t *testing.T) {
	for _, s := range Scripts {
		if bad := luaKeyArgViolations(luaCode(s.Src)); len(bad) > 0 {
			t.Errorf("%s: undeclared key arguments %q", s.Name, bad)
		}
	}
	for _, src := range []string{
		"redis.call('HGET', base .. ':att:' .. aid, 'state')",
		"redis.call('ZREM', KEYS[2] .. ':x', aid)",
		"local k = KEYS[1]\nredis.call('HGET', k, 'state')",
		"redis.pcall(\"HSET\", ARGV[1], 'f', 1)",
		"redis.call ('HGET', base .. ':x', 'state')",
		"local call = redis.call\ncall('HGET', base .. ':x', 'state')",
		"redis.call(cmd, base .. ':x')",
		"redis['call']('HGET', base .. ':x', 'state')",
	} {
		if len(luaKeyArgViolations(src)) == 0 {
			t.Errorf("fixture not rejected: %q", src)
		}
	}
	if bad := luaKeyArgViolations("redis.call('HGET', KEYS[i + 2], 'state')"); len(bad) != 0 {
		t.Errorf("declared key rejected: %q", bad)
	}
}

func TestLuaRequiredErrorReplies(t *testing.T) {
	want := map[string][]string{
		"offer_attempt":                {"ERR_SYSTEM_NOT_ONLINE", "ERR_SYSTEM_NOT_ELIGIBLE", "ERR_SYSTEM_AT_CAPACITY", "ERR_ATTEMPT_CONFLICT"},
		"claim_attempt":                {"ERR_SYSTEM_NOT_ONLINE", "ERR_NO_ATTEMPT", "ERR_ATTEMPT_NOT_CLAIMABLE", "ERR_NO_LEASE"},
		"renew_lease":                  {"ERR_SYSTEM_NOT_ONLINE", "ERR_NO_LEASE", "ERR_FENCE_MISMATCH", "ERR_NOT_HOLDER", "ERR_ATTEMPT_STATE"},
		"complete_attempt":             {"ERR_NO_ATTEMPT", "ERR_NO_LEASE", "ERR_FENCE_MISMATCH", "ERR_NOT_HOLDER", "ERR_ATTEMPT_STATE", "ERR_BAD_OUTCOME", "ERR_CANCELLATION_REQUIRED", "ERR_BAD_MEASURED_USAGE", "ERR_BAD_MEASURED_DURATION", "ERR_BAD_EXECUTOR_DIGEST", "ERR_BAD_LOG_COMPLETE", "ERR_BAD_CACHE_TELEMETRY"},
		"request_attempt_cancellation": {"ERR_ATTEMPT_CONFLICT", "ERR_ATTEMPT_STATE"},
		"append_attempt_logs":          {"ERR_NO_ATTEMPT", "ERR_NO_LEASE", "ERR_FENCE_MISMATCH", "ERR_NOT_HOLDER", "ERR_ATTEMPT_STATE", "ERR_LOG_LIMIT"},
		"reap_expired_leases":          {"reconciling"},
		"reap_draining_system_leases":  {"reconciling", "draining", "drain_reaped"},
		"budget_reserve":               {"ERR_BAD_EST", "ERR_DUP_RESERVATION", "ERR_BUDGET_EXCEEDED"},
		"budget_extend_reservation":    {"ERR_NO_RESERVATION"},
		"budget_protect_reservation":   {"ERR_NO_RESERVATION"},
		"budget_release":               {},
		"budget_settle":                {"ERR_NO_RESERVATION", "ERR_BAD_ACTUAL", "ERR_BUDGET_EXCEEDED", "settled"},
		"reap_expired_reservations":    {},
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
	if len(Scripts) != 26 {
		t.Fatalf("len(Scripts)=%d, want 26", len(Scripts))
	}
	for _, s := range Scripts {
		if ScriptBySHA(s.SHA) != s {
			t.Fatalf("ScriptBySHA(%s) mismatch", s.SHA)
		}
		if s.Name == "" || s.Src == "" || len(s.SHA) != 40 {
			t.Fatalf("script %+v malformed", s)
		}
		if !redistest.HasMirror(s.Name) {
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

var topLevelLocalFuncPattern = regexp.MustCompile(`(?m)^local function\s+([A-Za-z0-9_]+)\s*\(`)

func TestLuaNoDuplicateHelpers(t *testing.T) {
	paths, err := filepath.Glob(filepath.Join("lua", "*.lua"))
	if err != nil {
		t.Fatalf("glob lua/*.lua: %v", err)
	}
	if len(paths) != len(Scripts)+len(ControlScripts) {
		t.Fatalf("lua/*.lua count = %d, want %d", len(paths), len(Scripts)+len(ControlScripts))
	}

	definedIn := map[string][]string{}
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read %s: %v", p, err)
		}
		for _, match := range topLevelLocalFuncPattern.FindAllStringSubmatch(string(raw), -1) {
			name := match[1]
			definedIn[name] = append(definedIn[name], filepath.Base(p))
		}
	}
	for name, files := range definedIn {
		if len(files) > 1 {
			t.Errorf("top-level local function %q is duplicated across %v; extract it into lua/lib/", name, files)
		}
	}

	allScripts := make([]*Script, 0, len(Scripts)+len(ControlScripts))
	allScripts = append(allScripts, Scripts...)
	allScripts = append(allScripts, ControlScripts...)
	for _, s := range allScripts {
		seen := map[string]int{}
		for _, match := range topLevelLocalFuncPattern.FindAllStringSubmatch(s.Src, -1) {
			seen[match[1]]++
		}
		for name, count := range seen {
			if count > 1 {
				t.Errorf("composed script %s redeclares top-level local function %q (%d times)", s.Name, name, count)
			}
		}
	}

	if got := composeLua("return 1"); got != "return 1" {
		t.Fatalf("composeLua with no helpers = %q, want %q", got, "return 1")
	}
}
