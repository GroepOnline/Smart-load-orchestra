package redisstore

import (
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest"
)

func TestControlLuaSourceInvariants(t *testing.T) {
	needsClock := map[string]bool{
		"control_entity_create":                  true,
		"control_entity_create_lifecycle":        true,
		"control_entity_save":                    true,
		"control_entity_save_journal":            true,
		"control_entity_remove_journal":          true,
		"control_approval_create_lifecycle":      true,
		"control_approval_save":                  true,
		"control_approval_save_journal":          true,
		"control_approval_remove_journal":        true,
		"control_event_create_lifecycle":         true,
		"control_event_save":                     true,
		"control_event_save_journal":             true,
		"control_event_remove_journal":           true,
		"control_event_trigger_create_lifecycle": true,
		"control_event_trigger_save":             true,
		"control_event_trigger_save_journal":     true,
		"control_event_trigger_remove_journal":   true,
		"control_event_reap":                     true,
		"control_decision_trace_reap":            true,
		"control_attempt_create_lifecycle":       true,
		"control_attempt_save":                   true,
		"control_attempt_save_journal":           true,
		"control_attempt_remove_journal":         true,
		"entity_journal_reap":                    true,
		"control_rule_version_put":               true,
		"control_exl_acquire":                    true,
		"control_exl_acquire_next":               true,
		"control_exl_renew":                      true,
		"control_exl_verify":                     true,
		"control_exl_release":                    true,
		"control_exl_reap":                       true,
		"control_idem_begin":                     true,
		"control_idem_commit":                    true,
		"control_pool_job_meta":                  true,
		"control_outbox_bridge":                  true,
		"control_event_trigger_dlq":              true,
		"pool_backlog_enqueue":                   true,
	}
	for _, s := range ControlScripts {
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
		for _, tag := range []string{"{pool:", "{bud:", "{tenant:", "{ev:", "{log:"} {
			if strings.Contains(body, tag) {
				t.Errorf("%s: literal slot tag %s in script code; keys arrive via KEYS/ARGV", s.Name, tag)
			}
		}
		if bad := luaKeyArgViolations(body); len(bad) > 0 {
			t.Errorf("%s: undeclared key arguments %q", s.Name, bad)
		}
	}
}

func TestControlScriptRegistry(t *testing.T) {
	if len(ControlScripts) != 101 {
		t.Fatalf("len(ControlScripts)=%d, want 101", len(ControlScripts))
	}
	for _, s := range ControlScripts {
		if ControlScriptBySHA(s.SHA) != s {
			t.Fatalf("ControlScriptBySHA(%s) mismatch", s.SHA)
		}
		if MustControlScript(s.Name) != s {
			t.Fatalf("MustControlScript(%s) mismatch", s.Name)
		}
		if s.Name == "" || s.Src == "" || len(s.SHA) != 40 {
			t.Fatalf("control script %+v malformed", s)
		}
		if !redistest.HasMirror(s.Name) {
			t.Fatalf("no fake mirror registered for %s", s.Name)
		}
	}
	if ControlScriptBySHA("0000000000000000000000000000000000000000") != nil {
		t.Fatal("ControlScriptBySHA returned non-nil for unknown SHA")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("MustControlScript(unknown) did not panic")
		}
	}()
	MustControlScript("no_such_control_script")
}
