package valkey_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	bootstrapvalkey "github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap/valkey"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestParseCanonicalACLRoles(t *testing.T) {
	raw, err := os.ReadFile("../../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrapvalkey.ParseACLRoles(raw)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"acl_control", "acl_exec", "acl_telemetry", "acl_relay", "acl_auth_sync"}
	if len(roles) != len(want) {
		t.Fatalf("len(roles)=%d, want %d", len(roles), len(want))
	}
	for i, name := range want {
		if roles[i].Name != name {
			t.Fatalf("role %d=%q, want %q", i, roles[i].Name, name)
		}
	}
}

func TestParseACLRolesRejectsDuplicates(t *testing.T) {
	_, err := bootstrapvalkey.ParseACLRoles([]byte(`{"schema_version":2,"roles":[{"name":"x","key_patterns":"\"%RW~{cfg}:*\"","commands":"\"+ping\""},{"name":"x","key_patterns":"\"%RW~{cfg}:*\"","commands":"\"+ping\""}]}`))
	if err == nil {
		t.Fatal("expected duplicate role error")
	}
}

func TestParseACLRolesRejectsSchemaVersionOne(t *testing.T) {
	_, err := bootstrapvalkey.ParseACLRoles([]byte(`{"schema_version":1,"roles":[{"name":"x","key_patterns":"\"%RW~{cfg}:*\"","commands":"\"+ping\""}]}`))
	if err == nil || !strings.Contains(err.Error(), "schema_version must be 2") {
		t.Fatalf("schema v1 error=%v", err)
	}
}

func TestParseACLRolesRejectsUnsafeRoleNameAndMultilineRule(t *testing.T) {
	if _, err := bootstrapvalkey.ParseACLRoles([]byte(`{"schema_version":2,"roles":[{"name":"bad\"role","key_patterns":"\"%RW~{cfg}:*\"","commands":"\"+ping\""}]}`)); err == nil {
		t.Fatal("expected unsafe role name error")
	}
	if _, err := bootstrapvalkey.ParseACLRoles([]byte(`{"schema_version":2,"roles":[{"name":"x","key_patterns":"\"%RW~{cfg}:*\"\nINJECTION","commands":"\"+ping\""}]}`)); err == nil {
		t.Fatal("expected multiline key pattern error")
	}
}

func TestParseACLRolesRejectsPrivilegeEscalationFragments(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{"unknown key field typo", `{"schema_version":2,"roles":[{"name":"x","cey_patterns":"\"%RW~{cfg}:*\"","commands":"\"+ping\""}]}`, "unknown field"},
		{"unquoted key token", `{"schema_version":2,"roles":[{"name":"x","key_patterns":"\"%RW~{cfg}:*\" ~*","commands":"\"+ping\""}]}`, "not a quoted single token"},
		{"legacy universal key selector", `{"schema_version":2,"roles":[{"name":"x","key_patterns":"\"~*\"","commands":"\"+ping\""}]}`, "missing explicit"},
		{"universal key selector", `{"schema_version":2,"roles":[{"name":"x","key_patterns":"\"%RW~*\"","commands":"\"+ping\""}]}`, "universal key pattern"},
		{"command category", `{"schema_version":2,"roles":[{"name":"x","key_patterns":"\"%RW~{cfg}:*\"","commands":"\"+ping\" \"+@all\""}]}`, "command categories"},
		{"unquoted command token", `{"schema_version":2,"roles":[{"name":"x","key_patterns":"\"%RW~{cfg}:*\"","commands":"\"+ping\" +set"}]}`, "not a quoted single token"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := bootstrapvalkey.ParseACLRoles([]byte(tc.raw))
			if err == nil {
				t.Fatal("expected ACL fragment validation error")
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", err, tc.want)
			}
		})
	}
}

func TestCanonicalControlACLCoversControlLuaCommands(t *testing.T) {
	raw, err := os.ReadFile("../../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrapvalkey.ParseACLRoles(raw)
	if err != nil {
		t.Fatal(err)
	}
	var control, controlKeys string
	for _, role := range roles {
		if role.Name == "acl_control" {
			control = role.Commands
			controlKeys = role.KeyPatterns
		}
	}
	if control == "" || controlKeys == "" {
		t.Fatal("acl_control missing")
	}
	granted := map[string]bool{}
	for token := range strings.FieldsSeq(control) {
		granted[strings.Trim(token, `"`)] = true
	}
	writable := map[string]bool{}
	writeKeyRE := regexp.MustCompile(`^%(?:RW|W)~\{([a-z][a-z0-9]*)`)
	for token := range strings.FieldsSeq(controlKeys) {
		if match := writeKeyRE.FindStringSubmatch(strings.Trim(token, `"`)); match != nil {
			writable[match[1]] = true
		}
	}
	scripts, err := filepath.Glob("../../redisstore/lua/control_*.lua")
	if err != nil || len(scripts) == 0 {
		t.Fatalf("control scripts glob=%v err=%v", scripts, err)
	}
	callRE := regexp.MustCompile(`redis\.call\(['"]([A-Z]+)`)
	keyspaceRE := regexp.MustCompile(`\{([a-z][a-z0-9]*)[^}\n]*\}`)
	nonControlScripts := map[string]bool{
		"control_outbox_bridge.lua":        true, // owned by acl_relay
		"control_webhook_dlq_put.lua":      true, // owned by acl_relay/acl_telemetry
		"control_webhook_dlq_update.lua":   true, // owned by acl_relay/acl_telemetry
		"control_webhook_dlq_delete.lua":   true, // owned by acl_relay/acl_telemetry
		"control_webhook_dlq_backfill.lua": true, // owned by acl_telemetry
		"control_webhook_dlq_reap.lua":     true, // owned by acl_relay/acl_telemetry
	}
	for _, script := range scripts {
		if nonControlScripts[filepath.Base(script)] {
			continue
		}
		body, err := os.ReadFile(script)
		if err != nil {
			t.Fatal(err)
		}
		for _, match := range callRE.FindAllStringSubmatch(string(body), -1) {
			command := "+" + strings.ToLower(match[1])
			if !granted[command] {
				t.Errorf("%s uses %s but acl_control lacks %q", filepath.Base(script), match[1], command)
			}
		}
		for _, match := range keyspaceRE.FindAllStringSubmatch(string(body), -1) {
			if !writable[match[1]] {
				t.Errorf("%s uses keyspace {%s:*} but acl_control lacks a write grant", filepath.Base(script), match[1])
			}
		}
	}
}

func TestCanonicalRelayACLCoversOutboxBridge(t *testing.T) {
	raw, err := os.ReadFile("../../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrapvalkey.ParseACLRoles(raw)
	if err != nil {
		t.Fatal(err)
	}
	var relay *redisstore.ACLRole
	for i := range roles {
		if roles[i].Name == "acl_relay" {
			relay = &roles[i]
		}
	}
	if relay == nil {
		t.Fatal("acl_relay missing")
	}
	commands := aclTokenSet(relay.Commands)
	for _, required := range []string{"+evalsha", "+script|load", "+waitaof", "+xadd", "+xlen", "+hget", "+hset", "+hdel", "+zrem", "+zscore"} {
		if !commands[required] {
			t.Errorf("acl_relay missing outbox bridge command %q", required)
		}
	}
	for _, forbidden := range []string{"+xpending"} {
		if commands[forbidden] {
			t.Errorf("acl_relay unexpectedly grants unused command %q", forbidden)
		}
	}
	keys := aclTokenSet(relay.KeyPatterns)
	if !keys["%RW~{ev:*"] {
		t.Errorf("acl_relay keys=%q, missing write grant for {ev:*", relay.KeyPatterns)
	}
	if keys["%R~{cfg}:*"] {
		t.Errorf("acl_relay keys=%q, unexpectedly grants unused read access to {cfg:*", relay.KeyPatterns)
	}
}

func TestCanonicalControlACLCoversWorkflowConcurrencyMigrationScan(t *testing.T) {
	raw, err := os.ReadFile("../../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrapvalkey.ParseACLRoles(raw)
	if err != nil {
		t.Fatal(err)
	}
	var control *redisstore.ACLRole
	for i := range roles {
		if roles[i].Name == "acl_control" {
			control = &roles[i]
		}
	}
	if control == nil {
		t.Fatal("acl_control missing")
	}
	commands := aclTokenSet(control.Commands)
	if !commands["+scan"] {
		t.Fatal("acl_control lacks +scan required by workflow-concurrency migration")
	}
	if !commands["+zscan"] {
		t.Fatal("acl_control lacks +zscan required by pool system-leases backfill and drain fallback")
	}
	keys := aclTokenSet(control.KeyPatterns)
	if !keys["%RW~{tenant:*"] {
		t.Fatal("acl_control lacks tenant keyspace required by workflow-concurrency migration")
	}
	if !keys["%RW~{pool:*"] {
		t.Fatal("acl_control lacks pool keyspace required by pool system-leases backfill")
	}
}

func TestCanonicalTelemetryACLCoversWSTickets(t *testing.T) {
	raw, err := os.ReadFile("../../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrapvalkey.ParseACLRoles(raw)
	if err != nil {
		t.Fatal(err)
	}
	var telemetry *redisstore.ACLRole
	for i := range roles {
		if roles[i].Name == "acl_telemetry" {
			telemetry = &roles[i]
		}
	}
	if telemetry == nil {
		t.Fatal("acl_telemetry missing")
	}
	commands := aclTokenSet(telemetry.Commands)
	for _, forbidden := range []string{"+set", "+getdel", "+del", "+evalsha", "+hset"} {
		if commands[forbidden] {
			t.Errorf("acl_telemetry root must not grant broad write command %q", forbidden)
		}
	}
	keys := aclTokenSet(telemetry.KeyPatterns)
	if keys["%RW~{tenant:*}:ws-ticket:*"] {
		t.Error("acl_telemetry root must not mix WS-ticket keys with stream commands")
	}
	if keys["%RW~{tenant:*"] {
		t.Error("acl_telemetry must not grant broad tenant keyspace %RW~{tenant:*")
	}
	if len(telemetry.Selectors) != 10 {
		t.Fatalf("acl_telemetry selectors len=%d, want 10", len(telemetry.Selectors))
	}
	selector := telemetry.Selectors[0]
	selectorKeys := aclTokenSet(selector.KeyPatterns)
	if !selectorKeys["%RW~{tenant:*}:ws-ticket:*"] || len(selectorKeys) != 1 {
		t.Fatalf("WS-ticket selector keys=%q", selector.KeyPatterns)
	}
	selectorCommands := aclTokenSet(selector.Commands)
	for _, required := range []string{"+set", "+getdel"} {
		if !selectorCommands[required] {
			t.Errorf("WS-ticket selector missing command %q", required)
		}
	}
	if len(selectorCommands) != 2 {
		t.Fatalf("WS-ticket selector commands=%q", selector.Commands)
	}
	dlqSelector := telemetry.Selectors[1]
	dlqKeys := aclTokenSet(dlqSelector.KeyPatterns)
	if !dlqKeys["%RW~{dlq:*"] || len(dlqKeys) != 1 {
		t.Fatalf("DLQ selector keys=%q", dlqSelector.KeyPatterns)
	}
	dlqCommands := aclTokenSet(dlqSelector.Commands)
	for _, required := range []string{"+evalsha", "+script|load", "+waitaof", "+hget", "+hset", "+hvals", "+hdel", "+hlen", "+zadd", "+zrem"} {
		if !dlqCommands[required] {
			t.Errorf("DLQ selector missing command %q", required)
		}
	}
	readSelector := telemetry.Selectors[2]
	readKeys := aclTokenSet(readSelector.KeyPatterns)
	if !readKeys["%R~{tenant:ctl-secret-ref}:*"] || !readKeys["%R~{tenant:ctl-webhook-destination}:*"] || len(readKeys) != 2 {
		t.Fatalf("webhook/secret-ref read selector keys=%q", readSelector.KeyPatterns)
	}
	idemSelector := telemetry.Selectors[3]
	idemKeys := aclTokenSet(idemSelector.KeyPatterns)
	if !idemKeys["%RW~{tenant:*}:idem:*"] || len(idemKeys) != 1 {
		t.Fatalf("idem selector keys=%q", idemSelector.KeyPatterns)
	}
	idemCommands := aclTokenSet(idemSelector.Commands)
	for _, forbidden := range []string{"+get", "+zadd", "+zrem", "+zrange"} {
		if idemCommands[forbidden] {
			t.Errorf("idem selector must not grant event-only command %q", forbidden)
		}
	}
	eventSelector := telemetry.Selectors[4]
	eventKeys := aclTokenSet(eventSelector.KeyPatterns)
	if !eventKeys["%RW~{tenant:ctl-event}:*"] || len(eventKeys) != 1 {
		t.Fatalf("ctl-event selector keys=%q", eventSelector.KeyPatterns)
	}
	eventCommands := aclTokenSet(eventSelector.Commands)
	for _, required := range []string{"+get", "+zadd", "+zrem", "+zrange"} {
		if !eventCommands[required] {
			t.Errorf("ctl-event selector missing filtered event command %q", required)
		}
	}
}

func aclTokenSet(raw string) map[string]bool {
	set := map[string]bool{}
	for token := range strings.FieldsSeq(raw) {
		set[strings.Trim(token, `"`)] = true
	}
	return set
}

func TestCanonicalACLRolesGrantAskingForClusterRoles(t *testing.T) {
	raw, err := os.ReadFile("../../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrapvalkey.ParseACLRoles(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, role := range roles {
		cmds := aclTokenSet(role.Commands)
		if cmds["+cluster|slots"] && !cmds["+asking"] {
			t.Errorf("role %q grants +cluster|slots but omits +asking", role.Name)
		}
		if cmds["+cluster|slots"] && !cmds["+cluster|shards"] {
			t.Errorf("role %q grants +cluster|slots but omits +cluster|shards", role.Name)
		}
	}
}

func TestCanonicalACLRolesCoverDPoPReplay(t *testing.T) {
	raw, err := os.ReadFile("../../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrapvalkey.ParseACLRoles(raw)
	if err != nil {
		t.Fatal(err)
	}
	byName := make(map[string]redisstore.ACLRole, len(roles))
	for _, role := range roles {
		byName[role.Name] = role
	}

	expected := map[string]string{
		"acl_control":   "%RW~{dpop:control:*}:*",
		"acl_exec":      "%RW~{dpop:node:*}:*",
		"acl_telemetry": "%RW~{dpop:telemetry:*}:*",
	}
	for roleName, wantKeyPattern := range expected {
		role, ok := byName[roleName]
		if !ok {
			t.Fatalf("role %q missing from configs/valkey-acl.json", roleName)
		}
		if strings.Contains(role.KeyPatterns, "{dpop:") {
			t.Errorf("role %q root key_patterns must not mix DPoP replay keys with unrelated commands", roleName)
		}
		if roleName == "acl_exec" {
			rootCmds := aclTokenSet(role.Commands)
			if rootCmds["+set"] {
				t.Errorf("acl_exec root commands must not grant broad +set outside DPoP selector")
			}
		}
		found := false
		for _, sel := range role.Selectors {
			selKeys := aclTokenSet(sel.KeyPatterns)
			if !selKeys[wantKeyPattern] {
				continue
			}
			found = true
			if len(selKeys) != 1 {
				t.Errorf("role %q DPoP selector keys = %q; want only %q", roleName, sel.KeyPatterns, wantKeyPattern)
			}
			selCmds := aclTokenSet(sel.Commands)
			if !selCmds["+set"] || len(selCmds) != 1 {
				t.Errorf("role %q DPoP selector commands = %q; want only +set", roleName, sel.Commands)
			}
		}
		if !found {
			t.Errorf("role %q missing least-privilege DPoP replay selector %q", roleName, wantKeyPattern)
		}
	}
	for _, other := range []string{"acl_relay", "acl_auth_sync"} {
		role := byName[other]
		if strings.Contains(role.KeyPatterns, "{dpop:") {
			t.Errorf("role %q unexpectedly grants DPoP replay key access", other)
		}
		for _, sel := range role.Selectors {
			if strings.Contains(sel.KeyPatterns, "{dpop:") {
				t.Errorf("role %q unexpectedly grants DPoP replay selector access", other)
			}
		}
	}
}

func TestCanonicalACLRolesCoverAuthRevocation(t *testing.T) {
	raw, err := os.ReadFile("../../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrapvalkey.ParseACLRoles(raw)
	if err != nil {
		t.Fatal(err)
	}
	byName := make(map[string]redisstore.ACLRole, len(roles))
	for _, role := range roles {
		byName[role.Name] = role
	}

	type wantSelector struct {
		keyPattern string
		commands   []string
	}
	expected := map[string]wantSelector{
		"acl_control": {
			keyPattern: "%RW~{auth}:revocation:*",
			commands:   []string{"+evalsha", "+script|load", "+waitaof", "+get", "+set", "+del", "+incr", "+hget", "+hset", "+hdel", "+hgetall", "+hlen", "+zadd", "+zrem", "+zrange", "+zrangebyscore", "+zcount", "+xadd", "+xrange", "+xrevrange"},
		},
		"acl_exec": {
			keyPattern: "%R~{auth}:revocation:*",
			commands:   []string{"+get", "+hgetall", "+xrange", "+xrevrange"},
		},
		"acl_telemetry": {
			keyPattern: "%R~{auth}:revocation:*",
			commands:   []string{"+get", "+hgetall", "+xrange", "+xrevrange"},
		},
	}

	for roleName, want := range expected {
		role, ok := byName[roleName]
		if !ok {
			t.Fatalf("role %q missing from configs/valkey-acl.json", roleName)
		}
		if strings.Contains(role.KeyPatterns, "{auth}:revocation:") {
			t.Errorf("role %q root key_patterns must not mix auth revocation keys with unrelated commands", roleName)
		}
		found := false
		for _, sel := range role.Selectors {
			selKeys := aclTokenSet(sel.KeyPatterns)
			if !selKeys[want.keyPattern] {
				continue
			}
			found = true
			if len(selKeys) != 1 {
				t.Errorf("role %q revocation selector keys = %q; want only %q", roleName, sel.KeyPatterns, want.keyPattern)
			}
			selCmds := aclTokenSet(sel.Commands)
			if len(selCmds) != len(want.commands) {
				t.Errorf("role %q revocation selector commands = %q; want %v", roleName, sel.Commands, want.commands)
			}
			for _, cmd := range want.commands {
				if !selCmds[cmd] {
					t.Errorf("role %q revocation selector missing command %q", roleName, cmd)
				}
			}
		}
		if !found {
			t.Errorf("role %q missing least-privilege revocation selector %q", roleName, want.keyPattern)
		}
	}

	for _, other := range []string{"acl_relay", "acl_auth_sync"} {
		role := byName[other]
		if strings.Contains(role.KeyPatterns, "{auth}:revocation:") {
			t.Errorf("role %q unexpectedly grants auth revocation key access", other)
		}
		for _, sel := range role.Selectors {
			if strings.Contains(sel.KeyPatterns, "{auth}:revocation:") {
				t.Errorf("role %q unexpectedly grants auth revocation selector access", other)
			}
		}
	}
}

func TestCanonicalControlACLCoversILBPolicyPubSub(t *testing.T) {
	raw, err := os.ReadFile("../../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrapvalkey.ParseACLRoles(raw)
	if err != nil {
		t.Fatal(err)
	}
	var control *redisstore.ACLRole
	for i := range roles {
		if roles[i].Name == "acl_control" {
			control = &roles[i]
		}
	}
	if control == nil {
		t.Fatal("acl_control missing")
	}
	cmds := aclTokenSet(control.Commands)
	for _, req := range []string{"+publish", "+subscribe", "+unsubscribe"} {
		if !cmds[req] {
			t.Errorf("acl_control missing ILB Pub/Sub command %q", req)
		}
	}
	channels := aclTokenSet(control.ChannelPatterns)
	if !channels["&{tenant:ctl-ilb-policy}:*"] {
		t.Errorf("acl_control channel_patterns=%q missing &{tenant:ctl-ilb-policy}:*", control.ChannelPatterns)
	}
}
