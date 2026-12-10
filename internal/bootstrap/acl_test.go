package bootstrap_test

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
)

func TestParseCanonicalACLRoles(t *testing.T) {
	raw, err := os.ReadFile("../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrap.ParseACLRoles(raw)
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
	_, err := bootstrap.ParseACLRoles([]byte(`{"schema_version":1,"roles":[{"name":"x","key_patterns":"\"%RW~{cfg}:*\"","commands":"\"+ping\""},{"name":"x","key_patterns":"\"%RW~{cfg}:*\"","commands":"\"+ping\""}]}`))
	if err == nil {
		t.Fatal("expected duplicate role error")
	}
}

func TestParseACLRolesRejectsUnsafeRoleNameAndMultilineRule(t *testing.T) {
	if _, err := bootstrap.ParseACLRoles([]byte(`{"schema_version":1,"roles":[{"name":"bad\"role","key_patterns":"\"%RW~{cfg}:*\"","commands":"\"+ping\""}]}`)); err == nil {
		t.Fatal("expected unsafe role name error")
	}
	if _, err := bootstrap.ParseACLRoles([]byte(`{"schema_version":1,"roles":[{"name":"x","key_patterns":"\"%RW~{cfg}:*\"\nINJECTION","commands":"\"+ping\""}]}`)); err == nil {
		t.Fatal("expected multiline key pattern error")
	}
}

func TestParseACLRolesRejectsPrivilegeEscalationFragments(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{"unquoted key token", `{"schema_version":1,"roles":[{"name":"x","key_patterns":"\"%RW~{cfg}:*\" ~*","commands":"\"+ping\""}]}`},
		{"legacy universal key selector", `{"schema_version":1,"roles":[{"name":"x","key_patterns":"\"~*\"","commands":"\"+ping\""}]}`},
		{"command category", `{"schema_version":1,"roles":[{"name":"x","key_patterns":"\"%RW~{cfg}:*\"","commands":"\"+ping\" \"+@all\""}]}`},
		{"unquoted command token", `{"schema_version":1,"roles":[{"name":"x","key_patterns":"\"%RW~{cfg}:*\"","commands":"\"+ping\" +set"}]}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := bootstrap.ParseACLRoles([]byte(tc.raw)); err == nil {
				t.Fatal("expected ACL fragment validation error")
			}
		})
	}
}

func TestCanonicalControlACLCoversControlLuaCommands(t *testing.T) {
	raw, err := os.ReadFile("../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrap.ParseACLRoles(raw)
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
	for _, token := range strings.Fields(control) {
		granted[strings.Trim(token, `"`)] = true
	}
	writable := map[string]bool{}
	writeKeyRE := regexp.MustCompile(`^%(?:RW|W)~\{([a-z][a-z0-9]*)`)
	for _, token := range strings.Fields(controlKeys) {
		if match := writeKeyRE.FindStringSubmatch(strings.Trim(token, `"`)); match != nil {
			writable[match[1]] = true
		}
	}
	scripts, err := filepath.Glob("../redisstore/lua/control_*.lua")
	if err != nil || len(scripts) == 0 {
		t.Fatalf("control scripts glob=%v err=%v", scripts, err)
	}
	callRE := regexp.MustCompile(`redis\.call\(['"]([A-Z]+)`)
	keyspaceRE := regexp.MustCompile(`\{([a-z][a-z0-9]*)[^}\n]*\}`)
	for _, script := range scripts {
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

func TestCanonicalTelemetryACLCoversWSTickets(t *testing.T) {
	raw, err := os.ReadFile("../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrap.ParseACLRoles(raw)
	if err != nil {
		t.Fatal(err)
	}
	var telemetryCommands, telemetryKeys string
	for _, role := range roles {
		if role.Name == "acl_telemetry" {
			telemetryCommands = role.Commands
			telemetryKeys = role.KeyPatterns
		}
	}
	if telemetryCommands == "" || telemetryKeys == "" {
		t.Fatal("acl_telemetry missing")
	}
	commands := map[string]bool{}
	for _, token := range strings.Fields(telemetryCommands) {
		commands[strings.Trim(token, `"`)] = true
	}
	for _, required := range []string{"+set", "+getdel"} {
		if !commands[required] {
			t.Errorf("acl_telemetry missing WS-ticket command %q", required)
		}
	}
	for _, forbidden := range []string{"+del", "+evalsha", "+hset"} {
		if commands[forbidden] {
			t.Errorf("acl_telemetry must not leak control-plane command %q", forbidden)
		}
	}
	keys := map[string]bool{}
	for _, token := range strings.Fields(telemetryKeys) {
		keys[strings.Trim(token, `"`)] = true
	}
	if !keys["%RW~{tenant:*}:ws-ticket:*"] {
		t.Errorf("acl_telemetry missing least-privilege WS-ticket key pattern, got %q", telemetryKeys)
	}
	if keys["%RW~{tenant:*"] {
		t.Error("acl_telemetry must not grant broad tenant keyspace %RW~{tenant:*")
	}
}
