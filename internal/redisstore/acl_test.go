package redisstore

import (
	"strings"
	"testing"
)

func TestACLSetUserRule(t *testing.T) {
	rule, err := ACLSetUserRule(ACLRole{Name: "acl_control", KeyPatterns: `"%RW~{cfg}:*"`, Commands: `"+ping"`}, "secret")
	want := `on resetpass ">secret" resetcommands resetkeys "%RW~{cfg}:*" "+ping"`
	if err != nil || rule != want {
		t.Fatalf("rule=%q want=%q err=%v", rule, want, err)
	}
	if _, err := ACLSetUserRule(ACLRole{}, `bad"password`); err == nil {
		t.Fatal("expected unsafe password error")
	}
}

// TestACLSetUserRuleReProvisioning guards the least-privilege contract when an
// existing user is re-provisioned. Valkey treats > and +cmd as additive, so a
// rule without resetpass/resetcommands would keep the old password and command
// grants alive. The reset tokens must precede the grants they clear.
func TestACLSetUserRuleReProvisioning(t *testing.T) {
	rule, err := ACLSetUserRule(ACLRole{KeyPatterns: `"~{cfg}:*"`, Commands: `"+get"`}, "new-secret")
	if err != nil {
		t.Fatal(err)
	}
	resetPass := strings.Index(rule, "resetpass")
	password := strings.Index(rule, `">new-secret"`)
	if resetPass < 0 || password < 0 || resetPass > password {
		t.Fatalf("resetpass must precede the new password: %q", rule)
	}
	resetCommands := strings.Index(rule, "resetcommands")
	firstCommand := strings.Index(rule, `"+get"`)
	if resetCommands < 0 || firstCommand < 0 || resetCommands > firstCommand {
		t.Fatalf("resetcommands must precede the granted commands: %q", rule)
	}
}

func TestBootstrapKey(t *testing.T) {
	key, err := BootstrapKey("config", "pool", "pool_123")
	if err != nil || key != "{cfg}:bootstrap:config:pool:pool_123" {
		t.Fatalf("key=%q err=%v", key, err)
	}
	if _, err := BootstrapKey("bad{part"); err == nil {
		t.Fatal("expected bad key error")
	}
}
