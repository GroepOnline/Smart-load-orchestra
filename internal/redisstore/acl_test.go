package redisstore

import (
	"strings"
	"testing"
)

func TestACLSetUserRule(t *testing.T) {
	rule, err := ACLSetUserRule(ACLRole{Name: "acl_control", KeyPatterns: `"%RW~{cfg}:*"`, Commands: `"+ping"`}, "secret")
	want := `reset on ">secret" resetkeys "%RW~{cfg}:*" "+ping"`
	if err != nil || rule != want {
		t.Fatalf("rule=%q want=%q err=%v", rule, want, err)
	}
	if _, err := ACLSetUserRule(ACLRole{Name: "acl_control", KeyPatterns: `"%RW~{cfg}:*"`, Commands: `"+ping"`}, `bad"password`); err == nil {
		t.Fatal("expected unsafe password error")
	}
}

// TestACLSetUserRuleReProvisioning guards the least-privilege contract when an
// existing user is re-provisioned. Valkey treats > and +cmd as additive, so a
// rule without reset would keep the old password and command grants alive.
// The reset token must precede the replacement grants.
func TestACLSetUserRuleReProvisioning(t *testing.T) {
	rule, err := ACLSetUserRule(ACLRole{Name: "acl_control", KeyPatterns: `"%RW~{cfg}:*"`, Commands: `"+get"`}, "new-secret")
	if err != nil {
		t.Fatal(err)
	}
	reset := strings.Index(rule, "reset")
	on := strings.Index(rule, " on ")
	password := strings.Index(rule, `">new-secret"`)
	if reset != 0 || on < 0 || password < 0 || on > password {
		t.Fatalf("reset on must precede the new password: %q", rule)
	}
	firstCommand := strings.Index(rule, `"+get"`)
	if password < 0 || firstCommand < 0 || password > firstCommand {
		t.Fatalf("password must precede the granted commands: %q", rule)
	}
}

func TestACLSetUserRuleRejectsVerticalWhitespacePassword(t *testing.T) {
	role := ACLRole{Name: "acl_control", KeyPatterns: `"%RW~{cfg}:*"`, Commands: `"+ping"`}
	for _, password := range []string{"bad\vpassword", "bad\fpassword"} {
		if _, err := ACLSetUserRule(role, password); err == nil {
			t.Fatalf("expected whitespace password %q to be rejected", password)
		}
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
