package redisstore

import (
	"strings"
	"testing"
)

func TestACLSetUserRule(t *testing.T) {
	rule, err := ACLSetUserRule(ACLRole{Name: "acl_control", KeyPatterns: `"%RW~{cfg}:*"`, Commands: `"+ping"`}, "secret")
	if err != nil || rule == "" || !strings.Contains(rule, `on ">secret" resetkeys`) {
		t.Fatalf("rule=%q err=%v", rule, err)
	}
	if _, err := ACLSetUserRule(ACLRole{}, `bad"password`); err == nil {
		t.Fatal("expected unsafe password error")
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
