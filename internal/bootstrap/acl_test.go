package bootstrap_test

import (
	"os"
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
	_, err := bootstrap.ParseACLRoles([]byte(`{"schema_version":1,"roles":[{"name":"x","key_patterns":"k","commands":"c"},{"name":"x","key_patterns":"k","commands":"c"}]}`))
	if err == nil {
		t.Fatal("expected duplicate role error")
	}
}

func TestParseACLRolesRejectsUnsafeRoleNameAndMultilineRule(t *testing.T) {
	if _, err := bootstrap.ParseACLRoles([]byte(`{"schema_version":1,"roles":[{"name":"bad\"role","key_patterns":"k","commands":"c"}]}`)); err == nil {
		t.Fatal("expected unsafe role name error")
	}
	if _, err := bootstrap.ParseACLRoles([]byte(`{"schema_version":1,"roles":[{"name":"x","key_patterns":"k\nINJECTION","commands":"c"}]}`)); err == nil {
		t.Fatal("expected multiline key pattern error")
	}
}
