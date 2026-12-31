package valkey_test

import (
	"os"
	"strings"
	"testing"

	bootstrapvalkey "github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap/valkey"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestCanonicalACLRolesCoverPerPlaneWorkerLeasesAndSnapshotOwner(t *testing.T) {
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
		if err := redisstore.ValidateACLRole(role); err != nil {
			t.Fatalf("ValidateACLRole(%q) = %v", role.Name, err)
		}
		byName[role.Name] = role
	}

	leaseCmds := []string{"+evalsha", "+script|load", "+waitaof", "+hmget", "+hset", "+hdel", "+zadd", "+zrem"}
	for roleName, wantLeaseKey := range map[string]string{
		"acl_exec":      "%RW~{tenant:exl}:lease:worker:node:*",
		"acl_telemetry": "%RW~{tenant:exl}:lease:worker:snapshot:*",
	} {
		role := byName[roleName]
		if strings.Contains(role.KeyPatterns, "{tenant:exl}") {
			t.Errorf("%s root key_patterns must not grant broad {tenant:exl} access", roleName)
		}
		found := false
		for _, sel := range role.Selectors {
			selKeys := aclTokenSet(sel.KeyPatterns)
			if !selKeys[wantLeaseKey] {
				continue
			}
			found = true
			if !selKeys["%RW~{tenant:exl}:exp"] || len(selKeys) != 2 {
				t.Errorf("%s worker lease selector keys = %q", roleName, sel.KeyPatterns)
			}
			selCmds := aclTokenSet(sel.Commands)
			if len(selCmds) != len(leaseCmds) {
				t.Errorf("%s worker lease selector commands = %q; want %v", roleName, sel.Commands, leaseCmds)
			}
			for _, cmd := range leaseCmds {
				if !selCmds[cmd] {
					t.Errorf("%s worker lease selector missing %q", roleName, cmd)
				}
			}
		}
		if !found {
			t.Errorf("%s missing narrow worker lease selector %q", roleName, wantLeaseKey)
		}
	}

	telemetry := byName["acl_telemetry"]
	wantEntityKeys := []string{
		"%R~{tenant:ctl-system}:*",
		"%R~{tenant:ctl-pool}:*",
		"%R~{tenant:ctl-job}:*",
		"%R~{tenant:ctl-decision-trace}:*",
		"%R~{tenant:ctl-attempt}:*",
	}
	wantEntityCmds := []string{"+get", "+hget", "+hmget", "+zrange", "+zcard"}
	foundEntities := false
	foundSeq := false
	for _, sel := range telemetry.Selectors {
		selKeys := aclTokenSet(sel.KeyPatterns)
		if selKeys["%R~{tenant:ctl-system}:*"] {
			foundEntities = true
			if len(selKeys) != len(wantEntityKeys) {
				t.Errorf("acl_telemetry snapshot entity selector keys = %q", sel.KeyPatterns)
			}
			for _, k := range wantEntityKeys {
				if !selKeys[k] {
					t.Errorf("acl_telemetry snapshot entity selector missing %q", k)
				}
			}
			selCmds := aclTokenSet(sel.Commands)
			if len(selCmds) != len(wantEntityCmds) {
				t.Errorf("acl_telemetry snapshot entity selector commands = %q", sel.Commands)
			}
			for _, cmd := range wantEntityCmds {
				if !selCmds[cmd] {
					t.Errorf("acl_telemetry snapshot entity selector missing %q", cmd)
				}
			}
		}
		if selKeys["%RW~{tenant:snapshot}:seq:*"] {
			foundSeq = true
			if len(selKeys) != 1 {
				t.Errorf("acl_telemetry snapshot seq selector keys = %q", sel.KeyPatterns)
			}
			selCmds := aclTokenSet(sel.Commands)
			wantSeqCmds := []string{"+evalsha", "+script|load", "+waitaof", "+get", "+set"}
			if len(selCmds) != len(wantSeqCmds) {
				t.Errorf("acl_telemetry snapshot seq selector commands = %q", sel.Commands)
			}
			for _, cmd := range wantSeqCmds {
				if !selCmds[cmd] {
					t.Errorf("acl_telemetry snapshot seq selector missing %q", cmd)
				}
			}
		}
	}
	if !foundEntities {
		t.Error("acl_telemetry missing read-only snapshot entity selector")
	}
	if !foundSeq {
		t.Error("acl_telemetry missing snapshot sequence selector")
	}
}
