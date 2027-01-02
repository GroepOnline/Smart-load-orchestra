package valkey_test

import (
	"os"
	"strings"
	"testing"

	bootstrapvalkey "github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap/valkey"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

func loadCanonicalExecRole(t *testing.T) redisstore.ACLRole {
	t.Helper()
	raw, err := os.ReadFile("../../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrapvalkey.ParseACLRoles(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, role := range roles {
		if err := redisstore.ValidateACLRole(role); err != nil {
			t.Fatalf("ValidateACLRole(%q) = %v", role.Name, err)
		}
		if role.Name == "acl_exec" {
			return role
		}
	}
	t.Fatal("acl_exec missing from configs/valkey-acl.json")
	return redisstore.ACLRole{}
}

func assertExactTokenSet(t *testing.T, label, raw string, want []string) {
	t.Helper()
	got := aclTokenSet(raw)
	if len(got) != len(want) {
		t.Errorf("%s = %q (len %d); want %v", label, raw, len(got), want)
	}
	for _, tok := range want {
		if !got[tok] {
			t.Errorf("%s missing %q (got %q)", label, tok, raw)
		}
	}
}

func TestCanonicalExecACLDrainReapAndCachePresignSelectors(t *testing.T) {
	execRole := loadCanonicalExecRole(t)

	if strings.Contains(execRole.KeyPatterns, "{tenant:*") {
		t.Fatalf("acl_exec root key_patterns must not grant wildcard tenant access: %q", execRole.KeyPatterns)
	}
	rootCmds := aclTokenSet(execRole.Commands)
	if rootCmds["+set"] {
		t.Errorf("acl_exec root commands must not grant broad +set: %q", execRole.Commands)
	}
	for _, wantRootCmd := range []string{"+get", "+zscan"} {
		if !rootCmds[wantRootCmd] {
			t.Errorf("acl_exec root commands missing %q for pool drain reap: %q", wantRootCmd, execRole.Commands)
		}
	}

	drainingCompleteKey := "%R~" + redisstore.SystemDrainingIndexBackfillCompleteKey()
	drainingIndexKey := "%RW~" + redisstore.SystemDrainingIndexKey()
	systemEntKey := "%RW~{tenant:ctl-system}:ent:*"

	wantDrainKeys := []string{drainingCompleteKey, drainingIndexKey, systemEntKey}
	wantDrainCmds := []string{
		"+evalsha", "+script|load", "+waitaof",
		"+get", "+hget", "+hmget", "+zrange", "+zrangebyscore", "+zrem",
	}

	wantCacheKeys := []string{
		"%R~{tenant:ctl-cache-store}:ent:*",
		"%R~{tenant:ctl-pool}:ent:*",
		"%R~{tenant:ctl-secret-ref}:ent:*",
	}
	wantCacheCmds := []string{"+hget", "+hmget"}

	foundDrain := false
	foundCache := false
	for _, sel := range execRole.Selectors {
		keys := aclTokenSet(sel.KeyPatterns)
		if keys[drainingIndexKey] {
			foundDrain = true
			assertExactTokenSet(t, "acl_exec draining selector keys", sel.KeyPatterns, wantDrainKeys)
			assertExactTokenSet(t, "acl_exec draining selector commands", sel.Commands, wantDrainCmds)
		}
		if keys["%R~{tenant:ctl-cache-store}:ent:*"] {
			foundCache = true
			assertExactTokenSet(t, "acl_exec cache presign selector keys", sel.KeyPatterns, wantCacheKeys)
			assertExactTokenSet(t, "acl_exec cache presign selector commands", sel.Commands, wantCacheCmds)
		}
	}
	if !foundDrain {
		t.Errorf("acl_exec missing draining system reconciliation selector for %q", drainingIndexKey)
	}
	if !foundCache {
		t.Error("acl_exec missing read-only cache presign entity selector")
	}

	assertExecReadOnlyEntityBoundaries(t, execRole)

	// Verify cross-plane isolation remains intact.
	for _, forbiddenKey := range []string{
		"{tenant:exl}:lease:" + workerlease.KeyControlRetention,
		"{dpop:control:0}:jti-1",
		"{dpop:telemetry:0}:jti-1",
	} {
		if aclRoleMatchesKey(execRole, forbiddenKey) {
			t.Errorf("acl_exec must not match cross-plane key %q", forbiddenKey)
		}
	}
}

func assertExecReadOnlyEntityBoundaries(t *testing.T, execRole redisstore.ACLRole) {
	t.Helper()
	readOnlyPrefixes := []string{
		"{tenant:ctl-cache-store}:ent:",
		"{tenant:ctl-pool}:ent:",
		"{tenant:ctl-secret-ref}:ent:",
	}
	noWritePrefixes := append([]string{"{tenant:ctl-system}:ent:"}, readOnlyPrefixes...)
	for _, sel := range execRole.Selectors {
		keys := aclTokenSet(sel.KeyPatterns)
		cmds := aclTokenSet(sel.Commands)
		assertSelectorReadOnlyKeys(t, keys, readOnlyPrefixes)
		assertSelectorNoEntityWrites(t, keys, cmds, noWritePrefixes)
	}
}

func assertSelectorReadOnlyKeys(t *testing.T, keys map[string]bool, prefixes []string) {
	t.Helper()
	for _, prefix := range prefixes {
		for k := range keys {
			if strings.Contains(k, prefix) && !strings.HasPrefix(k, "%R~") {
				t.Errorf("acl_exec selector key %q must be read-only (%%R~)", k)
			}
		}
	}
}

func assertSelectorNoEntityWrites(t *testing.T, keys, cmds map[string]bool, prefixes []string) {
	t.Helper()
	writeCmds := []string{"+hset", "+hdel", "+del", "+set", "+zadd"}
	for _, prefix := range prefixes {
		for k := range keys {
			if !strings.Contains(k, prefix) {
				continue
			}
			for _, writeCmd := range writeCmds {
				if cmds[writeCmd] {
					t.Errorf("acl_exec selector for %q must not grant %q", k, writeCmd)
				}
			}
		}
	}
}
