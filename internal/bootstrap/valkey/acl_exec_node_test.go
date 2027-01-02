package valkey_test

import (
	"os"
	"strings"
	"testing"

	bootstrapvalkey "github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap/valkey"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

func loadCanonicalACLRole(t *testing.T, name string) redisstore.ACLRole {
	t.Helper()
	raw, err := os.ReadFile("../../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrapvalkey.ParseACLRoles(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range roles {
		if r.Name == name {
			return r
		}
	}
	t.Fatalf("role %q missing from configs/valkey-acl.json", name)
	return redisstore.ACLRole{}
}

func assertExactTokenSet(t *testing.T, label, raw string, want []string) {
	t.Helper()
	got := aclTokenSet(raw)
	if len(got) != len(want) {
		t.Fatalf("%s = %q (len %d), want exactly %v", label, raw, len(got), want)
	}
	for _, tok := range want {
		if !got[tok] {
			t.Errorf("%s missing token %q (got %q)", label, tok, raw)
		}
	}
}

func TestCanonicalACLExecDrainReapAndCachePresignSelectors(t *testing.T) {
	execRole := loadCanonicalACLRole(t, "acl_exec")

	if strings.Contains(execRole.KeyPatterns, "{tenant:*") {
		t.Fatalf("acl_exec root key_patterns must not grant wildcard tenant access: %q", execRole.KeyPatterns)
	}
	rootCmds := aclTokenSet(execRole.Commands)
	for _, required := range []string{"+get", "+zscan"} {
		if !rootCmds[required] {
			t.Errorf("acl_exec root commands missing %q for pool drain reaping", required)
		}
	}
	for _, forbidden := range []string{"+set", "+del"} {
		if rootCmds[forbidden] {
			t.Errorf("acl_exec root commands must not grant %q", forbidden)
		}
	}

	drainingCompleteKey := "%R~" + redisstore.SystemDrainingIndexBackfillCompleteKey()
	drainingIdxKey := "%RW~" + redisstore.SystemDrainingIndexKey()
	// Valkey 9 EVALSHA pre-checks KEYS[2..N+1] with RW permission before entering
	// control_system_draining_index_prune.lua; command grants stay read-only for
	// entity hashes (no +hset/+del/+set).
	systemEntKey := "%RW~{tenant:ctl-system}:ent:*"
	cacheStoreEntKey := "%R~{tenant:ctl-cache-store}:ent:*"
	poolEntKey := "%R~{tenant:ctl-pool}:ent:*"
	secretRefEntKey := "%R~{tenant:ctl-secret-ref}:ent:*"

	var foundDrainSel, foundCacheSel bool
	for _, sel := range execRole.Selectors {
		keys := aclTokenSet(sel.KeyPatterns)
		if keys[drainingIdxKey] {
			foundDrainSel = true
			assertExactTokenSet(t, "acl_exec draining selector keys", sel.KeyPatterns, []string{
				drainingCompleteKey,
				drainingIdxKey,
				systemEntKey,
			})
			assertExactTokenSet(t, "acl_exec draining selector commands", sel.Commands, []string{
				"+evalsha", "+script|load", "+waitaof",
				"+get", "+hget", "+hmget",
				"+zrange", "+zrangebyscore", "+zrem",
			})
		}
		if keys[cacheStoreEntKey] {
			foundCacheSel = true
			assertExactTokenSet(t, "acl_exec cache presign selector keys", sel.KeyPatterns, []string{
				cacheStoreEntKey,
				poolEntKey,
				secretRefEntKey,
			})
			assertExactTokenSet(t, "acl_exec cache presign selector commands", sel.Commands, []string{
				"+hget", "+hmget",
			})
		}
	}
	if !foundDrainSel {
		t.Fatalf("acl_exec missing draining system reconciliation selector for %q", drainingIdxKey)
	}
	if !foundCacheSel {
		t.Fatalf("acl_exec missing read-only cache presign selector for %q", cacheStoreEntKey)
	}

	if _, err := redisstore.ACLSetUserRule(execRole, "test-secret"); err != nil {
		t.Fatalf("ACLSetUserRule(acl_exec): %v", err)
	}
}

func TestCanonicalACLExecReadOnlyEntityAndPlaneBoundaries(t *testing.T) {
	execRole := loadCanonicalACLRole(t, "acl_exec")

	entityPrefixes := []string{
		"{tenant:ctl-system}:ent:",
		"{tenant:ctl-cache-store}:ent:",
		"{tenant:ctl-pool}:ent:",
		"{tenant:ctl-secret-ref}:ent:",
	}
	forbiddenEntityWriteCmds := []string{"+hset", "+del", "+set", "+hdel", "+hincrby"}
	checkNoEntityWriteCmds := func(label, rawKeys, rawCmds string) {
		cmds := aclTokenSet(rawCmds)
		for tok := range aclTokenSet(rawKeys) {
			for _, prefix := range entityPrefixes {
				if !strings.Contains(tok, prefix) {
					continue
				}
				for _, cmd := range forbiddenEntityWriteCmds {
					if cmds[cmd] {
						t.Errorf("%s must not grant write command %q on entity namespace %q", label, cmd, prefix)
					}
				}
				if prefix != "{tenant:ctl-system}:ent:" && (strings.HasPrefix(tok, "%RW~") || strings.HasPrefix(tok, "%W~")) {
					t.Errorf("%s must not grant write key mode %q to read-only entity namespace %q", label, tok, prefix)
				}
			}
		}
	}
	checkNoEntityWriteCmds("acl_exec root", execRole.KeyPatterns, execRole.Commands)
	for _, sel := range execRole.Selectors {
		checkNoEntityWriteCmds("acl_exec selector", sel.KeyPatterns, sel.Commands)
	}

	forbiddenKeys := []string{
		"{tenant:exl}:lease:" + workerlease.KeyControlRetention,
		"{dpop:control:jti-1}:jkt-1",
		"{dpop:telemetry:jti-1}:jkt-1",
	}
	for _, key := range forbiddenKeys {
		if aclRoleMatchesKey(execRole, key) {
			t.Errorf("acl_exec must not match cross-plane key %q", key)
		}
	}
}
