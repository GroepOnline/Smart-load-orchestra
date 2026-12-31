package valkey_test

import (
	"os"
	"path"
	"strings"
	"testing"

	bootstrapvalkey "github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap/valkey"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/workerlease"
)

func TestCanonicalACLBacklogWakeSelectorAndRetentionIsolation(t *testing.T) {
	raw, err := os.ReadFile("../../../configs/valkey-acl.json")
	if err != nil {
		t.Fatal(err)
	}
	roles, err := bootstrapvalkey.ParseACLRoles(raw)
	if err != nil {
		t.Fatal(err)
	}
	byName := make(map[string]redisstore.ACLRole, len(roles))
	for _, r := range roles {
		byName[r.Name] = r
	}

	execRole, ok := byName["acl_exec"]
	if !ok {
		t.Fatal("acl_exec missing from configs/valkey-acl.json")
	}
	if strings.Contains(execRole.KeyPatterns, "{tenant:*") {
		t.Fatalf("acl_exec root key_patterns must not grant wildcard tenant access: %q", execRole.KeyPatterns)
	}
	wantKey := "%RW~" + redisstore.PoolBacklogWakePoolsKey()
	wantChan := "&" + redisstore.PoolBacklogWakeChannel()
	foundWakeSelector := false
	for _, sel := range execRole.Selectors {
		keys := aclTokenSet(sel.KeyPatterns)
		if !keys[wantKey] {
			continue
		}
		foundWakeSelector = true
		if len(keys) != 1 {
			t.Fatalf("acl_exec wake selector keys = %q, want only %q", sel.KeyPatterns, wantKey)
		}
		chans := aclTokenSet(sel.ChannelPatterns)
		if !chans[wantChan] || len(chans) != 1 {
			t.Fatalf("acl_exec wake selector channels = %q, want only %q", sel.ChannelPatterns, wantChan)
		}
		cmds := aclTokenSet(sel.Commands)
		if !cmds["+zadd"] || !cmds["+publish"] || len(cmds) != 2 {
			t.Fatalf("acl_exec wake selector commands = %q, want only +zadd +publish", sel.Commands)
		}
	}
	if !foundWakeSelector {
		t.Fatalf("acl_exec missing least-privilege backlog wake selector for %q", wantKey)
	}

	controlRole, ok := byName["acl_control"]
	if !ok {
		t.Fatal("acl_control missing from configs/valkey-acl.json")
	}
	wakeChan := redisstore.PoolBacklogWakeChannel()
	matchedControlChan := false
	for tok := range aclTokenSet(controlRole.ChannelPatterns) {
		if pat, ok := strings.CutPrefix(tok, "&"); ok {
			if matched, _ := path.Match(pat, wakeChan); matched {
				matchedControlChan = true
				break
			}
		}
	}
	if !matchedControlChan {
		t.Fatalf("acl_control channel_patterns %q does not cover wake channel %q", controlRole.ChannelPatterns, wakeChan)
	}

	retentionLeaseKey := "{tenant:exl}:lease:" + workerlease.KeyControlRetention
	for _, roleName := range []string{"acl_exec", "acl_telemetry"} {
		role := byName[roleName]
		if aclRoleMatchesKey(role, retentionLeaseKey) {
			t.Fatalf("role %q must not grant access to control retention lease key %q", roleName, retentionLeaseKey)
		}
	}
}

func aclRoleMatchesKey(role redisstore.ACLRole, key string) bool {
	checkPatterns := func(raw string) bool {
		for tok := range aclTokenSet(raw) {
			for _, prefix := range []string{"%RW~", "%R~", "%W~"} {
				if pat, ok := strings.CutPrefix(tok, prefix); ok {
					if matched, _ := path.Match(pat, key); matched {
						return true
					}
				}
			}
		}
		return false
	}
	if checkPatterns(role.KeyPatterns) {
		return true
	}
	for _, sel := range role.Selectors {
		if checkPatterns(sel.KeyPatterns) {
			return true
		}
	}
	return false
}
