package valkey_test

import (
	"os"
	"path"
	"strings"
	"testing"

	bootstrapvalkey "github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap/valkey"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestCanonicalControlACLCoversILBPolicySyncChannelAndCounters(t *testing.T) {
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
	for _, required := range []string{"+publish", "+subscribe", "+unsubscribe", "+hincrby", "+hgetall", "+pexpire"} {
		if !commands[required] {
			t.Errorf("acl_control missing ILB sync command %q", required)
		}
	}

	revChan := redisstore.ILBPolicyRevisionChannel()
	matchedChannel := false
	for token := range aclTokenSet(control.ChannelPatterns) {
		pattern, ok := strings.CutPrefix(token, "&")
		if !ok {
			continue
		}
		if ok, _ := path.Match(pattern, revChan); ok {
			matchedChannel = true
			break
		}
	}
	if !matchedChannel {
		t.Fatalf("acl_control channel_patterns %q does not cover ILB revision channel %q", control.ChannelPatterns, revChan)
	}

	digest := strings.Repeat("a", 64)
	counterKey, err := redisstore.ILBPolicyCountersKey(digest, 0)
	if err != nil {
		t.Fatalf("ILBPolicyCountersKey(0): %v", err)
	}
	epochKey, err := redisstore.ILBPolicyCountersKey(digest, 3)
	if err != nil {
		t.Fatalf("ILBPolicyCountersKey(3): %v", err)
	}
	for _, key := range []string{redisstore.ILBPolicyStateKey(), redisstore.ILBPolicyIndexKey(), counterKey, epochKey} {
		matchedKey := false
		for token := range aclTokenSet(control.KeyPatterns) {
			pattern, ok := strings.CutPrefix(token, "%RW~")
			if !ok {
				continue
			}
			if ok, _ := path.Match(pattern, key); ok {
				matchedKey = true
				break
			}
		}
		if !matchedKey {
			t.Errorf("acl_control key_patterns %q does not cover %q", control.KeyPatterns, key)
		}
	}

	rule, err := redisstore.ACLSetUserRule(*control, "test-secret")
	if err != nil {
		t.Fatalf("ACLSetUserRule(acl_control): %v", err)
	}
	if !strings.Contains(rule, "'&{tenant:ctl-ilb-policy}:*'") {
		t.Fatalf("rendered acl_control rule missing ILB channel grant: %q", rule)
	}
}
