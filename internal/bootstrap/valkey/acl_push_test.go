package valkey

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestCanonicalValkeyACLPushFabricGrants(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile(filepath.Join("..", "..", "..", "configs", "valkey-acl.json"))
	if err != nil {
		t.Fatalf("read configs/valkey-acl.json: %v", err)
	}
	var doc struct {
		Roles []redisstore.ACLRole `json:"roles"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal valkey-acl.json: %v", err)
	}

	byUser := make(map[string]redisstore.ACLRole, len(doc.Roles))
	for _, role := range doc.Roles {
		byUser[role.Name] = role
		rule, err := redisstore.ACLSetUserRule(role, "test-pass-123")
		if err != nil {
			t.Fatalf("ACLSetUserRule(%s): %v", role.Name, err)
		}
		if strings.Contains(rule, "&*") {
			t.Fatalf("role %s contains wildcard channel grant &*", role.Name)
		}
	}

	control := byUser["acl_control"]
	controlCh := strings.Fields(control.ChannelPatterns)
	if !slices.Contains(controlCh, `"&{pool:*}:ch:*"`) || !slices.Contains(controlCh, `"&{tenant:ctl-event}:ch:*"`) {
		t.Fatalf("acl_control channel_patterns = %q, want pool and ctl-event channels", control.ChannelPatterns)
	}
	controlCmds := strings.Fields(control.Commands)
	for _, cmd := range []string{`"+publish"`, `"+spublish"`} {
		if !slices.Contains(controlCmds, cmd) {
			t.Fatalf("acl_control missing command %s", cmd)
		}
	}

	execRole := byUser["acl_exec"]
	if !slices.Contains(strings.Fields(execRole.ChannelPatterns), `"&{pool:*}:ch:*"`) {
		t.Fatalf("acl_exec channel_patterns = %q, want \"&{pool:*}:ch:*\"", execRole.ChannelPatterns)
	}
	execCmds := strings.Fields(execRole.Commands)
	for _, cmd := range []string{`"+publish"`, `"+spublish"`, `"+subscribe"`, `"+unsubscribe"`, `"+ssubscribe"`, `"+sunsubscribe"`, `"+xadd"`, `"+pexpire"`} {
		if !slices.Contains(execCmds, cmd) {
			t.Fatalf("acl_exec missing command %s", cmd)
		}
	}

	telem := byUser["acl_telemetry"]
	telemCh := strings.Fields(telem.ChannelPatterns)
	if !slices.Contains(telemCh, `"&{pool:*}:ch:*"`) || !slices.Contains(telemCh, `"&{tenant:ctl-event}:ch:*"`) {
		t.Fatalf("acl_telemetry channel_patterns = %q, want pool and ctl-event channels", telem.ChannelPatterns)
	}
	telemCmds := strings.Fields(telem.Commands)
	for _, cmd := range []string{`"+subscribe"`, `"+unsubscribe"`, `"+ssubscribe"`, `"+sunsubscribe"`} {
		if !slices.Contains(telemCmds, cmd) {
			t.Fatalf("acl_telemetry missing command %s", cmd)
		}
	}
}
