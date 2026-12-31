package deploy

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func repoRootForTest(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	return root
}

func TestRenderValkeyACLIncludesExecControlTelemetryAndRelay(t *testing.T) {
	t.Parallel()
	aclPath := filepath.Join(repoRootForTest(t), "configs", "valkey-acl.json")
	serverHash := strings.Repeat("a", 64)
	relayHash := strings.Repeat("b", 64)
	healthHash := strings.Repeat("c", 64)

	rendered, err := RenderValkeyACLFromFile(aclPath, ValkeyACLOptions{
		ServerPasswordHash: serverHash,
		RelayPasswordHash:  relayHash,
		HealthPasswordHash: healthHash,
	})
	if err != nil {
		t.Fatalf("RenderValkeyACLFromFile: %v", err)
	}

	var serverLine, relayLine, healthLine string
	for line := range strings.SplitSeq(strings.TrimSpace(rendered), "\n") {
		switch {
		case strings.HasPrefix(line, "user health "):
			healthLine = line
		case strings.HasPrefix(line, "user orchestra_server "):
			serverLine = line
		case strings.HasPrefix(line, "user orchestra_relay "):
			relayLine = line
		}
	}
	if serverLine == "" || relayLine == "" || healthLine == "" {
		t.Fatalf("missing health, orchestra_server, or orchestra_relay line in rendered ACL:\n%s", rendered)
	}
	if !strings.Contains(rendered, "user default off\n") {
		t.Error("rendered ACL must disable default user")
	}
	if strings.Contains(rendered, ">health") {
		t.Errorf("rendered ACL must not hardcode plaintext >health password:\n%s", rendered)
	}
	if !strings.Contains(healthLine, "#"+healthHash) {
		t.Errorf("health user line missing hashed password %s: %s", healthHash, healthLine)
	}
	if !strings.Contains(serverLine, "#"+serverHash) {
		t.Errorf("orchestra_server line missing hashed password %s", serverHash)
	}
	if !strings.Contains(relayLine, "#"+relayHash) {
		t.Errorf("orchestra_relay line missing hashed password %s", relayHash)
	}

	// Verify acl_exec node-plane key patterns, channels, commands, and selectors from configs/valkey-acl.json:L21-L39.
	for _, want := range []string{
		"%R~{cfg}:*",
		"%RW~{pool:*",
		"&{tenant:ctl-ilb-policy}:*",
		"&{tenant:ctl-pool}:ch:backlog:wake",
		"&{pool:*}:ch:*",
		"&{tenant:ctl-event}:ch:*",
		"+ssubscribe",
		"+sunsubscribe",
		"(%RW~{dpop:node:*}:* +set)",
		"(%R~{auth}:revocation:* +get +hgetall +xrange +xrevrange)",
		"(%RW~{tenant:exl}:lease:worker:node:* %RW~{tenant:exl}:exp +evalsha +script|load +waitaof +hmget +hset +hdel +zadd +zrem)",
		// Also verify control and telemetry selectors remain present.
		"(%RW~{dpop:control:*}:* +set)",
		"(%RW~{dpop:telemetry:*}:* +set)",
	} {
		if !strings.Contains(serverLine, want) {
			t.Errorf("orchestra_server ACL missing required grant %q\nline: %s", want, serverLine)
		}
	}

	// Relay must have acl_relay grants and must NOT have acl_exec node-plane lease grants.
	for _, want := range []string{
		"%R~{tenant:ctl-webhook-destination}:*",
		"%RW~{dlq:*",
		"+xreadgroup",
	} {
		if !strings.Contains(relayLine, want) {
			t.Errorf("orchestra_relay ACL missing required grant %q", want)
		}
	}
	if strings.Contains(relayLine, "{tenant:exl}:lease:worker:node:*") {
		t.Error("orchestra_relay must not receive acl_exec node-plane lease grants")
	}
}

func TestRenderValkeyACLPerPlaneUsersAndErrors(t *testing.T) {
	t.Parallel()
	aclPath := filepath.Join(repoRootForTest(t), "configs", "valkey-acl.json")
	rendered, err := RenderValkeyACLFromFile(aclPath, ValkeyACLOptions{PerPlaneUsers: true})
	if err != nil {
		t.Fatalf("RenderValkeyACLFromFile(PerPlaneUsers): %v", err)
	}
	for _, user := range []string{
		"user health on #@HEALTH_HASH@",
		"user orchestra_server on #@SERVER_HASH@",
		"user orchestra_relay on #@RELAY_HASH@",
		"user orchestra_control on #@CONTROL_HASH@",
		"user orchestra_node on #@NODE_HASH@",
		"user orchestra_telemetry on #@TELEMETRY_HASH@",
	} {
		if !strings.Contains(rendered, user) {
			t.Errorf("per-plane ACL output missing %q", user)
		}
	}
	if strings.Contains(rendered, ">health") {
		t.Error("default ACL output must not contain plaintext >health password")
	}

	if _, err := RenderValkeyACL([]byte(`{"schema_version":1,"roles":[]}`), ValkeyACLOptions{}); err == nil {
		t.Error("expected error for unsupported schema_version")
	}
	if _, err := RenderValkeyACL([]byte(`{"schema_version":2,"roles":[{"name":"acl_control","key_patterns":"%R~a","commands":"+get"}]}`), ValkeyACLOptions{}); err == nil {
		t.Error("expected error when acl_exec is missing")
	}
	if _, err := RenderValkeyACLFromFile(filepath.Join(t.TempDir(), "missing.json"), ValkeyACLOptions{}); !os.IsNotExist(err) && err == nil {
		t.Error("expected error for missing ACL file")
	}
}
