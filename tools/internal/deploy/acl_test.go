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
	rendered, err := RenderValkeyACLFromFile(aclPath, ValkeyACLOptions{
		PerPlaneUsers:     true,
		AllowPlaceholders: true,
	})
	if err != nil {
		t.Fatalf("RenderValkeyACLFromFile(PerPlaneUsers, AllowPlaceholders): %v", err)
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
	if err := ValidateRenderedValkeyACL(rendered); err == nil {
		t.Error("ValidateRenderedValkeyACL must reject rendered output containing placeholders")
	}

	// Strict mode (AllowPlaceholders=false) rejects empty or non-64-hex hashes.
	if _, err := RenderValkeyACLFromFile(aclPath, ValkeyACLOptions{}); err == nil {
		t.Error("expected strict mode error when required hashes are empty")
	}
	if _, err := RenderValkeyACLFromFile(aclPath, ValkeyACLOptions{
		ServerPasswordHash: "not-a-sha256",
		RelayPasswordHash:  strings.Repeat("b", 64),
		HealthPasswordHash: strings.Repeat("c", 64),
	}); err == nil || strings.Contains(err.Error(), "not-a-sha256") {
		t.Errorf("expected sanitized invalid hash error, got %v", err)
	}
	// Uppercase hex is accepted and normalized.
	upperOut, err := RenderValkeyACLFromFile(aclPath, ValkeyACLOptions{
		ServerPasswordHash: strings.Repeat("A", 64),
		RelayPasswordHash:  strings.Repeat("B", 64),
		HealthPasswordHash: strings.Repeat("C", 64),
	})
	if err != nil {
		t.Fatalf("RenderValkeyACLFromFile(uppercase hex): %v", err)
	}
	if err := ValidateRenderedValkeyACL(upperOut); err != nil {
		t.Fatalf("ValidateRenderedValkeyACL(valid): %v", err)
	}

	validOpts := ValkeyACLOptions{
		ServerPasswordHash: strings.Repeat("a", 64),
		RelayPasswordHash:  strings.Repeat("b", 64),
		HealthPasswordHash: strings.Repeat("c", 64),
	}
	if _, err := RenderValkeyACL([]byte(`{"schema_version":1,"roles":[]}`), validOpts); err == nil {
		t.Error("expected error for unsupported schema_version")
	}
	if _, err := RenderValkeyACL([]byte(`{"schema_version":2,"roles":[{"name":"acl_control","key_patterns":"%R~a","commands":"+get"}]}`), validOpts); err == nil {
		t.Error("expected error when acl_exec is missing")
	}
	if _, err := RenderValkeyACLFromFile(filepath.Join(t.TempDir(), "missing.json"), validOpts); !os.IsNotExist(err) && err == nil {
		t.Error("expected error for missing ACL file")
	}
}

func TestRenderValkeyACLPerPlaneNodeSelectors(t *testing.T) {
	t.Parallel()
	aclPath := filepath.Join(repoRootForTest(t), "configs", "valkey-acl.json")
	rendered, err := RenderValkeyACLFromFile(aclPath, ValkeyACLOptions{
		ServerPasswordHash:    strings.Repeat("a", 64),
		RelayPasswordHash:     strings.Repeat("b", 64),
		HealthPasswordHash:    strings.Repeat("c", 64),
		PerPlaneUsers:         true,
		ControlPasswordHash:   strings.Repeat("d", 64),
		NodePasswordHash:      strings.Repeat("e", 64),
		TelemetryPasswordHash: strings.Repeat("f", 64),
	})
	if err != nil {
		t.Fatalf("RenderValkeyACLFromFile(PerPlaneUsers): %v", err)
	}
	if err := ValidateRenderedValkeyACL(rendered); err != nil {
		t.Fatalf("ValidateRenderedValkeyACL(PerPlaneUsers): %v", err)
	}

	users := map[string]string{}
	for line := range strings.SplitSeq(strings.TrimSpace(rendered), "\n") {
		if fields := strings.Fields(line); len(fields) >= 2 && fields[0] == "user" {
			users[fields[1]] = line
		}
	}

	nodeLine := users["orchestra_node"]
	relayLine := users["orchestra_relay"]
	telemetryLine := users["orchestra_telemetry"]
	if nodeLine == "" || relayLine == "" || telemetryLine == "" {
		t.Fatalf("missing per-plane user lines in rendered ACL:\n%s", rendered)
	}

	wantDrainingSel := "(%R~{tenant:ctl-system}:idx-draining-backfill-complete %RW~{tenant:ctl-system}:idx:draining %RW~{tenant:ctl-system}:ent:* +evalsha +script|load +waitaof +get +hget +hmget +zrange +zrangebyscore +zrem)"
	wantCacheSel := "(%R~{tenant:ctl-cache-store}:ent:* %R~{tenant:ctl-pool}:ent:* %R~{tenant:ctl-secret-ref}:ent:* +hget +hmget)"
	for _, want := range []string{"+get", "+zscan", wantDrainingSel, wantCacheSel} {
		if !strings.Contains(nodeLine, want) {
			t.Errorf("orchestra_node ACL missing %q\nline: %s", want, nodeLine)
		}
	}
	for _, forbidden := range []string{"{tenant:*", "{dpop:control:", "{dpop:telemetry:", "{tenant:exl}:lease:worker:control:"} {
		if strings.Contains(nodeLine, forbidden) {
			t.Errorf("orchestra_node ACL must not contain %q\nline: %s", forbidden, nodeLine)
		}
	}
	for _, notOnOthers := range []string{
		"{tenant:ctl-system}:idx-draining-backfill-complete",
		"{tenant:ctl-cache-store}:ent:*",
	} {
		if strings.Contains(relayLine, notOnOthers) {
			t.Errorf("orchestra_relay ACL must not be broadened with %q\nline: %s", notOnOthers, relayLine)
		}
		if strings.Contains(telemetryLine, notOnOthers) {
			t.Errorf("orchestra_telemetry ACL must not be broadened with %q\nline: %s", notOnOthers, telemetryLine)
		}
	}
}
