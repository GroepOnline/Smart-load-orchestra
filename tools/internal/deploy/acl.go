package deploy

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
)

const (
	// DefaultServerHashPlaceholder is substituted on the target host when password hashes are injected at deploy time.
	DefaultServerHashPlaceholder = "@SERVER_HASH@"
	// DefaultRelayHashPlaceholder is substituted on the target host when password hashes are injected at deploy time.
	DefaultRelayHashPlaceholder = "@RELAY_HASH@"
	// DefaultHealthHashPlaceholder is substituted on the target host when password hashes are injected at deploy time.
	DefaultHealthHashPlaceholder = "@HEALTH_HASH@"
)

type valkeyACLDocument struct {
	SchemaVersion int             `json:"schema_version"`
	Roles         []valkeyACLRole `json:"roles"`
}

type valkeyACLRole struct {
	Name            string              `json:"name"`
	KeyPatterns     string              `json:"key_patterns"`
	ChannelPatterns string              `json:"channel_patterns,omitempty"`
	Commands        string              `json:"commands"`
	Selectors       []valkeyACLSelector `json:"selectors,omitempty"`
}

type valkeyACLSelector struct {
	KeyPatterns     string `json:"key_patterns"`
	ChannelPatterns string `json:"channel_patterns,omitempty"`
	Commands        string `json:"commands"`
}

// ValkeyACLOptions controls how users.acl is rendered from configs/valkey-acl.json.
type ValkeyACLOptions struct {
	// ServerPasswordHash is a 64-hex SHA-256 hash or placeholder (defaults to @SERVER_HASH@).
	ServerPasswordHash string
	// RelayPasswordHash is a 64-hex SHA-256 hash or placeholder (defaults to @RELAY_HASH@).
	RelayPasswordHash string
	// HealthPasswordHash is a 64-hex SHA-256 hash or placeholder for the ping-only health user (defaults to @HEALTH_HASH@).
	HealthPasswordHash string
	// PerPlaneUsers emits dedicated orchestra_control, orchestra_node, and orchestra_telemetry
	// users in addition to orchestra_server and orchestra_relay when true.
	PerPlaneUsers bool
	// ControlPasswordHash is used when PerPlaneUsers is true (defaults to @CONTROL_HASH@).
	ControlPasswordHash string
	// NodePasswordHash is used when PerPlaneUsers is true (defaults to @NODE_HASH@).
	NodePasswordHash string
	// TelemetryPasswordHash is used when PerPlaneUsers is true (defaults to @TELEMETRY_HASH@).
	TelemetryPasswordHash string
}

// RenderValkeyACLFromFile reads a valkey-acl.json file and renders users.acl.
func RenderValkeyACLFromFile(path string, opts ValkeyACLOptions) (string, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // operator-provided config path
	if err != nil {
		return "", fmt.Errorf("read valkey acl config %q: %w", path, err)
	}
	return RenderValkeyACL(raw, opts)
}

// RenderValkeyACL parses configs/valkey-acl.json and renders Valkey users.acl content.
// orchestra_server receives acl_control, acl_exec, and acl_telemetry selectors so
// control, node, and telemetry planes operate without NOPERM errors.
// orchestra_relay receives acl_relay.
func RenderValkeyACL(raw []byte, opts ValkeyACLOptions) (string, error) {
	var doc valkeyACLDocument
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", fmt.Errorf("decode valkey acl config: %w", err)
	}
	if doc.SchemaVersion != 2 {
		return "", fmt.Errorf("unsupported valkey acl schema_version %d (want 2)", doc.SchemaVersion)
	}
	rolesByName := make(map[string]valkeyACLRole, len(doc.Roles))
	for _, role := range doc.Roles {
		if strings.TrimSpace(role.Name) == "" {
			return "", errors.New("valkey acl role missing name")
		}
		rolesByName[role.Name] = role
	}

	controlGrants, err := renderRoleSelectors(rolesByName, "acl_control")
	if err != nil {
		return "", err
	}
	execGrants, err := renderRoleSelectors(rolesByName, "acl_exec")
	if err != nil {
		return "", err
	}
	telemetryGrants, err := renderRoleSelectors(rolesByName, "acl_telemetry")
	if err != nil {
		return "", err
	}
	relayGrants, err := renderRoleSelectors(rolesByName, "acl_relay")
	if err != nil {
		return "", err
	}

	serverHash := defaultIfEmpty(opts.ServerPasswordHash, DefaultServerHashPlaceholder)
	relayHash := defaultIfEmpty(opts.RelayPasswordHash, DefaultRelayHashPlaceholder)
	healthHash := defaultIfEmpty(opts.HealthPasswordHash, DefaultHealthHashPlaceholder)

	lines := []string{
		"user default off",
		fmt.Sprintf("user health on #%s resetkeys resetchannels -@all +ping", healthHash),
		fmt.Sprintf("user orchestra_server on #%s resetkeys resetchannels -@all %s %s %s", serverHash, controlGrants, execGrants, telemetryGrants),
		fmt.Sprintf("user orchestra_relay on #%s resetkeys resetchannels -@all %s", relayHash, relayGrants),
	}
	if opts.PerPlaneUsers {
		controlHash := defaultIfEmpty(opts.ControlPasswordHash, "@CONTROL_HASH@")
		nodeHash := defaultIfEmpty(opts.NodePasswordHash, "@NODE_HASH@")
		telemetryHash := defaultIfEmpty(opts.TelemetryPasswordHash, "@TELEMETRY_HASH@")
		lines = append(lines,
			fmt.Sprintf("user orchestra_control on #%s resetkeys resetchannels -@all %s", controlHash, controlGrants),
			fmt.Sprintf("user orchestra_node on #%s resetkeys resetchannels -@all %s", nodeHash, execGrants),
			fmt.Sprintf("user orchestra_telemetry on #%s resetkeys resetchannels -@all %s", telemetryHash, telemetryGrants),
		)
	}
	return strings.Join(lines, "\n") + "\n", nil
}

func renderRoleSelectors(roles map[string]valkeyACLRole, name string) (string, error) {
	role, ok := roles[name]
	if !ok {
		return "", fmt.Errorf("valkey acl config missing required role %q", name)
	}
	topSelector, err := formatACLSelector(role.KeyPatterns, role.ChannelPatterns, role.Commands)
	if err != nil {
		return "", fmt.Errorf("role %q: %w", name, err)
	}
	parts := []string{topSelector}
	for i, sel := range role.Selectors {
		formatted, err := formatACLSelector(sel.KeyPatterns, sel.ChannelPatterns, sel.Commands)
		if err != nil {
			return "", fmt.Errorf("role %q selector[%d]: %w", name, i, err)
		}
		parts = append(parts, formatted)
	}
	return strings.Join(parts, " "), nil
}

func formatACLSelector(keyPatterns, channelPatterns, commands string) (string, error) {
	tokens := make([]string, 0, 3)
	for _, raw := range []string{keyPatterns, channelPatterns, commands} {
		cleaned := cleanACLWords(raw)
		if cleaned != "" {
			tokens = append(tokens, cleaned)
		}
	}
	if len(tokens) == 0 {
		return "", errors.New("empty ACL selector")
	}
	return "(" + strings.Join(tokens, " ") + ")", nil
}

func cleanACLWords(raw string) string {
	unquoted := strings.ReplaceAll(raw, `"`, "")
	fields := strings.Fields(unquoted)
	return strings.Join(fields, " ")
}

func defaultIfEmpty(val, fallback string) string {
	if strings.TrimSpace(val) == "" {
		return fallback
	}
	return strings.TrimSpace(val)
}
