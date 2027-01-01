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
	// DefaultControlHashPlaceholder is substituted in template-only mode when PerPlaneUsers is enabled.
	DefaultControlHashPlaceholder = "@CONTROL_HASH@"
	// DefaultNodeHashPlaceholder is substituted in template-only mode when PerPlaneUsers is enabled.
	DefaultNodeHashPlaceholder = "@NODE_HASH@"
	// DefaultTelemetryHashPlaceholder is substituted in template-only mode when PerPlaneUsers is enabled.
	DefaultTelemetryHashPlaceholder = "@TELEMETRY_HASH@"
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
	// ServerPasswordHash is a 64-hex SHA-256 hash (required unless AllowPlaceholders is true).
	ServerPasswordHash string
	// RelayPasswordHash is a 64-hex SHA-256 hash (required unless AllowPlaceholders is true).
	RelayPasswordHash string
	// HealthPasswordHash is a 64-hex SHA-256 hash for the ping-only health user (required unless AllowPlaceholders is true).
	HealthPasswordHash string
	// PerPlaneUsers emits dedicated orchestra_control, orchestra_node, and orchestra_telemetry
	// users in addition to orchestra_server and orchestra_relay when true.
	PerPlaneUsers bool
	// ControlPasswordHash is used when PerPlaneUsers is true.
	ControlPasswordHash string
	// NodePasswordHash is used when PerPlaneUsers is true.
	NodePasswordHash string
	// TelemetryPasswordHash is used when PerPlaneUsers is true.
	TelemetryPasswordHash string
	// AllowPlaceholders enables template-only rendering that substitutes @*_HASH@ placeholders
	// when hashes are empty. Must never be enabled for live deployments.
	AllowPlaceholders bool
}

// ValidateValkeyACLOptions checks that all required password hashes are valid 64-character
// hexadecimal SHA-256 digests when AllowPlaceholders is false, and that any explicitly supplied
// hashes are valid 64-character hexadecimal digests even in template-only mode.
func ValidateValkeyACLOptions(opts ValkeyACLOptions) error {
	required := []struct {
		name string
		val  string
	}{
		{name: "orchestra_server", val: opts.ServerPasswordHash},
		{name: "orchestra_relay", val: opts.RelayPasswordHash},
		{name: "health", val: opts.HealthPasswordHash},
	}
	if opts.PerPlaneUsers {
		required = append(required,
			struct{ name, val string }{name: "orchestra_control", val: opts.ControlPasswordHash},
			struct{ name, val string }{name: "orchestra_node", val: opts.NodePasswordHash},
			struct{ name, val string }{name: "orchestra_telemetry", val: opts.TelemetryPasswordHash},
		)
	}
	for _, entry := range required {
		trimmed := strings.TrimSpace(entry.val)
		if trimmed == "" {
			if opts.AllowPlaceholders {
				continue
			}
			return fmt.Errorf("valkey acl: %s password hash is required (64-character hex SHA-256)", entry.name)
		}
		if !isValidSHA256Hex(trimmed) {
			return fmt.Errorf("valkey acl: %s password hash must be a 64-character hex SHA-256 digest", entry.name)
		}
	}
	return nil
}

// ValidateRenderedValkeyACL fails closed if rendered users.acl contains any unreplaced
// placeholder token or an enabled user without a valid 64-character hex SHA-256 password hash.
func ValidateRenderedValkeyACL(content string) error {
	for _, placeholder := range []string{
		DefaultServerHashPlaceholder,
		DefaultRelayHashPlaceholder,
		DefaultHealthHashPlaceholder,
		DefaultControlHashPlaceholder,
		DefaultNodeHashPlaceholder,
		DefaultTelemetryHashPlaceholder,
	} {
		if strings.Contains(content, placeholder) {
			return fmt.Errorf("valkey acl contains unreplaced placeholder token %s", placeholder)
		}
	}
	if strings.Contains(content, "#@") {
		return errors.New("valkey acl contains unreplaced #@ placeholder token")
	}
	for rawLine := range strings.SplitSeq(strings.TrimSpace(content), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || line == "user default off" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 4 || fields[0] != "user" || fields[2] != "on" {
			return fmt.Errorf("valkey acl contains malformed user entry for %q", aclLineUser(fields))
		}
		if !strings.HasPrefix(fields[3], "#") || !isValidSHA256Hex(strings.TrimPrefix(fields[3], "#")) {
			return fmt.Errorf("valkey acl user %q missing valid 64-character hex SHA-256 password hash", fields[1])
		}
	}
	return nil
}

func aclLineUser(fields []string) string {
	if len(fields) >= 2 {
		return fields[1]
	}
	return "<unknown>"
}

func isValidSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return true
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
	if err := ValidateValkeyACLOptions(opts); err != nil {
		return "", err
	}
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

	serverHash := resolveACLHash(opts.ServerPasswordHash, DefaultServerHashPlaceholder)
	relayHash := resolveACLHash(opts.RelayPasswordHash, DefaultRelayHashPlaceholder)
	healthHash := resolveACLHash(opts.HealthPasswordHash, DefaultHealthHashPlaceholder)

	lines := []string{
		"user default off",
		fmt.Sprintf("user health on #%s resetkeys resetchannels -@all +ping", healthHash),
		fmt.Sprintf("user orchestra_server on #%s resetkeys resetchannels -@all %s %s %s", serverHash, controlGrants, execGrants, telemetryGrants),
		fmt.Sprintf("user orchestra_relay on #%s resetkeys resetchannels -@all %s", relayHash, relayGrants),
	}
	if opts.PerPlaneUsers {
		controlHash := resolveACLHash(opts.ControlPasswordHash, DefaultControlHashPlaceholder)
		nodeHash := resolveACLHash(opts.NodePasswordHash, DefaultNodeHashPlaceholder)
		telemetryHash := resolveACLHash(opts.TelemetryPasswordHash, DefaultTelemetryHashPlaceholder)
		lines = append(lines,
			fmt.Sprintf("user orchestra_control on #%s resetkeys resetchannels -@all %s", controlHash, controlGrants),
			fmt.Sprintf("user orchestra_node on #%s resetkeys resetchannels -@all %s", nodeHash, execGrants),
			fmt.Sprintf("user orchestra_telemetry on #%s resetkeys resetchannels -@all %s", telemetryHash, telemetryGrants),
		)
	}
	return strings.Join(lines, "\n") + "\n", nil
}

func resolveACLHash(val, placeholder string) string {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return placeholder
	}
	return strings.ToLower(trimmed)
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
