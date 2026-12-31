package redisstore

import (
	"fmt"
	"strings"
	"unicode"
)

// ACLRole is the transport-independent least-privilege Valkey role contract
// for one service lane. Passwords stay Class-B secrets; only names, key
// patterns and command families live in the Class-C ACL policy document.
type ACLRole struct {
	Name            string        `json:"name"`
	KeyPatterns     string        `json:"key_patterns"`
	ChannelPatterns string        `json:"channel_patterns,omitempty"`
	Commands        string        `json:"commands"`
	Selectors       []ACLSelector `json:"selectors,omitempty"`
}

// ACLSelector is one Valkey ACL selector: an additional command/key/channel
// permission set that is evaluated independently from the role's root
// permissions.
type ACLSelector struct {
	KeyPatterns     string `json:"key_patterns"`
	ChannelPatterns string `json:"channel_patterns,omitempty"`
	Commands        string `json:"commands"`
}

// ACLSetUserRule renders one role as a Valkey ACL SETUSER rule. Passwords are
// supplied by the caller and never stored here. Because ACL rules are a
// whitespace-delimited command language, this renderer fail-closed rejects
// passwords that would need escaping instead of pretending to escape them.
// Valkey treats > (password) and +cmd as additive, so the rule first uses
// reset to clear prior passwords, key patterns and command grants before
// applying this role's grants: re-provisioning a user is idempotent and
// cannot leave stale credentials or privileges active. Valkey 9 does not
// implement the Redis resetcommands modifier, so reset is the portable form.
// Validated tokens are single-quoted for the provisioning shell and each
// selector is emitted as one shell argument; unvalidated input never reaches
// the command line.
func ACLSetUserRule(role ACLRole, password string) (string, error) {
	if err := ValidateACLRole(role); err != nil {
		return "", err
	}
	if password == "" || strings.ContainsAny(password, " \t\r\n\v\f\"'\\") {
		return "", fmt.Errorf("%w: unsafe ACL password encoding", ErrBadInput)
	}
	keyPatterns, err := renderACLRuleTokens(role.KeyPatterns)
	if err != nil {
		return "", err
	}
	commands, err := renderACLRuleTokens(role.Commands)
	if err != nil {
		return "", err
	}
	var rule strings.Builder
	fmt.Fprintf(&rule, `reset on '>%s' resetkeys %s`, password, keyPatterns)
	if role.ChannelPatterns != "" {
		channelPatterns, err := renderACLRuleTokens(role.ChannelPatterns)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&rule, ` resetchannels %s`, channelPatterns)
	}
	fmt.Fprintf(&rule, ` %s`, commands)
	for _, selector := range role.Selectors {
		rendered, err := renderACLSelector(selector)
		if err != nil {
			return "", err
		}
		rule.WriteString(" " + rendered)
	}
	return rule.String(), nil
}

func renderACLRuleTokens(raw string) (string, error) {
	tokens, err := aclRuleTokens(raw)
	if err != nil {
		return "", err
	}
	quoted := make([]string, 0, len(tokens))
	for _, token := range tokens {
		quoted = append(quoted, "'"+token+"'")
	}
	return strings.Join(quoted, " "), nil
}

func renderACLSelector(selector ACLSelector) (string, error) {
	keyTokens, err := aclRuleTokens(selector.KeyPatterns)
	if err != nil {
		return "", fmt.Errorf("%w: invalid selector key patterns: %w", ErrBadInput, err)
	}
	var channelTokens []string
	if selector.ChannelPatterns != "" {
		channelTokens, err = aclRuleTokens(selector.ChannelPatterns)
		if err != nil {
			return "", fmt.Errorf("%w: invalid selector channel patterns: %w", ErrBadInput, err)
		}
	}
	commandTokens, err := aclRuleTokens(selector.Commands)
	if err != nil {
		return "", fmt.Errorf("%w: invalid selector commands: %w", ErrBadInput, err)
	}
	parts := make([]string, 0, len(keyTokens)+len(channelTokens)+len(commandTokens))
	parts = append(parts, keyTokens...)
	parts = append(parts, channelTokens...)
	parts = append(parts, commandTokens...)
	return "'(" + strings.Join(parts, " ") + ")'", nil
}

// ValidateACLRole fail-closed validates the limited ACL rule grammar this
// renderer supports. Roles are least-privilege service lanes, so commands must
// be explicit positive grants (never @categories) and key patterns must use
// explicit %R/%W/%RW selectors over tagged orchestrator keyspaces.
func ValidateACLRole(role ACLRole) error {
	if !validACLRoleName(role.Name) {
		return fmt.Errorf("%w: invalid ACL role name %q", ErrBadInput, role.Name)
	}
	keyTokens, err := aclRuleTokens(role.KeyPatterns)
	if err != nil {
		return fmt.Errorf("%w: invalid ACL key patterns: %w", ErrBadInput, err)
	}
	for _, token := range keyTokens {
		if err := validateACLKeyToken(token); err != nil {
			return fmt.Errorf("%w: invalid ACL key token %q: %w", ErrBadInput, token, err)
		}
	}
	if role.ChannelPatterns != "" {
		channelTokens, err := aclRuleTokens(role.ChannelPatterns)
		if err != nil {
			return fmt.Errorf("%w: invalid ACL channel patterns: %w", ErrBadInput, err)
		}
		for _, token := range channelTokens {
			if err := validateACLChannelToken(token); err != nil {
				return fmt.Errorf("%w: invalid ACL channel token %q: %w", ErrBadInput, token, err)
			}
		}
	}
	commandTokens, err := aclRuleTokens(role.Commands)
	if err != nil {
		return fmt.Errorf("%w: invalid ACL commands: %w", ErrBadInput, err)
	}
	for _, token := range commandTokens {
		if err := validateACLCommandToken(token); err != nil {
			return fmt.Errorf("%w: invalid ACL command token %q: %w", ErrBadInput, token, err)
		}
	}
	for i, selector := range role.Selectors {
		if err := validateACLSelector(selector); err != nil {
			return fmt.Errorf("%w: invalid ACL selector %d: %w", ErrBadInput, i, err)
		}
	}
	return nil
}

func validateACLSelector(selector ACLSelector) error {
	keyTokens, err := aclRuleTokens(selector.KeyPatterns)
	if err != nil {
		return fmt.Errorf("invalid key patterns: %w", err)
	}
	for _, token := range keyTokens {
		if err := validateACLKeyToken(token); err != nil {
			return fmt.Errorf("invalid key token %q: %w", token, err)
		}
	}
	if selector.ChannelPatterns != "" {
		channelTokens, err := aclRuleTokens(selector.ChannelPatterns)
		if err != nil {
			return fmt.Errorf("invalid channel patterns: %w", err)
		}
		for _, token := range channelTokens {
			if err := validateACLChannelToken(token); err != nil {
				return fmt.Errorf("invalid channel token %q: %w", token, err)
			}
		}
	}
	commandTokens, err := aclRuleTokens(selector.Commands)
	if err != nil {
		return fmt.Errorf("invalid commands: %w", err)
	}
	for _, token := range commandTokens {
		if err := validateACLCommandToken(token); err != nil {
			return fmt.Errorf("invalid command token %q: %w", token, err)
		}
	}
	return nil
}

func validACLRoleName(name string) bool {
	if name == "" {
		return false
	}
	for _, r := range name {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-' {
			continue
		}
		return false
	}
	return true
}

func aclRuleTokens(raw string) ([]string, error) {
	if raw == "" {
		return nil, fmt.Errorf("empty rule fragment")
	}
	parts := strings.Split(raw, " ")
	tokens := make([]string, 0, len(parts))
	for _, part := range parts {
		if len(part) < 3 || part[0] != '"' || part[len(part)-1] != '"' {
			return nil, fmt.Errorf("token %q is not a quoted single token", part)
		}
		token := part[1 : len(part)-1]
		if token == "" || strings.ContainsAny(token, "\"'\\") || strings.ContainsFunc(token, unicode.IsControl) {
			return nil, fmt.Errorf("token %q contains unsafe characters", token)
		}
		tokens = append(tokens, token)
	}
	return tokens, nil
}

func validateACLKeyToken(token string) error {
	var pattern string
	for _, prefix := range []string{"%RW~", "%R~", "%W~"} {
		if after, ok := strings.CutPrefix(token, prefix); ok {
			pattern = after
			break
		}
	}
	if pattern == "" {
		return fmt.Errorf("missing explicit %%R/%%W/%%RW selector")
	}
	if pattern == "*" {
		return fmt.Errorf("universal key pattern is not a least-privilege lane")
	}
	if strings.ContainsAny(pattern, "\"'\\()") || strings.ContainsFunc(pattern, unicode.IsControl) {
		return fmt.Errorf("pattern contains unsafe characters")
	}
	if !strings.HasPrefix(pattern, "{") || !strings.ContainsAny(pattern, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789") {
		return fmt.Errorf("pattern must name a tagged orchestrator keyspace")
	}
	return nil
}

func validateACLChannelToken(token string) error {
	pattern, ok := strings.CutPrefix(token, "&")
	if !ok || pattern == "" {
		return fmt.Errorf("missing explicit & channel selector")
	}
	if pattern == "*" {
		return fmt.Errorf("universal channel pattern is not a least-privilege lane")
	}
	if strings.ContainsAny(pattern, "\"'\\()") || strings.ContainsFunc(pattern, unicode.IsControl) {
		return fmt.Errorf("channel pattern contains unsafe characters")
	}
	if !strings.HasPrefix(pattern, "{") || !strings.Contains(pattern, "}:") || !strings.ContainsAny(pattern, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789") {
		return fmt.Errorf("channel pattern must name a tagged orchestrator namespace")
	}
	return nil
}

func validateACLCommandToken(token string) error {
	if !strings.HasPrefix(token, "+") || len(token) == 1 {
		return fmt.Errorf("only explicit positive command grants are supported")
	}
	if strings.Contains(token, "@") {
		return fmt.Errorf("command categories are not least-privilege grants")
	}
	for _, r := range token[1:] {
		if r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '|' || r == '_' || r == '-' {
			continue
		}
		return fmt.Errorf("unsupported command character %q", r)
	}
	return nil
}

// BootstrapKey builds the canonical `{cfg}` bootstrap keyspace shared by the
// writer, readers and ACL contract. Identifier parts may not contain hash-tag
// delimiters.
func BootstrapKey(parts ...string) (string, error) {
	if len(parts) == 0 {
		return "", fmt.Errorf("%w: empty bootstrap key", ErrKey)
	}
	for _, part := range parts {
		if err := checkID("bootstrap key part", part); err != nil {
			return "", err
		}
	}
	return "{cfg}:bootstrap:" + strings.Join(parts, ":"), nil
}
