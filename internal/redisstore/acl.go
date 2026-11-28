package redisstore

import (
	"fmt"
	"strings"
)

// ACLRole is the transport-independent least-privilege Valkey role contract
// for one service lane. Passwords stay Class-B secrets; only names, key
// patterns and command families live in the Class-C ACL policy document.
type ACLRole struct {
	Name        string `json:"name"`
	KeyPatterns string `json:"key_patterns"`
	Commands    string `json:"commands"`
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
func ACLSetUserRule(role ACLRole, password string) (string, error) {
	if password == "" || strings.ContainsAny(password, " \t\r\n\"'\\") {
		return "", fmt.Errorf("%w: unsafe ACL password encoding", ErrBadInput)
	}
	return fmt.Sprintf(`reset on ">%s" resetkeys %s %s`, password, role.KeyPatterns, role.Commands), nil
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
