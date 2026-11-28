package bootstrap

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ParseACLRoles validates the Class-C Valkey ACL role policy.
func ParseACLRoles(raw []byte) ([]redisstore.ACLRole, error) {
	var doc struct {
		SchemaVersion int                  `json:"schema_version"`
		Roles         []redisstore.ACLRole `json:"roles"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("bootstrap import: valkey-acl.json: invalid JSON: %w", err)
	}
	if doc.SchemaVersion != 1 {
		return nil, fmt.Errorf("bootstrap import: valkey-acl.json: schema_version must be 1")
	}
	if len(doc.Roles) == 0 {
		return nil, fmt.Errorf("bootstrap import: valkey-acl.json: roles must not be empty")
	}
	seen := make(map[string]bool, len(doc.Roles))
	for i, role := range doc.Roles {
		if !validACLRoleName(role.Name) {
			return nil, fmt.Errorf("bootstrap import: valkey-acl.json: roles[%d]: invalid role name %q", i, role.Name)
		}
		if role.KeyPatterns == "" || role.Commands == "" {
			return nil, fmt.Errorf("bootstrap import: valkey-acl.json: roles[%d]: key_patterns and commands must not be empty", i)
		}
		if strings.ContainsAny(role.KeyPatterns, "\r\n") || strings.ContainsAny(role.Commands, "\r\n") {
			return nil, fmt.Errorf("bootstrap import: valkey-acl.json: roles[%d]: ACL rule fragments must be single-line", i)
		}
		if seen[role.Name] {
			return nil, fmt.Errorf("bootstrap import: valkey-acl.json: duplicate role %q", role.Name)
		}
		seen[role.Name] = true
	}
	return doc.Roles, nil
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
