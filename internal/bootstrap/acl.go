package bootstrap

import (
	"encoding/json"
	"fmt"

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
		if err := redisstore.ValidateACLRole(role); err != nil {
			return nil, fmt.Errorf("bootstrap import: valkey-acl.json: roles[%d]: %w", i, err)
		}
		if seen[role.Name] {
			return nil, fmt.Errorf("bootstrap import: valkey-acl.json: duplicate role %q", role.Name)
		}
		seen[role.Name] = true
	}
	return doc.Roles, nil
}
