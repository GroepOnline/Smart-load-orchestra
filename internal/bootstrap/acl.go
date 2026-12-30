package bootstrap

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ParseACLRoles validates the Class-C Valkey ACL role policy.
func ParseACLRoles(raw []byte) ([]redisstore.ACLRole, error) {
	var doc struct {
		SchemaVersion int                  `json:"schema_version"`
		Roles         []redisstore.ACLRole `json:"roles"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("bootstrap import: valkey-acl.json: invalid JSON: %w", err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("bootstrap import: valkey-acl.json: invalid JSON: trailing data")
	}
	if doc.SchemaVersion != 2 {
		return nil, fmt.Errorf("bootstrap import: valkey-acl.json: schema_version must be 2")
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
