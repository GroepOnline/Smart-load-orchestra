package domain

import (
	"encoding/json"
	"fmt"
	"sync"
)

// UpgradeFunc transforms a JSON entity payload between consecutive
// schema_versions. Steps are registered per (kind, from) edge and chained.
type UpgradeFunc func(payload json.RawMessage) (json.RawMessage, error)

type upgradeStep struct {
	to SchemaVersion
	fn UpgradeFunc
}

// EntityUpgrader is a thread-safe registry of forward-only schema version
// upgrade steps. Upgrades walk the (kind, version) edge graph step by step.
type EntityUpgrader struct {
	mu    sync.RWMutex
	steps map[EntityKind]map[SchemaVersion]upgradeStep
}

// NewEntityUpgrader returns an empty registry.
func NewEntityUpgrader() *EntityUpgrader {
	return &EntityUpgrader{steps: make(map[EntityKind]map[SchemaVersion]upgradeStep)}
}

// Register installs the step kind: from -> to. Rejects unknown kinds, nil
// transforms, non-forward steps and duplicate edges.
func (u *EntityUpgrader) Register(kind EntityKind, from, to SchemaVersion, fn UpgradeFunc) error {
	if !kind.Valid() {
		return fmt.Errorf("%w: %q", ErrUnknownEntityKind, kind)
	}
	if fn == nil {
		return fmt.Errorf("upgrade %s %s -> %s: nil transform", kind, from, to)
	}
	from, err := normalizeVersion(from)
	if err != nil {
		return err
	}
	to, err = normalizeVersion(to)
	if err != nil {
		return err
	}
	cmp, err := compareVersions(from, to)
	if err != nil {
		return err
	}
	if cmp >= 0 {
		return fmt.Errorf("%w: %s %s -> %s is not forward", ErrDowngrade, kind, from, to)
	}
	u.mu.Lock()
	defer u.mu.Unlock()
	edges := u.steps[kind]
	if edges == nil {
		edges = make(map[SchemaVersion]upgradeStep)
		u.steps[kind] = edges
	}
	if _, dup := edges[from]; dup {
		return fmt.Errorf("upgrade %s %s: duplicate step registered", kind, from)
	}
	edges[from] = upgradeStep{to: to, fn: fn}
	return nil
}

// Upgrade walks payload (whose schema_version it reads) to the target
// schema_version by chaining registered steps, stamping each intermediate
// version onto the payload. Same-version input returns unchanged.
func (u *EntityUpgrader) Upgrade(kind EntityKind, target SchemaVersion, payload json.RawMessage) (json.RawMessage, error) {
	if !kind.Valid() {
		return nil, fmt.Errorf("%w: %q", ErrUnknownEntityKind, kind)
	}
	current, err := schemaVersionOf(payload)
	if err != nil {
		return nil, err
	}
	cmp, err := compareVersions(current, target)
	if err != nil {
		return nil, err
	}
	if cmp == 0 {
		return payload, nil
	}
	if cmp > 0 {
		return nil, fmt.Errorf("%w: %s %s -> %s", ErrDowngrade, kind, current, target)
	}
	current, err = normalizeVersion(current)
	if err != nil {
		return nil, err
	}
	target, err = normalizeVersion(target)
	if err != nil {
		return nil, err
	}
	u.mu.RLock()
	defer u.mu.RUnlock()
	visited := map[SchemaVersion]bool{current: true}
	for current != target {
		edges := u.steps[kind]
		step, ok := edges[current]
		if !ok {
			return nil, fmt.Errorf("%w: %s %s -> %s", ErrNoUpgradePath, kind, current, target)
		}
		cmp, err = compareVersions(step.to, target)
		if err != nil {
			return nil, err
		}
		if cmp > 0 {
			return nil, fmt.Errorf("%w: %s %s -> %s overshoots %s", ErrNoUpgradePath, kind, current, step.to, target)
		}
		if visited[step.to] {
			return nil, fmt.Errorf("%w: %s at %s", ErrUpgradeCycle, kind, step.to)
		}
		visited[step.to] = true
		payload, err = step.fn(payload)
		if err != nil {
			return nil, fmt.Errorf("upgrade %s %s -> %s: %w", kind, current, step.to, err)
		}
		payload, err = stampVersion(payload, step.to)
		if err != nil {
			return nil, err
		}
		current = step.to
	}
	return payload, nil
}

func schemaVersionOf(payload json.RawMessage) (SchemaVersion, error) {
	var env struct {
		SchemaVersion SchemaVersion `json:"schema_version"`
	}
	if err := json.Unmarshal(payload, &env); err != nil {
		return "", fmt.Errorf("%w: %v", ErrSchemaVersion, err)
	}
	if env.SchemaVersion == "" {
		return "", fmt.Errorf("%w: payload has no schema_version", ErrSchemaVersion)
	}
	if _, err := parseVersion(env.SchemaVersion); err != nil {
		return "", err
	}
	return env.SchemaVersion, nil
}

func stampVersion(payload json.RawMessage, v SchemaVersion) (json.RawMessage, error) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(payload, &doc); err != nil {
		return nil, fmt.Errorf("upgrade produced invalid JSON: %w", err)
	}
	if doc == nil {
		return nil, fmt.Errorf("upgrade produced non-object JSON")
	}
	version, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("encode schema version: %w", err)
	}
	doc["schema_version"] = version
	out, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("upgrade re-encode: %w", err)
	}
	return out, nil
}
