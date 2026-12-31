package bootstrap

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// Validator compiles the 20 Draft 2020-12 domain schemas and validates
// bootstrap documents against them. Schema ids are read from the schema
// files, never hardcoded.
type Validator struct {
	byName map[string]*jsonschema.Schema
}

func pathsWithSuffix(dir, suffix string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read directory %s: %w", dir, err)
	}
	paths := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), suffix) {
			continue
		}
		paths = append(paths, filepath.Join(dir, entry.Name()))
	}
	return paths, nil
}

// CompileSchemas compiles every *.schema.json in dir. Each document must
// declare a Draft 2020-12 $schema and a unique $id; the file stem becomes the
// lookup name.
func CompileSchemas(dir string) (*Validator, error) {
	paths, err := pathsWithSuffix(dir, ".schema.json")
	if err != nil {
		return nil, err
	}
	if len(paths) != len(domain.EntityKinds()) {
		return nil, fmt.Errorf("expected %d schemas in %s, found %d", len(domain.EntityKinds()), dir, len(paths))
	}
	compiler := jsonschema.NewCompiler()
	compiler.DefaultDraft(jsonschema.Draft2020)
	compiler.AssertFormat()
	v := &Validator{byName: make(map[string]*jsonschema.Schema, len(paths))}
	for _, path := range paths {
		raw, err := os.ReadFile(path) //nolint:gosec // reads validated or operator-configured file path
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", path, err)
		}
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", path, err)
		}
		id, err := schemaID(doc)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if err := compiler.AddResource(id, doc); err != nil {
			return nil, fmt.Errorf("register %s: %w", path, err)
		}
		name := strings.TrimSuffix(filepath.Base(path), ".schema.json")
		if _, dup := v.byName[name]; dup {
			return nil, fmt.Errorf("duplicate schema stem %q in %s", name, dir)
		}
		compiled, err := compiler.Compile(id)
		if err != nil {
			return nil, fmt.Errorf("compile %s: %w", path, err)
		}
		v.byName[name] = compiled
	}
	want := make([]string, 0, len(domain.EntityKinds()))
	for _, kind := range domain.EntityKinds() {
		want = append(want, kind.SchemaName())
	}
	slices.Sort(want)
	if got := v.Names(); !slices.Equal(got, want) {
		return nil, fmt.Errorf("schema names in %s do not match domain entity kinds: got %v want %v", dir, got, want)
	}
	return v, nil
}

// schemaID extracts the $id of an unmarshalled schema document.
func schemaID(doc any) (string, error) {
	obj, ok := doc.(map[string]any)
	if !ok {
		return "", fmt.Errorf("schema is not a JSON object")
	}
	rawID, ok := obj["$id"]
	if !ok {
		return "", fmt.Errorf("schema is missing $id")
	}
	id, ok := rawID.(string)
	if !ok || id == "" {
		return "", fmt.Errorf("schema $id is not a non-empty string")
	}
	return id, nil
}

// Names returns the compiled schema stems in sorted order.
func (v *Validator) Names() []string {
	names := make([]string, 0, len(v.byName))
	for name := range v.byName {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// Validate implements domain.SchemaValidator for control-plane entity payloads.
func (v *Validator) Validate(_ context.Context, kind domain.EntityKind, payload json.RawMessage) error {
	schema, ok := v.byName[string(kind)]
	if !ok {
		return fmt.Errorf("no schema named %q", kind)
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(payload))
	if err != nil {
		return err
	}
	return schema.Validate(doc)
}

// ValidateFile validates one JSON document against the schema whose stem
// matches the file name. A file without a matching schema is an error.
func (v *Validator) ValidateFile(path string) error {
	name := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
	schema, ok := v.byName[name]
	if !ok {
		return fmt.Errorf("%s: no schema named %q", path, name)
	}
	raw, err := os.ReadFile(path) //nolint:gosec // reads validated or operator-configured file path
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}
	if err := schema.Validate(doc); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

// EntityRecord is one validated bootstrap document.
type EntityRecord struct {
	Stem string
	Raw  json.RawMessage
}

// LoadBootstrapDir loads and validates every *.json in dir against the
// compiled schemas. PlatformPolicy documents additionally pass the domain
// validation, which enforces the PlatformPolicy lease invariants
// running_lease_ttl_ms >= 3*heartbeat_interval_ms + failover_budget_ms and
// accept_ttl_ms >= failover_budget_ms + heartbeat_interval_ms.
func (v *Validator) LoadBootstrapDir(dir string) ([]EntityRecord, error) {
	paths, err := pathsWithSuffix(dir, ".json")
	if err != nil {
		return nil, err
	}
	records := make([]EntityRecord, 0, len(paths))
	for _, path := range paths {
		raw, err := os.ReadFile(path) //nolint:gosec // reads validated or operator-configured file path
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", path, err)
		}
		if err := validateNoHardcodedSecrets(path, raw); err != nil {
			return nil, err
		}
		if err := v.validateRaw(path, raw); err != nil {
			return nil, err
		}
		name := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
		records = append(records, EntityRecord{Stem: name, Raw: raw})
	}
	return records, nil
}

// validateRaw runs the JSON schema check plus the typed domain validation for
// the entity kinds the bootstrap import owns.
func (v *Validator) validateRaw(path string, raw []byte) error {
	name := strings.TrimSuffix(filepath.Base(path), filepath.Ext(path))
	schema, ok := v.byName[name]
	if !ok {
		return fmt.Errorf("%s: no schema named %q", path, name)
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}
	if err := schema.Validate(doc); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	switch name {
	case string(domain.KindPlatformPolicy):
		return validateTyped[domain.PlatformPolicy](path, raw)
	case string(domain.KindPool):
		return validateTyped[domain.Pool](path, raw)
	case string(domain.KindSystem):
		return validateTyped[domain.System](path, raw)
	case string(domain.KindRule):
		return validateTyped[domain.Rule](path, raw)
	case string(domain.KindExecutionProfile):
		return validateTyped[domain.ExecutionProfile](path, raw)
	default:
		return nil
	}
}

// validateTyped decodes raw as T and applies its domain Validate method. PT is
// the pointer form carrying the Validate receiver.
func validateTyped[T any, PT interface {
	*T
	Validate() error
}](path string, raw []byte) error {
	var entity T
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&entity); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	typed := PT(&entity)
	if err := typed.Validate(); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}
