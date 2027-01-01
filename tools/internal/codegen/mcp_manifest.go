package codegen

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

// DefaultSurfaceManifestPath is the repository-relative path to the control-plane
// MCP and CLI surface manifest.
const DefaultSurfaceManifestPath = "api/openapi/control-surface-manifest.yaml"

// SurfaceManifest declares generated MCP tool groups and full OpenAPI operation
// parity coverage across MCP and chef-cli.
type SurfaceManifest struct {
	Version            int                        `yaml:"version"`
	Spec               string                     `yaml:"spec"`
	MCPGeneratedGroups []MCPGeneratedGroup        `yaml:"mcp_generated_groups"`
	Operations         map[string]OperationPolicy `yaml:"operations"`
}

// MCPGeneratedGroup groups generated MCP tools into one modular .gen.go file.
type MCPGeneratedGroup struct {
	Name     string             `yaml:"name"`
	File     string             `yaml:"file"`
	FuncName string             `yaml:"func_name"`
	Tools    []MCPGeneratedTool `yaml:"tools"`
}

// MCPGeneratedTool maps one OpenAPI operationId to a generated MCP ToolDef.
type MCPGeneratedTool struct {
	OperationID string              `yaml:"operation_id"`
	ToolName    string              `yaml:"tool_name"`
	Description string              `yaml:"description"`
	Scope       string              `yaml:"scope"`
	IDParam     string              `yaml:"id_param"`
	Annotations MCPToolAnnotations  `yaml:"annotations"`
	Headers     *MCPHeaderOverrides `yaml:"headers,omitempty"`
}

// MCPToolAnnotations mirrors internal/mcpadapter.ToolAnnotations.
type MCPToolAnnotations struct {
	ReadOnly    bool `yaml:"read_only"`
	Destructive bool `yaml:"destructive"`
	Idempotent  bool `yaml:"idempotent"`
	OpenWorld   bool `yaml:"open_world"`
}

// MCPHeaderOverrides optionally overrides header requirements derived from OpenAPI.
type MCPHeaderOverrides struct {
	RequireIfMatch        *bool `yaml:"require_if_match,omitempty"`
	RequireIdempotencyKey *bool `yaml:"require_idempotency_key,omitempty"`
}

// OperationPolicy declares how an OpenAPI operationId is covered on MCP/CLI
// or why it is intentionally excluded.
type OperationPolicy struct {
	MCPTool        string `yaml:"mcp_tool"`
	CLICommand     string `yaml:"cli_command"`
	ExcludedReason string `yaml:"excluded_reason"`
}

type openAPIDoc struct {
	Paths      map[string]openAPIPathItem `yaml:"paths"`
	Components openAPIComponents          `yaml:"components"`
}

type openAPIPathItem struct {
	Summary     string             `yaml:"summary"`
	Description string             `yaml:"description"`
	Servers     []any              `yaml:"servers"`
	Parameters  []openAPIParameter `yaml:"parameters"`
	Get         *openAPIOperation  `yaml:"get"`
	Post        *openAPIOperation  `yaml:"post"`
	Put         *openAPIOperation  `yaml:"put"`
	Delete      *openAPIOperation  `yaml:"delete"`
	Patch       *openAPIOperation  `yaml:"patch"`
}

type openAPIComponents struct {
	Schemas map[string]map[string]any `yaml:"schemas"`
}

type openAPIOperation struct {
	OperationID string             `yaml:"operationId"`
	Summary     string             `yaml:"summary"`
	Description string             `yaml:"description"`
	Parameters  []openAPIParameter `yaml:"parameters"`
	RequestBody *openAPIReqBody    `yaml:"requestBody"`
}

type openAPIParameter struct {
	Name        string         `yaml:"name"`
	In          string         `yaml:"in"`
	Description string         `yaml:"description"`
	Required    bool           `yaml:"required"`
	Schema      map[string]any `yaml:"schema"`
}

type openAPIReqBody struct {
	Description string                      `yaml:"description"`
	Required    bool                        `yaml:"required"`
	Content     map[string]openAPIMediaType `yaml:"content"`
}

type openAPIMediaType struct {
	Schema map[string]any `yaml:"schema"`
}

type resolvedOperation struct {
	OperationID string
	Method      string
	Path        string
	Op          openAPIOperation
}

// LoadSurfaceManifest reads and validates a SurfaceManifest YAML file.
func LoadSurfaceManifest(path string) (SurfaceManifest, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // internal codegen reads repo manifest path
	if err != nil {
		return SurfaceManifest{}, fmt.Errorf("read surface manifest %s: %w", path, err)
	}
	var m SurfaceManifest
	if err := yaml.Unmarshal(raw, &m); err != nil {
		return SurfaceManifest{}, fmt.Errorf("parse surface manifest %s: %w", path, err)
	}
	if m.Version != 1 {
		return SurfaceManifest{}, fmt.Errorf("surface manifest %s: unsupported version %d (want 1)", path, m.Version)
	}
	if strings.TrimSpace(m.Spec) == "" {
		return SurfaceManifest{}, fmt.Errorf("surface manifest %s: spec path is required", path)
	}
	if len(m.Operations) == 0 {
		return SurfaceManifest{}, fmt.Errorf("surface manifest %s: operations map is empty", path)
	}
	return m, nil
}

func loadOpenAPIOperations(specPath string) (map[string]resolvedOperation, map[string]map[string]any, error) {
	raw, err := os.ReadFile(specPath) //nolint:gosec // internal codegen reads OpenAPI spec path
	if err != nil {
		return nil, nil, fmt.Errorf("read OpenAPI spec %s: %w", specPath, err)
	}
	var doc openAPIDoc
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, nil, fmt.Errorf("parse OpenAPI spec %s: %w", specPath, err)
	}
	ops := make(map[string]resolvedOperation, 128)
	paths := make([]string, 0, len(doc.Paths))
	for p := range doc.Paths {
		paths = append(paths, p)
	}
	slices.Sort(paths)
	for _, p := range paths {
		item := doc.Paths[p]
		methodOps := []struct {
			method string
			op     *openAPIOperation
		}{
			{"get", item.Get},
			{"post", item.Post},
			{"put", item.Put},
			{"delete", item.Delete},
			{"patch", item.Patch},
		}
		for _, entry := range methodOps {
			if entry.op == nil {
				continue
			}
			op := *entry.op
			op.Parameters = mergePathAndOpParameters(item.Parameters, op.Parameters)
			opID := strings.TrimSpace(op.OperationID)
			if opID == "" {
				return nil, nil, fmt.Errorf("OpenAPI %s %s is missing operationId", strings.ToUpper(entry.method), p)
			}
			if _, dup := ops[opID]; dup {
				return nil, nil, fmt.Errorf("duplicate operationId %q in %s", opID, specPath)
			}
			ops[opID] = resolvedOperation{
				OperationID: opID,
				Method:      strings.ToUpper(entry.method),
				Path:        p,
				Op:          op,
			}
		}
	}
	return ops, doc.Components.Schemas, nil
}

func mergePathAndOpParameters(pathParams, opParams []openAPIParameter) []openAPIParameter {
	if len(pathParams) == 0 {
		return opParams
	}
	overridden := make(map[string]bool, len(opParams))
	for _, p := range opParams {
		overridden[p.In+"\x00"+p.Name] = true
	}
	merged := make([]openAPIParameter, 0, len(pathParams)+len(opParams))
	for _, p := range pathParams {
		if !overridden[p.In+"\x00"+p.Name] {
			merged = append(merged, p)
		}
	}
	merged = append(merged, opParams...)
	return merged
}

func resolveSpecPath(repoRoot string, manifest SurfaceManifest) string {
	if filepath.IsAbs(manifest.Spec) {
		return manifest.Spec
	}
	return filepath.Join(repoRoot, filepath.FromSlash(manifest.Spec))
}

const maxSchemaResolveDepth = 16

func resolveSchemaRef(schema map[string]any, components map[string]map[string]any, depth int) (map[string]any, error) {
	if schema == nil {
		return nil, nil
	}
	if depth > maxSchemaResolveDepth {
		return nil, fmt.Errorf("OpenAPI schema resolution exceeded max depth %d", maxSchemaResolveDepth)
	}
	if ref, ok := schema["$ref"].(string); ok {
		return resolveRefTarget(ref, components, depth)
	}
	out := make(map[string]any, len(schema))
	for k, v := range schema {
		if strings.HasPrefix(k, "x-") {
			continue
		}
		resolved, ok, err := resolveSchemaEntry(k, v, components, depth)
		if err != nil {
			return nil, err
		}
		if ok {
			out[k] = resolved
		}
	}
	return out, nil
}

func resolveSchemaEntry(k string, v any, components map[string]map[string]any, depth int) (any, bool, error) {
	switch k {
	case "properties":
		props, ok := v.(map[string]any)
		if !ok {
			return nil, false, nil
		}
		resolved, err := resolveSchemaProperties(props, components, depth+1)
		return resolved, err == nil, err
	case "items":
		itemMap, ok := v.(map[string]any)
		if !ok {
			return nil, false, nil
		}
		resolved, err := resolveSchemaRef(itemMap, components, depth+1)
		return resolved, err == nil, err
	case "additionalProperties":
		apMap, ok := v.(map[string]any)
		if !ok {
			return v, true, nil
		}
		resolved, err := resolveSchemaRef(apMap, components, depth+1)
		return resolved, err == nil, err
	case "anyOf", "oneOf", "allOf":
		list, ok := v.([]any)
		if !ok {
			return nil, false, nil
		}
		resolved, err := resolveSchemaList(list, components, depth+1)
		return resolved, err == nil, err
	default:
		return v, true, nil
	}
}

func resolveRefTarget(ref string, components map[string]map[string]any, depth int) (map[string]any, error) {
	const prefix = "#/components/schemas/"
	name, found := strings.CutPrefix(ref, prefix)
	if !found {
		return nil, fmt.Errorf("unsupported OpenAPI schema $ref %q", ref)
	}
	target, exists := components[name]
	if !exists {
		return nil, fmt.Errorf("unresolved OpenAPI schema $ref %q", ref)
	}
	return resolveSchemaRef(target, components, depth+1)
}

func resolveSchemaProperties(props map[string]any, components map[string]map[string]any, depth int) (map[string]any, error) {
	resolvedProps := make(map[string]any, len(props))
	for propName, propVal := range props {
		if propMap, ok := propVal.(map[string]any); ok {
			resolved, err := resolveSchemaRef(propMap, components, depth)
			if err != nil {
				return nil, err
			}
			resolvedProps[propName] = resolved
		}
	}
	return resolvedProps, nil
}

func resolveSchemaList(list []any, components map[string]map[string]any, depth int) ([]any, error) {
	resolvedList := make([]any, 0, len(list))
	for _, entry := range list {
		if entryMap, ok := entry.(map[string]any); ok {
			resolved, err := resolveSchemaRef(entryMap, components, depth)
			if err != nil {
				return nil, err
			}
			resolvedList = append(resolvedList, resolved)
		}
	}
	return resolvedList, nil
}
