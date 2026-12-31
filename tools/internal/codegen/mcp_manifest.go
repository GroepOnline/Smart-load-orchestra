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
	Paths      map[string]map[string]openAPIOperation `yaml:"paths"`
	Components openAPIComponents                      `yaml:"components"`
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
		methods := doc.Paths[p]
		for _, method := range []string{"get", "post", "put", "delete", "patch"} {
			op, ok := methods[method]
			if !ok {
				continue
			}
			opID := strings.TrimSpace(op.OperationID)
			if opID == "" {
				return nil, nil, fmt.Errorf("OpenAPI %s %s is missing operationId", strings.ToUpper(method), p)
			}
			if _, dup := ops[opID]; dup {
				return nil, nil, fmt.Errorf("duplicate operationId %q in %s", opID, specPath)
			}
			ops[opID] = resolvedOperation{
				OperationID: opID,
				Method:      strings.ToUpper(method),
				Path:        p,
				Op:          op,
			}
		}
	}
	return ops, doc.Components.Schemas, nil
}

func resolveSpecPath(repoRoot string, manifest SurfaceManifest) string {
	if filepath.IsAbs(manifest.Spec) {
		return manifest.Spec
	}
	return filepath.Join(repoRoot, filepath.FromSlash(manifest.Spec))
}

func resolveSchemaRef(schema map[string]any, components map[string]map[string]any, depth int) map[string]any {
	if schema == nil {
		return nil
	}
	if depth > 4 {
		return map[string]any{"type": "object"}
	}
	if ref, ok := schema["$ref"].(string); ok {
		return resolveRefTarget(ref, components, depth)
	}
	out := make(map[string]any, len(schema))
	for k, v := range schema {
		if strings.HasPrefix(k, "x-") {
			continue
		}
		switch k {
		case "properties":
			if props, ok := v.(map[string]any); ok {
				out[k] = resolveSchemaProperties(props, components, depth+1)
			}
		case "items":
			if itemMap, ok := v.(map[string]any); ok {
				out[k] = resolveSchemaRef(itemMap, components, depth+1)
			}
		case "additionalProperties":
			if apMap, ok := v.(map[string]any); ok {
				out[k] = resolveSchemaRef(apMap, components, depth+1)
			} else {
				out[k] = v
			}
		case "anyOf", "oneOf", "allOf":
			if list, ok := v.([]any); ok {
				out[k] = resolveSchemaList(list, components, depth+1)
			}
		default:
			out[k] = v
		}
	}
	return out
}

func resolveRefTarget(ref string, components map[string]map[string]any, depth int) map[string]any {
	const prefix = "#/components/schemas/"
	if name, found := strings.CutPrefix(ref, prefix); found {
		if target, exists := components[name]; exists {
			return resolveSchemaRef(target, components, depth+1)
		}
	}
	return map[string]any{"type": "object"}
}

func resolveSchemaProperties(props map[string]any, components map[string]map[string]any, depth int) map[string]any {
	resolvedProps := make(map[string]any, len(props))
	for propName, propVal := range props {
		if propMap, ok := propVal.(map[string]any); ok {
			resolvedProps[propName] = resolveSchemaRef(propMap, components, depth)
		}
	}
	return resolvedProps
}

func resolveSchemaList(list []any, components map[string]map[string]any, depth int) []any {
	resolvedList := make([]any, 0, len(list))
	for _, entry := range list {
		if entryMap, ok := entry.(map[string]any); ok {
			resolvedList = append(resolvedList, resolveSchemaRef(entryMap, components, depth))
		}
	}
	return resolvedList
}
