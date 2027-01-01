package workflow

import (
	"bytes"
	"crypto/sha1" //nolint:gosec // Git blob object hashing requires SHA-1
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"
)

func PortableWorkflowShellSequence(scripts []PortableWorkflowRunScript) string {
	var out strings.Builder
	out.WriteString("set -e\n")
	for _, script := range scripts {
		out.WriteString("smart_step_file=$(mktemp \"${TMPDIR:-/tmp}/smart-workflow-step.XXXXXX\") || exit 1\n")
		out.WriteString("printf '%s' ")
		out.WriteString(portableShellQuote(script.Script))
		out.WriteString(" > \"$smart_step_file\" || { rm -f \"$smart_step_file\"; exit 1; }\n")
		if !script.explicitBash {
			out.WriteString("if command -v bash >/dev/null 2>&1; then smart_step_shell=bash; else smart_step_shell=sh; fi\n")
		}
		out.WriteString("if (\n")
		if script.workingDirectory != "" {
			out.WriteString("cd -- ")
			out.WriteString(portableShellQuote(script.workingDirectory))
			out.WriteString(" &&\n")
		}
		writePortableWorkflowEnvPrefix(&out, script)
		if script.explicitBash {
			out.WriteString("bash --noprofile --norc -eo pipefail \"$smart_step_file\"\n")
		} else {
			out.WriteString("\"$smart_step_shell\" -e \"$smart_step_file\"\n")
		}
		out.WriteString("); then smart_step_rc=0; else smart_step_rc=$?; fi\n")
		out.WriteString("rm -f \"$smart_step_file\"\n")
		out.WriteString("if [ \"$smart_step_rc\" -ne 0 ]; then exit \"$smart_step_rc\"; fi\n")
	}
	return out.String()
}

func writePortableWorkflowEnvPrefix(out *strings.Builder, script PortableWorkflowRunScript) {
	out.WriteString("env ")
	out.WriteString(portableShellQuote("CI=true"))
	if len(script.env) != 0 {
		keys := make([]string, 0, len(script.env))
		for key := range script.env {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		for _, key := range keys {
			out.WriteByte(' ')
			out.WriteString(portableShellQuote(key + "=" + script.env[key]))
		}
	}
	out.WriteByte(' ')
}

func portableWorkflowEnvMapping(env *yaml.Node, scope string) (map[string]string, error) {
	values := map[string]string{}
	if env == nil {
		return values, nil
	}
	if env.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%s env must be a mapping", scope)
	}
	for i := 0; i+1 < len(env.Content); i += 2 {
		key := env.Content[i]
		value := env.Content[i+1]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!str" || !portableWorkflowEnvName(key.Value) {
			return nil, fmt.Errorf("%s env contains an unsupported variable name", scope)
		}
		if value.Kind != yaml.ScalarNode || value.Tag != "!!str" || strings.ContainsRune(value.Value, '\x00') || strings.Contains(value.Value, "${{") {
			return nil, fmt.Errorf("%s env variable %q is not an exact literal string", scope, key.Value)
		}
		values[key.Value] = value.Value
	}
	return values, nil
}

func portableWorkflowEnvName(name string) bool {
	if name == "" || forbiddenPortableWorkflowEnvName(name) {
		return false
	}
	for index, char := range name {
		if char == '_' || (char >= 'A' && char <= 'Z') || (char >= 'a' && char <= 'z') || (index > 0 && char >= '0' && char <= '9') {
			continue
		}
		return false
	}
	return true
}

func forbiddenPortableWorkflowEnvName(name string) bool {
	upper := strings.ToUpper(name)
	return forbiddenWorkflowRuntimeEnvName(upper) || forbiddenWorkflowShellStateEnvName(upper) || forbiddenWorkflowCacheHomeEnvName(upper)
}

func forbiddenWorkflowRuntimeEnvName(upper string) bool {
	return upper == "PATH" || upper == "CI" || upper == "GIT_TERMINAL_PROMPT" || strings.HasPrefix(upper, "GITHUB_") || strings.HasPrefix(upper, "RUNNER_")
}

func forbiddenWorkflowShellStateEnvName(upper string) bool {
	return upper == "PWD" || upper == "OLDPWD" || upper == "SHLVL" || upper == "_"
}

func forbiddenWorkflowCacheHomeEnvName(upper string) bool {
	return upper == "HOME" || upper == "TMPDIR" || upper == "TEMP" || upper == "TMP" || strings.Contains(upper, "CACHE") || upper == "GOPATH" || upper == "GOMODCACHE" || upper == "CARGO_HOME" || upper == "RUSTUP_HOME"
}

func mergePortableWorkflowEnv(base, overlay map[string]string) map[string]string {
	merged := make(map[string]string, len(base)+len(overlay))
	maps.Copy(merged, base)
	maps.Copy(merged, overlay)
	return merged
}

func portableShellQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\"'\"'") + "'"
}

// portableWorkflowRuntimeReference detects textual shell references to GitHub
// Actions or runner runtime state that Smart does not faithfully reproduce.
// The scan intentionally does not try to prove quoting safety: eval, nested
// shells and command substitution can re-interpret quoted shell text. Any
// occurrence of these runtime expansion forms therefore fails closed instead
// of silently executing with empty or different values.
func portableWorkflowRuntimeReference(script string) bool {
	for _, pattern := range []string{"$0", "${0", "$BASH_SOURCE", "${BASH_SOURCE", "$GITHUB_", "${GITHUB_", "$RUNNER_", "${RUNNER_"} {
		if strings.Contains(script, pattern) {
			return true
		}
	}
	return false
}

func exactPortableCommandString(command string) bool {
	return command != "" && strings.TrimSpace(command) == command && !strings.ContainsAny(command, "\r\n\x00") && !strings.Contains(command, "${{") && !portableWorkflowRuntimeReference(command)
}

func gitBlobSHA1(content []byte) string {
	sum := sha1.Sum(append([]byte(fmt.Sprintf("blob %d\x00", len(content))), content...)) //nolint:gosec // Git blob object hashing requires SHA-1
	return fmt.Sprintf("%x", sum)
}

func ParseWorkflowYAMLDocument(content []byte) (*yaml.Node, error) {
	dec := yaml.NewDecoder(bytes.NewReader(content))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("parse workflow YAML: %w", err)
	}
	var trailing yaml.Node
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, errors.New("workflow YAML contains a second document")
		}
		return nil, fmt.Errorf("parse workflow YAML: %w", err)
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return nil, errors.New("workflow YAML root must be one mapping document")
	}
	if err := validateWorkflowYAMLNode(doc.Content[0]); err != nil {
		return nil, err
	}
	return doc.Content[0], nil
}

func validateWorkflowYAMLNode(node *yaml.Node) error {
	nodes := 0
	return validateWorkflowYAMLNodeBounded(node, 0, &nodes)
}

func validateWorkflowYAMLNodeBounded(node *yaml.Node, depth int, nodes *int) error {
	*nodes++
	if depth > maxWorkflowYAMLDepth || *nodes > maxWorkflowYAMLNodes {
		return errors.New("workflow YAML exceeds the bounded portable command shape")
	}
	if node.Kind == yaml.AliasNode {
		return errors.New("workflow YAML aliases are unsupported in portable command binding")
	}
	if node.Kind == yaml.MappingNode {
		if err := validateWorkflowYAMLMappingKeys(node); err != nil {
			return err
		}
	}
	for _, child := range node.Content {
		if err := validateWorkflowYAMLNodeBounded(child, depth+1, nodes); err != nil {
			return err
		}
	}
	return nil
}

func validateWorkflowYAMLMappingKeys(node *yaml.Node) error {
	if len(node.Content)%2 != 0 {
		return errors.New("workflow YAML mapping is malformed")
	}
	seen := map[string]bool{}
	for i := 0; i < len(node.Content); i += 2 {
		key := node.Content[i]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!str" || key.Value == "" || seen[key.Value] {
			return errors.New("workflow YAML mapping keys must be unique non-empty strings")
		}
		seen[key.Value] = true
	}
	return nil
}

func validatePortableWorkflowRootKeys(root *yaml.Node) error {
	return validatePortableWorkflowKeys(root, map[string]bool{
		"name": true, "on": true, "env": true, "permissions": true, "concurrency": true, "jobs": true,
	}, "workflow")
}

func validatePortableWorkflowJobKeys(job *yaml.Node) error {
	return validatePortableWorkflowKeys(job, map[string]bool{
		"name": true, "if": true, "runs-on": true, "timeout-minutes": true, "env": true, "permissions": true, "steps": true, "strategy": true, "needs": true, "services": true,
	}, "job")
}

func validatePortableWorkflowKeys(mapping *yaml.Node, allowed map[string]bool, scope string) error {
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		key := mapping.Content[i].Value
		if !allowed[key] {
			return fmt.Errorf("%s key %q is unsupported for portable command binding", scope, key)
		}
	}
	return nil
}

func yamlMappingValue(mapping *yaml.Node, key string) *yaml.Node {
	if mapping == nil || mapping.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == key {
			return mapping.Content[i+1]
		}
	}
	return nil
}

func portableWorkflowStepShape(step *yaml.Node) bool {
	for i := 0; i+1 < len(step.Content); i += 2 {
		key := step.Content[i].Value
		if key != "name" && key != "run" && key != "env" && key != "shell" && key != "working-directory" {
			return false
		}
	}
	return true
}
