package main

import (
	"bytes"
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	maxWorkflowBindingBlobBytes = 256 << 10
	maxWorkflowYAMLDepth        = 64
	maxWorkflowYAMLNodes        = 8192
)

var (
	errWorkflowCommandNotPortable       = errors.New("direct workflow command is not an exact portable single-line run step")
	errWorkflowCommandBindingUnverified = errors.New("direct workflow command binding could not be verified")
)

// validateDirectWorkflowCommandBinding binds the selector command and all
// portable run steps to the exact workflow file content at the admitted
// immutable head. It deliberately supports only the portable subset Smart can
// execute exactly: pinned checkout materialization plus ordered, isolated
// shell run steps. Unsupported workflow semantics fail closed instead of being
// approximated.
func validateDirectWorkflowCommandBinding(ctx context.Context, resolver commitTreeResolver, event directTriggerEvent, trigger *directTrigger, workflow *workflowClassificationWorkflow) (string, error) {
	if resolver == nil {
		return "", errTreeResolverMissing
	}
	owner, repo, err := splitGitHubRepo(event.Repo)
	if err != nil {
		return "", err
	}
	if !domain.ValidImpactWorkflowPath(trigger.WorkflowPath) {
		return "", errors.New("direct trigger workflow path is not a canonical workflow file path")
	}
	content, blobSHA, err := resolver.GetFileContent(ctx, owner, repo, trigger.WorkflowPath, event.HeadSHA)
	if err != nil {
		return "", fmt.Errorf("%w: resolve exact workflow file content: %v", errWorkflowCommandBindingUnverified, err)
	}
	if blobSHA != workflow.BlobSHA {
		return "", fmt.Errorf("workflow file blob %s does not match classification blob %s", blobSHA, workflow.BlobSHA)
	}
	executionCommand, err := derivePortableWorkflowExecutionCommand(content, blobSHA, trigger.JobID, trigger.Command)
	if err != nil {
		return "", err
	}
	root, err := parseWorkflowYAMLDocument(content)
	if err != nil {
		return "", err
	}
	if err := validateDirectWorkflowEventFilters(ctx, resolver, event, root); err != nil {
		return "", err
	}
	return executionCommand, nil
}

func validatePortableWorkflowCommand(content []byte, blobSHA, jobID, command string) error {
	_, err := derivePortableWorkflowExecutionCommand(content, blobSHA, jobID, command)
	return err
}

func derivePortableWorkflowExecutionCommand(content []byte, blobSHA, jobID, command string) (string, error) {
	if err := validateWorkflowBindingInputs(content, blobSHA, command); err != nil {
		return "", err
	}
	root, err := parseWorkflowYAMLDocument(content)
	if err != nil {
		return "", err
	}
	workflowEnv, err := portableWorkflowEnvMapping(yamlMappingValue(root, "env"), "workflow")
	if err != nil {
		return "", err
	}
	steps, jobEnv, err := portableWorkflowJobSteps(root, jobID)
	if err != nil {
		return "", err
	}
	scripts, err := portableWorkflowRunScripts(steps, command, mergePortableWorkflowEnv(workflowEnv, jobEnv))
	if err != nil {
		return "", err
	}
	return portableWorkflowShellSequence(scripts), nil
}

func validateWorkflowBindingInputs(content []byte, blobSHA, command string) error {
	if len(content) == 0 || len(content) > maxWorkflowBindingBlobBytes {
		return errors.New("workflow blob content is empty or exceeds the bounded workflow size")
	}
	if !validSHA1Hex(blobSHA) || gitBlobSHA1(content) != blobSHA {
		return errors.New("workflow blob content does not match its exact blob identity")
	}
	if !exactPortableCommandString(command) {
		return errWorkflowCommandNotPortable
	}
	return nil
}

func portableWorkflowJobSteps(root *yaml.Node, jobID string) (*yaml.Node, map[string]string, error) {
	if err := validatePortableWorkflowRootKeys(root); err != nil {
		return nil, nil, err
	}
	jobs := yamlMappingValue(root, "jobs")
	if jobs == nil || jobs.Kind != yaml.MappingNode {
		return nil, nil, errors.New("workflow jobs mapping is missing")
	}
	job := yamlMappingValue(jobs, jobID)
	if job == nil || job.Kind != yaml.MappingNode {
		return nil, nil, fmt.Errorf("workflow job %q is missing", jobID)
	}
	if err := validatePortableWorkflowJobKeys(job); err != nil {
		return nil, nil, fmt.Errorf("workflow job %q is not portable: %w", jobID, err)
	}
	jobEnv, err := portableWorkflowEnvMapping(yamlMappingValue(job, "env"), fmt.Sprintf("workflow job %q", jobID))
	if err != nil {
		return nil, nil, err
	}
	steps := yamlMappingValue(job, "steps")
	if steps == nil || steps.Kind != yaml.SequenceNode || len(steps.Content) == 0 {
		return nil, nil, fmt.Errorf("workflow job %q has no steps", jobID)
	}
	return steps, jobEnv, nil
}

type portableWorkflowRunScript struct {
	script string
	env    map[string]string
}

func portableWorkflowRunScripts(steps *yaml.Node, command string, inheritedEnv map[string]string) ([]portableWorkflowRunScript, error) {
	matches := 0
	scripts := make([]portableWorkflowRunScript, 0, len(steps.Content))
	for index, step := range steps.Content {
		script, checkout, err := portableWorkflowStep(index, step, inheritedEnv)
		if err != nil {
			return nil, err
		}
		if checkout {
			continue
		}
		if script.script == command {
			matches++
		}
		scripts = append(scripts, script)
	}
	if matches == 0 {
		return nil, errors.New("workflow job does not contain the exact portable selector command")
	}
	if matches != 1 {
		return nil, errors.New("workflow job contains the exact portable selector command more than once")
	}
	return scripts, nil
}

func portableWorkflowStep(index int, step *yaml.Node, inheritedEnv map[string]string) (portableWorkflowRunScript, bool, error) {
	if step == nil || step.Kind != yaml.MappingNode {
		return portableWorkflowRunScript{}, false, fmt.Errorf("workflow step %d is not a mapping", index)
	}
	run := yamlMappingValue(step, "run")
	if run != nil {
		return portableWorkflowRunStep(index, step, run, inheritedEnv)
	}
	return portableWorkflowUsesStep(index, step)
}

func portableWorkflowRunStep(index int, step, run *yaml.Node, inheritedEnv map[string]string) (portableWorkflowRunScript, bool, error) {
	if yamlMappingValue(step, "uses") != nil {
		return portableWorkflowRunScript{}, false, fmt.Errorf("workflow step %d mixes run and uses", index)
	}
	if !portableWorkflowStepShape(step) {
		return portableWorkflowRunScript{}, false, fmt.Errorf("workflow run step %d has unsupported modifiers", index)
	}
	if run.Kind != yaml.ScalarNode || run.Tag != "!!str" || run.Value == "" || strings.ContainsRune(run.Value, '\x00') || strings.Contains(run.Value, "${{") || portableWorkflowRuntimeReference(run.Value) {
		return portableWorkflowRunScript{}, false, fmt.Errorf("workflow run step %d is not an exact portable shell script", index)
	}
	stepEnv, err := portableWorkflowEnvMapping(yamlMappingValue(step, "env"), fmt.Sprintf("workflow run step %d", index))
	if err != nil {
		return portableWorkflowRunScript{}, false, err
	}
	return portableWorkflowRunScript{script: run.Value, env: mergePortableWorkflowEnv(inheritedEnv, stepEnv)}, false, nil
}

func portableWorkflowUsesStep(index int, step *yaml.Node) (portableWorkflowRunScript, bool, error) {
	uses := yamlMappingValue(step, "uses")
	if uses == nil {
		return portableWorkflowRunScript{}, false, fmt.Errorf("workflow step %d has neither run nor uses", index)
	}
	if !portableWorkflowCheckoutStepShape(step) || uses.Kind != yaml.ScalarNode || uses.Tag != "!!str" || !portableWorkflowCheckoutUses(uses.Value) {
		return portableWorkflowRunScript{}, false, fmt.Errorf("workflow uses step %d is not the exact pinned checkout materialization step", index)
	}
	return portableWorkflowRunScript{}, true, nil
}

func portableWorkflowCheckoutUses(value string) bool {
	if !strings.HasPrefix(value, "actions/checkout@") {
		return false
	}
	sha := strings.TrimPrefix(value, "actions/checkout@")
	if len(sha) != 40 || strings.ToLower(sha) != sha {
		return false
	}
	for _, r := range sha {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func portableWorkflowShellSequence(scripts []portableWorkflowRunScript) string {
	var out strings.Builder
	out.WriteString("set -e\n")
	for _, script := range scripts {
		out.WriteString("env ")
		out.WriteString(portableShellQuote("CI=true"))
		if len(script.env) != 0 {
			keys := make([]string, 0, len(script.env))
			for key := range script.env {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				out.WriteByte(' ')
				out.WriteString(portableShellQuote(key + "=" + script.env[key]))
			}
		}
		out.WriteByte(' ')
		out.WriteString("bash -eo pipefail -c ")
		out.WriteString(portableShellQuote(script.script))
		out.WriteByte('\n')
	}
	return out.String()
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
	for key, value := range base {
		merged[key] = value
	}
	for key, value := range overlay {
		merged[key] = value
	}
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
	sum := sha1.Sum(append([]byte(fmt.Sprintf("blob %d\x00", len(content))), content...))
	return fmt.Sprintf("%x", sum)
}

func parseWorkflowYAMLDocument(content []byte) (*yaml.Node, error) {
	dec := yaml.NewDecoder(bytes.NewReader(content))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		return nil, fmt.Errorf("parse workflow YAML: %w", err)
	}
	var trailing yaml.Node
	if err := dec.Decode(&trailing); err != io.EOF {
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
		"name": true, "runs-on": true, "timeout-minutes": true, "env": true, "permissions": true, "steps": true,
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
		if key != "name" && key != "run" && key != "env" {
			return false
		}
	}
	return true
}

func portableWorkflowCheckoutStepShape(step *yaml.Node) bool {
	for i := 0; i+1 < len(step.Content); i += 2 {
		key := step.Content[i].Value
		switch key {
		case "name", "uses":
		case "with":
			if !portableWorkflowCheckoutWith(step.Content[i+1]) {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func portableWorkflowCheckoutWith(with *yaml.Node) bool {
	if with == nil {
		return false
	}
	if with.Kind != yaml.MappingNode {
		return false
	}
	for i := 0; i+1 < len(with.Content); i += 2 {
		key := with.Content[i]
		value := with.Content[i+1]
		if key.Value != "persist-credentials" || value.Kind != yaml.ScalarNode || value.Tag != "!!bool" || value.Value != "false" {
			return false
		}
	}
	return true
}
