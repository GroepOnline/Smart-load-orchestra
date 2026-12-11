package main

import (
	"bytes"
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"io"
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

// validateDirectWorkflowCommandBinding binds the selector command to the exact
// workflow file content at the admitted immutable head. This deliberately is
// not workflow graph execution: it proves that the opaque Class-C command is
// one unambiguous portable run step in the exact classified workflow/job.
func validateDirectWorkflowCommandBinding(ctx context.Context, resolver commitTreeResolver, event directTriggerEvent, trigger *directTrigger, workflow *workflowClassificationWorkflow) error {
	if resolver == nil {
		return errTreeResolverMissing
	}
	owner, repo, err := splitGitHubRepo(event.Repo)
	if err != nil {
		return err
	}
	if !domain.ValidImpactWorkflowPath(trigger.WorkflowPath) {
		return errors.New("direct trigger workflow path is not a canonical workflow file path")
	}
	content, blobSHA, err := resolver.GetFileContent(ctx, owner, repo, trigger.WorkflowPath, event.HeadSHA)
	if err != nil {
		return fmt.Errorf("%w: resolve exact workflow file content: %v", errWorkflowCommandBindingUnverified, err)
	}
	if blobSHA != workflow.BlobSHA {
		return fmt.Errorf("workflow file blob %s does not match classification blob %s", blobSHA, workflow.BlobSHA)
	}
	if err := validatePortableWorkflowCommand(content, blobSHA, trigger.JobID, trigger.Command); err != nil {
		return err
	}
	root, err := parseWorkflowYAMLDocument(content)
	if err != nil {
		return err
	}
	return validateDirectWorkflowEventFilters(ctx, resolver, event, root)
}

func validatePortableWorkflowCommand(content []byte, blobSHA, jobID, command string) error {
	if err := validateWorkflowBindingInputs(content, blobSHA, command); err != nil {
		return err
	}
	root, err := parseWorkflowYAMLDocument(content)
	if err != nil {
		return err
	}
	steps, err := portableWorkflowJobSteps(root, jobID)
	if err != nil {
		return err
	}
	return validatePortableWorkflowSteps(steps, command)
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

func portableWorkflowJobSteps(root *yaml.Node, jobID string) (*yaml.Node, error) {
	if err := validatePortableWorkflowRootKeys(root); err != nil {
		return nil, err
	}
	jobs := yamlMappingValue(root, "jobs")
	if jobs == nil || jobs.Kind != yaml.MappingNode {
		return nil, errors.New("workflow jobs mapping is missing")
	}
	job := yamlMappingValue(jobs, jobID)
	if job == nil || job.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("workflow job %q is missing", jobID)
	}
	if err := validatePortableWorkflowJobKeys(job); err != nil {
		return nil, fmt.Errorf("workflow job %q is not portable: %w", jobID, err)
	}
	steps := yamlMappingValue(job, "steps")
	if steps == nil || steps.Kind != yaml.SequenceNode || len(steps.Content) == 0 {
		return nil, fmt.Errorf("workflow job %q has no steps", jobID)
	}
	return steps, nil
}

func validatePortableWorkflowSteps(steps *yaml.Node, command string) error {
	matches := 0
	portableMatches := 0
	for _, step := range steps.Content {
		if !workflowStepUsesCommand(step, command) {
			continue
		}
		matches++
		if portableWorkflowStepShape(step) {
			portableMatches++
		}
	}
	if matches == 0 {
		return errors.New("workflow job does not contain the exact portable command")
	}
	if matches != 1 {
		return errors.New("workflow job contains the exact portable command more than once")
	}
	if portableMatches != 1 {
		return errors.New("workflow job contains the exact command only in a non-portable step shape")
	}
	return nil
}

func exactPortableCommandString(command string) bool {
	return command != "" && strings.TrimSpace(command) == command && !strings.ContainsAny(command, "\r\n\x00") && !strings.Contains(command, "${{")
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
		"name": true, "on": true, "permissions": true, "concurrency": true, "jobs": true,
	}, "workflow")
}

func validatePortableWorkflowJobKeys(job *yaml.Node) error {
	return validatePortableWorkflowKeys(job, map[string]bool{
		"name": true, "runs-on": true, "timeout-minutes": true, "permissions": true, "steps": true,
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

func workflowStepUsesCommand(step *yaml.Node, command string) bool {
	if step == nil || step.Kind != yaml.MappingNode {
		return false
	}
	run := yamlMappingValue(step, "run")
	return run != nil && run.Kind == yaml.ScalarNode && run.Tag == "!!str" && run.Value == command
}

func portableWorkflowStepShape(step *yaml.Node) bool {
	for i := 0; i+1 < len(step.Content); i += 2 {
		key := step.Content[i].Value
		if key != "name" && key != "run" {
			return false
		}
	}
	return true
}
