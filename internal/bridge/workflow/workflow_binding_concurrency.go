package workflow

import (
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func portableWorkflowJobIfExpression(job *yaml.Node, jobID string) (*workflowIfNode, bool, error) {
	ifValue := yamlMappingValue(job, "if")
	if ifValue == nil {
		return nil, false, nil
	}
	if ifValue.Kind != yaml.ScalarNode || ifValue.Tag != "!!str" || strings.TrimSpace(ifValue.Value) != ifValue.Value {
		return nil, false, fmt.Errorf("workflow job %q if condition is not an exact scalar string", jobID)
	}
	expression := ifValue.Value
	if strings.HasPrefix(expression, "${{") && strings.HasSuffix(expression, "}}") {
		expression = strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(expression, "${{"), "}}"))
		if expression == "" || strings.Contains(expression, "${{") || strings.Contains(expression, "}}") {
			return nil, false, fmt.Errorf("workflow job %q if condition is not an exact deterministic expression", jobID)
		}
	}
	node, err := parseWorkflowIfExpression(expression)
	if err != nil {
		return nil, false, fmt.Errorf("workflow job %q if condition is unsupported for portable command binding: %w", jobID, err)
	}
	return node, true, nil
}

func validatePortableWorkflowJobIfShape(job *yaml.Node, jobID string) error {
	_, _, err := portableWorkflowJobIfExpression(job, jobID)
	return err
}

func ValidateDirectWorkflowJobIf(root *yaml.Node, jobID string, event policy.DirectTriggerEvent) error {
	jobs := yamlMappingValue(root, "jobs")
	job := yamlMappingValue(jobs, jobID)
	expression, present, err := portableWorkflowJobIfExpression(job, jobID)
	if err != nil {
		return err
	}
	if !present {
		return nil
	}
	admit, err := evaluateWorkflowIfExpression(expression, event)
	if err != nil {
		if errors.Is(err, errWorkflowIfContextDeferred) {
			return nil
		}
		return fmt.Errorf("workflow job %q if condition cannot be evaluated exactly for source event %q: %w", jobID, event.Event, err)
	}
	if !admit {
		return fmt.Errorf("%w: workflow job %q does not run for this exact source event", ErrWorkflowJobIfSkipped, jobID)
	}
	return nil
}

// evaluatePortableWorkflowConcurrency evaluates only the deterministic subset
// of GitHub workflow concurrency expressions Smart can prove from signed source
// event identity. Anything outside that subset fails closed instead of being
// approximated with repository-local state or runner environment variables.
func evaluatePortableWorkflowConcurrency(root *yaml.Node, workflowPath string, event policy.DirectTriggerEvent) (*domain.ImpactWorkflowConcurrency, error) {
	node := yamlMappingValue(root, "concurrency")
	if node == nil {
		return nil, nil
	}
	groupNode, cancelNode, err := portableWorkflowConcurrencyNodes(node)
	if err != nil {
		return nil, err
	}
	workflowName, err := portableWorkflowName(root, workflowPath)
	if err != nil {
		return nil, err
	}
	group, err := evaluateWorkflowConcurrencyGroupTemplate(groupNode.Value, workflowName, event)
	if err != nil {
		return nil, err
	}
	cancelInProgress := false
	if cancelNode != nil {
		cancelInProgress, err = evaluateWorkflowConcurrencyCancel(cancelNode, event)
		if err != nil {
			return nil, err
		}
	}
	return &domain.ImpactWorkflowConcurrency{Group: group, CancelInProgress: cancelInProgress}, nil
}

func portableWorkflowConcurrencyNodes(node *yaml.Node) (groupNode, cancelNode *yaml.Node, err error) {
	switch node.Kind {
	case yaml.ScalarNode:
		groupNode = node
	case yaml.MappingNode:
		for i := 0; i+1 < len(node.Content); i += 2 {
			switch node.Content[i].Value {
			case "group":
				groupNode = node.Content[i+1]
			case "cancel-in-progress":
				cancelNode = node.Content[i+1]
			default:
				return nil, nil, fmt.Errorf("workflow concurrency key %q is unsupported for portable command binding", node.Content[i].Value)
			}
		}
	default:
		return nil, nil, errors.New("workflow concurrency is not an exact scalar or mapping")
	}
	if groupNode == nil || groupNode.Kind != yaml.ScalarNode || groupNode.Tag != "!!str" {
		return nil, nil, errors.New("workflow concurrency group is missing or is not an exact scalar string")
	}
	return groupNode, cancelNode, nil
}

func portableWorkflowName(root *yaml.Node, workflowPath string) (string, error) {
	name := yamlMappingValue(root, "name")
	if name == nil {
		return workflowPath, nil
	}
	if name.Kind != yaml.ScalarNode || name.Tag != "!!str" || name.Value == "" {
		return "", errors.New("workflow name is not an exact non-empty scalar string")
	}
	return name.Value, nil
}

func evaluateWorkflowConcurrencyGroupTemplate(template, workflowName string, event policy.DirectTriggerEvent) (string, error) {
	if template == "" || strings.ContainsRune(template, '\x00') {
		return "", errors.New("workflow concurrency group is empty or contains NUL")
	}
	var out strings.Builder
	remaining := template
	for {
		start := strings.Index(remaining, "${{")
		if start < 0 {
			out.WriteString(remaining)
			break
		}
		out.WriteString(remaining[:start])
		afterStart := remaining[start+3:]
		before, after, ok := strings.Cut(afterStart, "}}")
		if !ok {
			return "", errors.New("workflow concurrency group contains an unterminated expression")
		}
		expression := strings.TrimSpace(before)
		if expression == "" || strings.Contains(expression, "${{") || strings.Contains(expression, "}}") {
			return "", errors.New("workflow concurrency group contains a malformed expression")
		}
		value, err := evaluateWorkflowConcurrencyValueExpression(expression, workflowName, event)
		if err != nil {
			return "", err
		}
		out.WriteString(value)
		remaining = after
	}
	group := out.String()
	if !validPortableWorkflowConcurrencyGroup(group) {
		return "", errors.New("workflow concurrency group does not evaluate to exact printable ASCII bounded text")
	}
	return group, nil
}

func validPortableWorkflowConcurrencyGroup(group string) bool {
	if group == "" || len(group) > 256 || strings.TrimSpace(group) != group {
		return false
	}
	for _, r := range group {
		if r < 0x20 || r > 0x7e {
			return false
		}
	}
	return true
}

func evaluateWorkflowConcurrencyValueExpression(expression, workflowName string, event policy.DirectTriggerEvent) (string, error) {
	switch expression {
	case "github.workflow":
		return workflowName, nil
	case "github.ref":
		return portableWorkflowGitHubRef(event), nil
	case "github.ref_name":
		return portableWorkflowGitHubRefName(event)
	case "github.event_name":
		return event.Event, nil
	case "github.event.pull_request.number":
		if event.Event != "pull_request" || event.PullNumber < 1 {
			return "", errors.New("workflow concurrency pull_request number expression cannot be evaluated for this source event")
		}
		return strconv.Itoa(event.PullNumber), nil
	case "github.event.pull_request.number || github.ref":
		if event.Event == "pull_request" && event.PullNumber > 0 {
			return strconv.Itoa(event.PullNumber), nil
		}
		return portableWorkflowGitHubRef(event), nil
	default:
		return "", fmt.Errorf("workflow concurrency expression %q is unsupported for deterministic source-event evaluation", expression)
	}
}

func portableWorkflowGitHubRef(event policy.DirectTriggerEvent) string {
	if event.Event == "pull_request" && event.PullNumber > 0 {
		return fmt.Sprintf("refs/pull/%d/merge", event.PullNumber)
	}
	return event.Ref
}

func portableWorkflowGitHubRefName(event policy.DirectTriggerEvent) (string, error) {
	if event.Event == "pull_request" && event.PullNumber > 0 {
		return fmt.Sprintf("%d/merge", event.PullNumber), nil
	}
	if strings.HasPrefix(event.Ref, "refs/heads/") || strings.HasPrefix(event.Ref, "refs/tags/") {
		parts := strings.SplitN(event.Ref, "/", 3)
		if len(parts) == 3 && parts[2] != "" {
			return parts[2], nil
		}
	}
	return "", errors.New("workflow concurrency github.ref_name cannot be evaluated exactly for this source ref")
}

func evaluateWorkflowConcurrencyCancel(node *yaml.Node, event policy.DirectTriggerEvent) (bool, error) {
	if node.Kind != yaml.ScalarNode {
		return false, errors.New("workflow concurrency cancel-in-progress is not an exact scalar")
	}
	switch node.Tag {
	case "!!bool":
		return portableWorkflowConcurrencyCancelBool(node.Value)
	case "!!str":
		return evaluateWorkflowConcurrencyCancelExpression(node.Value, event)
	default:
		return false, errors.New("workflow concurrency cancel-in-progress is not an exact boolean or deterministic expression")
	}
}

func portableWorkflowConcurrencyCancelBool(value string) (bool, error) {
	switch value {
	case "true":
		return true, nil
	case "false":
		return false, nil
	default:
		return false, fmt.Errorf("workflow concurrency cancel-in-progress boolean %q is unsupported", value)
	}
}

func evaluateWorkflowConcurrencyCancelExpression(value string, event policy.DirectTriggerEvent) (bool, error) {
	expression := strings.TrimSpace(value)
	if strings.HasPrefix(expression, "${{") && strings.HasSuffix(expression, "}}") {
		expression = strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(expression, "${{"), "}}"))
		if expression == "" || strings.Contains(expression, "${{") || strings.Contains(expression, "}}") {
			return false, errors.New("workflow concurrency cancel-in-progress is a malformed expression")
		}
	}
	switch expression {
	case "true":
		return true, nil
	case "false":
		return false, nil
	case "github.event_name == 'pull_request'":
		return event.Event == "pull_request", nil
	case "github.event_name != 'pull_request'":
		return event.Event != "pull_request", nil
	default:
		return false, fmt.Errorf("workflow concurrency cancel-in-progress expression %q is unsupported for deterministic source-event evaluation", expression)
	}
}
