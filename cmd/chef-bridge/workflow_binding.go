package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	maxWorkflowBindingBlobBytes = 256 << 10
	maxWorkflowYAMLDepth        = 64
	maxWorkflowYAMLNodes        = 8192
)

var (
	errWorkflowCommandNotPortable        = errors.New("direct workflow command is not an exact portable single-line run step")
	errWorkflowCommandBindingUnverified  = errors.New("direct workflow command binding could not be verified")
	errRepositoryIdentityResolverMissing = errors.New("immutable repository identity resolver is missing")
)

// validateDirectWorkflowCommandBinding binds the selector command and all
// portable run steps to the exact workflow file content at the admitted
// immutable execution commit (the push head or verified pull_request merge
// commit). It deliberately supports only the portable subset Smart can
// execute exactly: pinned checkout materialization plus ordered, isolated
// shell run steps. Unsupported workflow semantics fail closed instead of being
// approximated.
func validateDirectWorkflowCommandBinding(ctx context.Context, resolver commitTreeResolver, event directTriggerEvent, trigger *directTrigger, workflow *workflowClassificationWorkflow) (*portableWorkflowExecutionBinding, error) {
	if resolver == nil {
		return nil, errTreeResolverMissing
	}
	owner, repo, err := splitGitHubRepo(event.Repo)
	if err != nil {
		return nil, err
	}
	if !domain.ValidImpactWorkflowPath(trigger.WorkflowPath) {
		return nil, errors.New("direct trigger workflow path is not a canonical workflow file path")
	}
	content, blobSHA, err := resolver.GetFileContent(ctx, owner, repo, trigger.WorkflowPath, event.executionHeadSHA())
	if err != nil {
		return nil, fmt.Errorf("%w: resolve exact workflow file content: %v", errWorkflowCommandBindingUnverified, err)
	}
	if gitBlobSHA1(content) != blobSHA {
		return nil, fmt.Errorf("%w: workflow blob content does not match returned blob identity %s", errWorkflowCommandBindingUnverified, blobSHA)
	}
	if blobSHA != workflow.BlobSHA {
		return nil, fmt.Errorf("workflow file blob %s does not match classification blob %s", blobSHA, workflow.BlobSHA)
	}
	root, err := parseWorkflowYAMLDocument(content)
	if err != nil {
		return nil, err
	}
	if err := validateDirectWorkflowJobIf(root, trigger.JobID, event); err != nil {
		return nil, err
	}
	fileResolver := func(path string) ([]byte, string, error) {
		return resolver.GetFileContent(ctx, owner, repo, path, event.executionHeadSHA())
	}
	binding, err := derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, blobSHA, trigger.JobID, trigger.Command, fileResolver, portableWorkflowSecondaryResolverForGitHub(ctx, resolver))
	if err != nil {
		return nil, err
	}
	if err := validateDirectWorkflowEventFilters(ctx, resolver, event, root, workflow); err != nil {
		return nil, err
	}
	concurrency, err := evaluatePortableWorkflowConcurrency(root, trigger.WorkflowPath, event)
	if err != nil {
		return nil, err
	}
	binding.Concurrency = concurrency
	return binding, nil
}

func validatePortableWorkflowCommand(content []byte, blobSHA, jobID, command string) error {
	_, err := derivePortableWorkflowExecutionCommand(content, blobSHA, jobID, command)
	return err
}

type portableWorkflowExecutionBinding struct {
	Command               string
	ExecutionTimeoutSec   *int64
	ToolchainRequirements []domain.ImpactToolchainRequirement
	CheckoutFetchDepth    int64
	SecondaryCheckouts    []domain.ImpactSecondaryCheckout
	Concurrency           *domain.ImpactWorkflowConcurrency
}

type portableWorkflowSecondaryResolver func(owner, repo, headSHA string) (repositoryID int64, visibility, treeSHA string, err error)

type repositoryIdentityResolver interface {
	GetRepositoryIdentity(ctx context.Context, owner, repo string) (int64, string, error)
}

func portableWorkflowSecondaryResolverForGitHub(ctx context.Context, resolver commitTreeResolver) portableWorkflowSecondaryResolver {
	return func(owner, repo, headSHA string) (int64, string, string, error) {
		identityResolver, ok := resolver.(repositoryIdentityResolver)
		if !ok {
			return 0, "", "", errors.New("resolver lacks immutable repository identity resolution")
		}
		repositoryID, visibility, err := identityResolver.GetRepositoryIdentity(ctx, owner, repo)
		if err != nil {
			return 0, "", "", err
		}
		treeSHA, err := resolver.GetCommitTree(ctx, owner, repo, headSHA)
		if err != nil {
			return 0, "", "", err
		}
		return repositoryID, visibility, treeSHA, nil
	}
}

func derivePortableWorkflowExecutionCommand(content []byte, blobSHA, jobID, command string) (string, error) {
	binding, err := derivePortableWorkflowExecutionBinding(content, blobSHA, jobID, command)
	if err != nil {
		return "", err
	}
	return binding.Command, nil
}

type portableWorkflowFileResolver func(path string) ([]byte, string, error)

func derivePortableWorkflowExecutionBinding(content []byte, blobSHA, jobID, command string) (*portableWorkflowExecutionBinding, error) {
	return derivePortableWorkflowExecutionBindingWithFileResolver(content, blobSHA, jobID, command, nil)
}

func derivePortableWorkflowExecutionBindingWithFileResolver(content []byte, blobSHA, jobID, command string, fileResolver portableWorkflowFileResolver) (*portableWorkflowExecutionBinding, error) {
	return derivePortableWorkflowExecutionBindingWithSecondaryResolver(content, blobSHA, jobID, command, fileResolver, nil)
}

func derivePortableWorkflowExecutionBindingWithSecondaryResolver(content []byte, blobSHA, jobID, command string, fileResolver portableWorkflowFileResolver, secondaryResolver portableWorkflowSecondaryResolver) (*portableWorkflowExecutionBinding, error) {
	if err := validateWorkflowBindingInputs(content, blobSHA, command); err != nil {
		return nil, err
	}
	_, steps, inheritedEnv, timeoutSec, err := parsePortableWorkflowJob(content, jobID)
	if err != nil {
		return nil, err
	}
	scripts, requirements, checkoutFetchDepth, secondaryCheckouts, err := portableWorkflowRunScripts(steps, command, inheritedEnv, fileResolver, secondaryResolver)
	if err != nil {
		return nil, err
	}
	return &portableWorkflowExecutionBinding{Command: portableWorkflowShellSequence(scripts), ExecutionTimeoutSec: timeoutSec, ToolchainRequirements: requirements, CheckoutFetchDepth: checkoutFetchDepth, SecondaryCheckouts: secondaryCheckouts}, nil
}

func parsePortableWorkflowJob(content []byte, jobID string) (*yaml.Node, *yaml.Node, map[string]string, *int64, error) {
	root, err := parseWorkflowYAMLDocument(content)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	workflowEnv, err := portableWorkflowEnvMapping(yamlMappingValue(root, "env"), "workflow")
	if err != nil {
		return nil, nil, nil, nil, err
	}
	steps, jobEnv, timeoutSec, err := portableWorkflowJobSteps(root, jobID)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	return root, steps, mergePortableWorkflowEnv(workflowEnv, jobEnv), timeoutSec, nil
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

func portableWorkflowJobSteps(root *yaml.Node, jobID string) (*yaml.Node, map[string]string, *int64, error) {
	if err := validatePortableWorkflowRootKeys(root); err != nil {
		return nil, nil, nil, err
	}
	jobs := yamlMappingValue(root, "jobs")
	if jobs == nil || jobs.Kind != yaml.MappingNode {
		return nil, nil, nil, errors.New("workflow jobs mapping is missing")
	}
	job := yamlMappingValue(jobs, jobID)
	if job == nil || job.Kind != yaml.MappingNode {
		return nil, nil, nil, fmt.Errorf("workflow job %q is missing", jobID)
	}
	if err := validatePortableWorkflowJobKeys(job); err != nil {
		return nil, nil, nil, fmt.Errorf("workflow job %q is not portable: %w", jobID, err)
	}
	if err := validatePortableWorkflowJobIfShape(job, jobID); err != nil {
		return nil, nil, nil, err
	}
	jobEnv, err := portableWorkflowEnvMapping(yamlMappingValue(job, "env"), fmt.Sprintf("workflow job %q", jobID))
	if err != nil {
		return nil, nil, nil, err
	}
	timeoutSec, err := portableWorkflowJobTimeoutSeconds(job, jobID)
	if err != nil {
		return nil, nil, nil, err
	}
	steps := yamlMappingValue(job, "steps")
	if steps == nil || steps.Kind != yaml.SequenceNode || len(steps.Content) == 0 {
		return nil, nil, nil, fmt.Errorf("workflow job %q has no steps", jobID)
	}
	return steps, jobEnv, timeoutSec, nil
}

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
		return nil, false, fmt.Errorf("workflow job %q if condition is unsupported for portable command binding: %v", jobID, err)
	}
	return node, true, nil
}

func validatePortableWorkflowJobIfShape(job *yaml.Node, jobID string) error {
	_, _, err := portableWorkflowJobIfExpression(job, jobID)
	return err
}

func validateDirectWorkflowJobIf(root *yaml.Node, jobID string, event directTriggerEvent) error {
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
		return fmt.Errorf("workflow job %q if condition cannot be evaluated exactly for source event %q: %v", jobID, event.Event, err)
	}
	if !admit {
		return fmt.Errorf("%w: workflow job %q does not run for this exact source event", errWorkflowJobIfSkipped, jobID)
	}
	return nil
}

func portableWorkflowJobTimeoutSeconds(job *yaml.Node, jobID string) (*int64, error) {
	timeout := yamlMappingValue(job, "timeout-minutes")
	if timeout == nil {
		return nil, nil
	}
	if timeout.Kind != yaml.ScalarNode || timeout.Tag != "!!int" {
		return nil, fmt.Errorf("workflow job %q timeout-minutes is not an exact integer", jobID)
	}
	minutes, err := strconv.ParseInt(timeout.Value, 10, 64)
	if err != nil || minutes <= 0 {
		return nil, fmt.Errorf("workflow job %q timeout-minutes is not a positive integer", jobID)
	}
	if minutes > math.MaxInt64/(60*int64(time.Second)) {
		return nil, fmt.Errorf("workflow job %q timeout-minutes exceeds the supported exact duration range", jobID)
	}
	seconds := minutes * 60
	return &seconds, nil
}
