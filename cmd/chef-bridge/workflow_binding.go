package main

import (
	"bytes"
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
	"golang.org/x/mod/modfile"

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

// evaluatePortableWorkflowConcurrency evaluates only the deterministic subset
// of GitHub workflow concurrency expressions Smart can prove from signed source
// event identity. Anything outside that subset fails closed instead of being
// approximated with repository-local state or runner environment variables.
func evaluatePortableWorkflowConcurrency(root *yaml.Node, workflowPath string, event directTriggerEvent) (*domain.ImpactWorkflowConcurrency, error) {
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

func evaluateWorkflowConcurrencyGroupTemplate(template, workflowName string, event directTriggerEvent) (string, error) {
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
		end := strings.Index(afterStart, "}}")
		if end < 0 {
			return "", errors.New("workflow concurrency group contains an unterminated expression")
		}
		expression := strings.TrimSpace(afterStart[:end])
		if expression == "" || strings.Contains(expression, "${{") || strings.Contains(expression, "}}") {
			return "", errors.New("workflow concurrency group contains a malformed expression")
		}
		value, err := evaluateWorkflowConcurrencyValueExpression(expression, workflowName, event)
		if err != nil {
			return "", err
		}
		out.WriteString(value)
		remaining = afterStart[end+2:]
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

func evaluateWorkflowConcurrencyValueExpression(expression, workflowName string, event directTriggerEvent) (string, error) {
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

func portableWorkflowGitHubRef(event directTriggerEvent) string {
	if event.Event == "pull_request" && event.PullNumber > 0 {
		return fmt.Sprintf("refs/pull/%d/merge", event.PullNumber)
	}
	return event.Ref
}

func portableWorkflowGitHubRefName(event directTriggerEvent) (string, error) {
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

func evaluateWorkflowConcurrencyCancel(node *yaml.Node, event directTriggerEvent) (bool, error) {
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

func evaluateWorkflowConcurrencyCancelExpression(value string, event directTriggerEvent) (bool, error) {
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

type portableWorkflowRunScript struct {
	script           string
	env              map[string]string
	workingDirectory string
	explicitBash     bool
}

func portableWorkflowRunScripts(steps *yaml.Node, command string, inheritedEnv map[string]string, fileResolver portableWorkflowFileResolver, secondaryResolver portableWorkflowSecondaryResolver) ([]portableWorkflowRunScript, []domain.ImpactToolchainRequirement, int64, []domain.ImpactSecondaryCheckout, error) {
	scripts, requirements, checkoutFetchDepth, secondaryCheckouts, err := derivePortableWorkflowRunScripts(steps, inheritedEnv, fileResolver, secondaryResolver)
	if err != nil {
		return nil, nil, 0, nil, err
	}
	matches := 0
	for _, script := range scripts {
		if script.script == command {
			matches++
		}
	}
	if matches == 0 {
		return nil, nil, 0, nil, errors.New("workflow job does not contain the exact portable selector command")
	}
	if matches != 1 {
		return nil, nil, 0, nil, errors.New("workflow job contains the exact portable selector command more than once")
	}
	return scripts, requirements, checkoutFetchDepth, secondaryCheckouts, nil
}

type portableWorkflowDerivation struct {
	checkoutSeen        bool
	checkoutFetchDepth  int64
	scripts             []portableWorkflowRunScript
	requirements        []domain.ImpactToolchainRequirement
	requirementSeen     map[string]bool
	pendingVersionFiles map[int]string
	pendingSecondary    []portableWorkflowPendingSecondaryCheckout
	secondaryPaths      map[string]bool
}

func newPortableWorkflowDerivation(stepCount int) *portableWorkflowDerivation {
	return &portableWorkflowDerivation{
		checkoutFetchDepth:  1,
		scripts:             make([]portableWorkflowRunScript, 0, stepCount),
		requirements:        make([]domain.ImpactToolchainRequirement, 0, 2),
		requirementSeen:     map[string]bool{},
		pendingVersionFiles: map[int]string{},
		pendingSecondary:    make([]portableWorkflowPendingSecondaryCheckout, 0, 1),
		secondaryPaths:      map[string]bool{},
	}
}

func (d *portableWorkflowDerivation) addStep(result portableWorkflowStepResult, index int) error {
	if result.checkout {
		return d.addPrimaryCheckout(result)
	}
	if result.secondaryCheckout != nil {
		return d.addSecondaryCheckout(result.secondaryCheckout, index)
	}
	if result.toolchain != nil {
		return d.addToolchain(result, index)
	}
	if !d.checkoutSeen {
		return fmt.Errorf("workflow run step %d precedes pinned checkout materialization", index)
	}
	d.scripts = append(d.scripts, result.script)
	return nil
}

func (d *portableWorkflowDerivation) addPrimaryCheckout(result portableWorkflowStepResult) error {
	if d.checkoutSeen {
		return errors.New("workflow job contains primary checkout materialization more than once")
	}
	d.checkoutSeen = true
	d.checkoutFetchDepth = result.checkoutFetchDepth
	return nil
}

func (d *portableWorkflowDerivation) addSecondaryCheckout(checkout *portableWorkflowPendingSecondaryCheckout, index int) error {
	if !d.checkoutSeen {
		return fmt.Errorf("workflow secondary checkout step %d precedes primary checkout materialization", index)
	}
	if len(d.scripts) != 0 {
		return fmt.Errorf("workflow secondary checkout step %d follows a run step", index)
	}
	if d.secondaryPaths[checkout.path] {
		return fmt.Errorf("workflow secondary checkout step %d duplicates checkout path %q", index, checkout.path)
	}
	d.secondaryPaths[checkout.path] = true
	d.pendingSecondary = append(d.pendingSecondary, *checkout)
	return nil
}

func (d *portableWorkflowDerivation) addToolchain(result portableWorkflowStepResult, index int) error {
	if !d.checkoutSeen {
		return fmt.Errorf("workflow toolchain setup step %d precedes pinned checkout materialization", index)
	}
	if len(d.scripts) != 0 {
		return fmt.Errorf("workflow toolchain setup step %d follows a run step", index)
	}
	if d.requirementSeen[result.toolchain.Toolchain] {
		return fmt.Errorf("workflow toolchain setup step %d repeats toolchain %q", index, result.toolchain.Toolchain)
	}
	d.requirementSeen[result.toolchain.Toolchain] = true
	requirementIndex := len(d.requirements)
	d.requirements = append(d.requirements, *result.toolchain)
	if result.toolchainVersionFile != "" {
		d.pendingVersionFiles[requirementIndex] = result.toolchainVersionFile
	}
	return nil
}

func derivePortableWorkflowRunScripts(steps *yaml.Node, inheritedEnv map[string]string, fileResolver portableWorkflowFileResolver, secondaryResolver portableWorkflowSecondaryResolver) ([]portableWorkflowRunScript, []domain.ImpactToolchainRequirement, int64, []domain.ImpactSecondaryCheckout, error) {
	derivation := newPortableWorkflowDerivation(len(steps.Content))
	fail := func(err error) ([]portableWorkflowRunScript, []domain.ImpactToolchainRequirement, int64, []domain.ImpactSecondaryCheckout, error) {
		return nil, nil, 0, nil, err
	}
	for index, step := range steps.Content {
		result, err := portableWorkflowStep(index, step, inheritedEnv)
		if err != nil {
			return fail(err)
		}
		if err := derivation.addStep(result, index); err != nil {
			return fail(err)
		}
	}
	if !derivation.checkoutSeen {
		return fail(errors.New("workflow job does not contain pinned checkout materialization"))
	}
	if err := resolvePortableWorkflowVersionFiles(derivation.requirements, derivation.pendingVersionFiles, fileResolver); err != nil {
		return fail(err)
	}
	secondaryCheckouts, err := resolvePortableWorkflowSecondaryCheckouts(derivation.pendingSecondary, secondaryResolver)
	if err != nil {
		return fail(err)
	}
	return derivation.scripts, derivation.requirements, derivation.checkoutFetchDepth, secondaryCheckouts, nil
}

func resolvePortableWorkflowVersionFiles(requirements []domain.ImpactToolchainRequirement, pending map[int]string, fileResolver portableWorkflowFileResolver) error {
	for requirementIndex, path := range pending {
		version, err := resolvePortableWorkflowGoVersionFile(path, fileResolver)
		if err != nil {
			return err
		}
		requirements[requirementIndex].VersionSpec = version
	}
	return nil
}

func resolvePortableWorkflowSecondaryCheckouts(pending []portableWorkflowPendingSecondaryCheckout, resolver portableWorkflowSecondaryResolver) ([]domain.ImpactSecondaryCheckout, error) {
	checkouts := make([]domain.ImpactSecondaryCheckout, 0, len(pending))
	for _, checkout := range pending {
		resolved, err := resolvePortableWorkflowSecondaryCheckout(checkout, resolver)
		if err != nil {
			return nil, err
		}
		checkouts = append(checkouts, resolved)
	}
	return checkouts, nil
}

func resolvePortableWorkflowSecondaryCheckout(pending portableWorkflowPendingSecondaryCheckout, resolver portableWorkflowSecondaryResolver) (domain.ImpactSecondaryCheckout, error) {
	if resolver == nil {
		return domain.ImpactSecondaryCheckout{}, fmt.Errorf("workflow secondary checkout repository %q lacks immutable repository resolution", pending.repository)
	}
	owner, repo, err := splitGitHubRepo(pending.repository)
	if err != nil {
		return domain.ImpactSecondaryCheckout{}, err
	}
	repositoryID, visibility, treeSHA, err := resolver(owner, repo, pending.ref)
	if err != nil {
		return domain.ImpactSecondaryCheckout{}, fmt.Errorf("%w: resolve exact secondary checkout repository %s commit %s: %v", errWorkflowCommandBindingUnverified, pending.repository, pending.ref, err)
	}
	if repositoryID <= 0 {
		return domain.ImpactSecondaryCheckout{}, fmt.Errorf("%w: secondary checkout repository %s did not resolve to a positive immutable repository id", errWorkflowCommandBindingUnverified, pending.repository)
	}
	if visibility != "public" {
		return domain.ImpactSecondaryCheckout{}, fmt.Errorf("workflow secondary checkout repository %q is not public credentialless checkout evidence", pending.repository)
	}
	if !validSHA1Hex(treeSHA) {
		return domain.ImpactSecondaryCheckout{}, fmt.Errorf("%w: secondary checkout repository %s commit %s did not resolve to an exact tree", errWorkflowCommandBindingUnverified, pending.repository, pending.ref)
	}
	return domain.ImpactSecondaryCheckout{Repository: pending.repository, RepositoryID: repositoryID, HeadSHA: pending.ref, TreeSHA: treeSHA, Path: pending.path, FetchDepth: pending.fetchDepth}, nil
}

func resolvePortableWorkflowGoVersionFile(path string, fileResolver portableWorkflowFileResolver) (string, error) {
	if fileResolver == nil {
		return "", fmt.Errorf("workflow go version file %q lacks immutable source-file resolution", path)
	}
	content, blobSHA, err := fileResolver(path)
	if err != nil {
		return "", fmt.Errorf("%w: resolve exact go version file %s: %v", errWorkflowCommandBindingUnverified, path, err)
	}
	if !validSHA1Hex(blobSHA) || gitBlobSHA1(content) != blobSHA {
		return "", fmt.Errorf("%w: go version file %s content does not match its exact blob identity", errWorkflowCommandBindingUnverified, path)
	}
	parsed, err := modfile.Parse(path, content, nil)
	if err != nil {
		return "", fmt.Errorf("workflow go version file %s is not parseable go.mod evidence: %v", path, err)
	}
	if parsed.Toolchain != nil {
		return "", fmt.Errorf("workflow go version file %s carries a mutable toolchain directive", path)
	}
	if parsed.Go == nil || !validExactPortableVersion(parsed.Go.Version) {
		return "", fmt.Errorf("workflow go version file %s does not declare exactly one exact major.minor.patch go directive", path)
	}
	return parsed.Go.Version, nil
}

func validExactPortableVersion(version string) bool {
	parts := strings.Split(version, ".")
	if len(parts) != 3 {
		return false
	}
	for _, part := range parts {
		if part == "" || len(part) > 4 {
			return false
		}
		value, err := strconv.ParseUint(part, 10, 16)
		if err != nil || strconv.FormatUint(value, 10) != part {
			return false
		}
	}
	return true
}

type portableWorkflowPendingSecondaryCheckout struct {
	repository string
	ref        string
	path       string
	fetchDepth int64
}

type portableWorkflowStepResult struct {
	script               portableWorkflowRunScript
	checkout             bool
	checkoutFetchDepth   int64
	secondaryCheckout    *portableWorkflowPendingSecondaryCheckout
	toolchain            *domain.ImpactToolchainRequirement
	toolchainVersionFile string
}

func portableWorkflowStep(index int, step *yaml.Node, inheritedEnv map[string]string) (portableWorkflowStepResult, error) {
	if step == nil || step.Kind != yaml.MappingNode {
		return portableWorkflowStepResult{}, fmt.Errorf("workflow step %d is not a mapping", index)
	}
	run := yamlMappingValue(step, "run")
	if run != nil {
		script, checkout, err := portableWorkflowRunStep(index, step, run, inheritedEnv)
		return portableWorkflowStepResult{script: script, checkout: checkout}, err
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
	explicitBash, err := portableWorkflowStepShell(step, index)
	if err != nil {
		return portableWorkflowRunScript{}, false, err
	}
	workingDirectory, err := portableWorkflowStepWorkingDirectory(step, index)
	if err != nil {
		return portableWorkflowRunScript{}, false, err
	}
	stepEnv, err := portableWorkflowEnvMapping(yamlMappingValue(step, "env"), fmt.Sprintf("workflow run step %d", index))
	if err != nil {
		return portableWorkflowRunScript{}, false, err
	}
	return portableWorkflowRunScript{script: run.Value, env: mergePortableWorkflowEnv(inheritedEnv, stepEnv), workingDirectory: workingDirectory, explicitBash: explicitBash}, false, nil
}

func portableWorkflowStepShell(step *yaml.Node, index int) (bool, error) {
	shell := yamlMappingValue(step, "shell")
	if shell == nil {
		return false, nil
	}
	if shell.Kind != yaml.ScalarNode || shell.Tag != "!!str" || shell.Value != "bash" {
		return false, fmt.Errorf("workflow run step %d shell is not the portable explicit bash shell", index)
	}
	return true, nil
}

func portableWorkflowStepWorkingDirectory(step *yaml.Node, index int) (string, error) {
	workingDirectory := yamlMappingValue(step, "working-directory")
	if workingDirectory == nil {
		return "", nil
	}
	if workingDirectory.Kind != yaml.ScalarNode || workingDirectory.Tag != "!!str" || !portableWorkflowWorkingDirectoryValue(workingDirectory.Value) {
		return "", fmt.Errorf("workflow run step %d working-directory is not an exact portable checkout-relative path", index)
	}
	return workingDirectory.Value, nil
}

func portableWorkflowWorkingDirectoryValue(value string) bool {
	if value == "" || strings.ContainsAny(value, "\x00\r\n") || strings.Contains(value, "${{") {
		return false
	}
	for _, segment := range strings.Split(value, "/") {
		if !portableWorkflowWorkingDirectorySegment(segment) {
			return false
		}
	}
	return true
}

func portableWorkflowWorkingDirectorySegment(segment string) bool {
	if segment == "" || segment == "." || segment == ".." {
		return false
	}
	for _, char := range segment {
		if !portableWorkflowWorkingDirectoryChar(char) {
			return false
		}
	}
	return true
}

func portableWorkflowWorkingDirectoryChar(char rune) bool {
	return (char >= 'A' && char <= 'Z') || (char >= 'a' && char <= 'z') || (char >= '0' && char <= '9') || char == '_' || char == '-' || char == '.'
}

func portableWorkflowUsesStep(index int, step *yaml.Node) (portableWorkflowStepResult, error) {
	uses := yamlMappingValue(step, "uses")
	if uses == nil {
		return portableWorkflowStepResult{}, fmt.Errorf("workflow step %d has neither run nor uses", index)
	}
	if uses.Kind != yaml.ScalarNode || uses.Tag != "!!str" {
		return portableWorkflowStepResult{}, fmt.Errorf("workflow uses step %d is not an exact action reference", index)
	}
	checkout, matched, err := portableWorkflowCheckoutStep(index, step, uses.Value)
	if matched || err != nil {
		if err != nil {
			return portableWorkflowStepResult{}, err
		}
		if checkout.secondary != nil {
			return portableWorkflowStepResult{secondaryCheckout: checkout.secondary}, nil
		}
		return portableWorkflowStepResult{checkout: true, checkoutFetchDepth: checkout.fetchDepth}, nil
	}
	if requirement, versionFile, toolchainMatched, err := portableWorkflowToolchainStep(index, step, uses.Value); toolchainMatched || err != nil {
		return portableWorkflowStepResult{toolchain: requirement, toolchainVersionFile: versionFile}, err
	}
	return portableWorkflowStepResult{}, fmt.Errorf("workflow uses step %d is not an exact pinned checkout or allowlisted toolchain setup step", index)
}

func portableWorkflowToolchainStep(index int, step *yaml.Node, uses string) (*domain.ImpactToolchainRequirement, string, bool, error) {
	if strings.HasPrefix(uses, "dtolnay/rust-toolchain@") {
		requirement, matched, err := portableWorkflowRustToolchainStep(index, step, uses)
		return requirement, "", matched, err
	}
	if strings.HasPrefix(uses, "actions/setup-go@") {
		return portableWorkflowGoToolchainStep(index, step, uses)
	}
	if strings.HasPrefix(uses, "astral-sh/setup-uv@") {
		return portableWorkflowUVToolchainStep(index, step, uses)
	}
	toolchain := ""
	inputName := ""
	for _, candidate := range []struct {
		name  string
		input string
	}{
		{name: domain.ToolchainNode, input: "node-version"},
		{name: domain.ToolchainPython, input: "python-version"},
	} {
		if strings.HasPrefix(uses, "actions/setup-"+candidate.name+"@") {
			toolchain = candidate.name
			inputName = candidate.input
			break
		}
	}
	if toolchain == "" {
		return nil, "", false, nil
	}
	sha := strings.TrimPrefix(uses, "actions/setup-"+toolchain+"@")
	if !validSHA1Hex(sha) {
		return nil, "", true, fmt.Errorf("workflow toolchain setup step %d is not pinned to a full commit SHA", index)
	}
	with, validShape := portableWorkflowToolchainStepShape(step, inputName)
	if !validShape {
		return nil, "", true, fmt.Errorf("workflow toolchain setup step %d has unsupported modifiers or inputs", index)
	}
	version := portableWorkflowToolchainVersion(with, inputName)
	if version == "" {
		return nil, "", true, fmt.Errorf("workflow toolchain setup step %d does not declare an exact numeric %s", index, inputName)
	}
	return &domain.ImpactToolchainRequirement{Toolchain: toolchain, VersionSpec: version, Action: uses}, "", true, nil
}

func portableWorkflowUVToolchainStep(index int, step *yaml.Node, uses string) (*domain.ImpactToolchainRequirement, string, bool, error) {
	sha := strings.TrimPrefix(uses, "astral-sh/setup-uv@")
	if !validSHA1Hex(sha) {
		return nil, "", true, fmt.Errorf("workflow uv toolchain step %d is not pinned to a full commit SHA", index)
	}
	with, validShape := portableWorkflowUVToolchainStepShape(step)
	if !validShape {
		return nil, "", true, fmt.Errorf("workflow uv toolchain step %d has unsupported modifiers or inputs", index)
	}
	version := portableWorkflowExactScalarValue(with, "version")
	if !validExactPortableVersion(version) {
		return nil, "", true, fmt.Errorf("workflow uv toolchain step %d does not declare an exact numeric major.minor.patch version", index)
	}
	return &domain.ImpactToolchainRequirement{Toolchain: domain.ToolchainUV, VersionSpec: version, Action: uses}, "", true, nil
}

func portableWorkflowUVToolchainStepShape(step *yaml.Node) (*yaml.Node, bool) {
	var with *yaml.Node
	for i := 0; i+1 < len(step.Content); i += 2 {
		key := step.Content[i].Value
		switch key {
		case "name", "uses":
		case "with":
			with = step.Content[i+1]
		default:
			return nil, false
		}
	}
	if with == nil || with.Kind != yaml.MappingNode || len(with.Content) != 4 {
		return nil, false
	}
	return with, portableWorkflowUVToolchainInputsExact(with)
}

func portableWorkflowUVToolchainInputsExact(with *yaml.Node) bool {
	versionInputs := 0
	cacheDisabled := false
	for i := 0; i+1 < len(with.Content); i += 2 {
		key := with.Content[i]
		value := with.Content[i+1]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!str" {
			return false
		}
		switch key.Value {
		case "version":
			versionInputs++
		case "enable-cache":
			if value.Kind != yaml.ScalarNode || value.Tag != "!!bool" || value.Value != "false" {
				return false
			}
			cacheDisabled = true
		default:
			return false
		}
	}
	return versionInputs == 1 && cacheDisabled
}

func portableWorkflowGoToolchainStep(index int, step *yaml.Node, uses string) (*domain.ImpactToolchainRequirement, string, bool, error) {
	sha := strings.TrimPrefix(uses, "actions/setup-go@")
	if !validSHA1Hex(sha) {
		return nil, "", true, fmt.Errorf("workflow go toolchain step %d is not pinned to a full commit SHA", index)
	}
	with, validShape := portableWorkflowGoToolchainStepShape(step)
	if !validShape {
		return nil, "", true, fmt.Errorf("workflow go toolchain step %d has unsupported modifiers or inputs", index)
	}
	version := portableWorkflowToolchainVersion(with, "go-version")
	versionFile := portableWorkflowExactScalarValue(with, "go-version-file")
	if (version == "") == (versionFile == "") {
		return nil, "", true, fmt.Errorf("workflow go toolchain step %d must declare exactly one exact go-version or go-version-file input", index)
	}
	requirement := &domain.ImpactToolchainRequirement{Toolchain: domain.ToolchainGo, Action: uses}
	if version != "" {
		if !validExactPortableVersion(version) {
			return nil, "", true, fmt.Errorf("workflow go toolchain step %d does not declare an exact numeric major.minor.patch go-version", index)
		}
		requirement.VersionSpec = version
		return requirement, "", true, nil
	}
	if versionFile != "go.mod" {
		return nil, "", true, fmt.Errorf("workflow go toolchain step %d go-version-file is not the supported exact root go.mod path", index)
	}
	return requirement, versionFile, true, nil
}

func portableWorkflowExactScalarValue(with *yaml.Node, inputName string) string {
	value := yamlMappingValue(with, inputName)
	if value == nil || value.Kind != yaml.ScalarNode || value.Tag != "!!str" || strings.Contains(value.Value, "${{") || strings.TrimSpace(value.Value) != value.Value {
		return ""
	}
	return value.Value
}

func portableWorkflowGoToolchainStepShape(step *yaml.Node) (*yaml.Node, bool) {
	var with *yaml.Node
	for i := 0; i+1 < len(step.Content); i += 2 {
		key := step.Content[i].Value
		switch key {
		case "name", "uses":
		case "with":
			with = step.Content[i+1]
		default:
			return nil, false
		}
	}
	if with == nil || with.Kind != yaml.MappingNode || len(with.Content) != 4 {
		return nil, false
	}
	return with, portableWorkflowGoToolchainInputsExact(with)
}

func portableWorkflowGoToolchainInputsExact(with *yaml.Node) bool {
	versionInputs := 0
	cacheDisabled := false
	for i := 0; i+1 < len(with.Content); i += 2 {
		key := with.Content[i]
		value := with.Content[i+1]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!str" {
			return false
		}
		switch key.Value {
		case "go-version", "go-version-file":
			versionInputs++
		case "cache":
			if value.Kind != yaml.ScalarNode || value.Tag != "!!bool" || value.Value != "false" {
				return false
			}
			cacheDisabled = true
		default:
			return false
		}
	}
	return versionInputs == 1 && cacheDisabled
}

func portableWorkflowRustToolchainStep(index int, step *yaml.Node, uses string) (*domain.ImpactToolchainRequirement, bool, error) {
	sha := strings.TrimPrefix(uses, "dtolnay/rust-toolchain@")
	if !validSHA1Hex(sha) {
		return nil, true, fmt.Errorf("workflow rust toolchain step %d is not pinned to a full commit SHA", index)
	}
	with, validShape := portableWorkflowRustToolchainStepShape(step)
	if !validShape {
		return nil, true, fmt.Errorf("workflow rust toolchain step %d has unsupported modifiers or inputs", index)
	}
	version := portableWorkflowToolchainVersion(with, "toolchain")
	if version == "" || len(strings.Split(version, ".")) != 3 {
		return nil, true, fmt.Errorf("workflow rust toolchain step %d does not declare an exact numeric major.minor.patch toolchain", index)
	}
	components, validComponents := portableWorkflowRustComponents(yamlMappingValue(with, "components"))
	if !validComponents {
		return nil, true, fmt.Errorf("workflow rust toolchain step %d declares unsupported components", index)
	}
	return &domain.ImpactToolchainRequirement{Toolchain: domain.ToolchainRust, VersionSpec: version, Action: uses, Components: components}, true, nil
}

func portableWorkflowRustToolchainStepShape(step *yaml.Node) (*yaml.Node, bool) {
	var with *yaml.Node
	for i := 0; i+1 < len(step.Content); i += 2 {
		key := step.Content[i].Value
		switch key {
		case "name", "uses":
		case "with":
			with = step.Content[i+1]
		default:
			return nil, false
		}
	}
	if with == nil || with.Kind != yaml.MappingNode || (len(with.Content) != 2 && len(with.Content) != 4) {
		return nil, false
	}
	hasToolchain := false
	for i := 0; i+1 < len(with.Content); i += 2 {
		key := with.Content[i]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!str" {
			return nil, false
		}
		switch key.Value {
		case "toolchain":
			hasToolchain = true
		case "components":
		default:
			return nil, false
		}
	}
	return with, hasToolchain
}

func portableWorkflowRustComponents(value *yaml.Node) ([]string, bool) {
	if value == nil {
		return nil, true
	}
	if value.Kind != yaml.ScalarNode || value.Tag != "!!str" || strings.Contains(value.Value, "${{") || strings.TrimSpace(value.Value) != value.Value {
		return nil, false
	}
	seen := map[string]bool{}
	components := []string{}
	for _, raw := range strings.Split(value.Value, ",") {
		component := strings.TrimSpace(raw)
		if component == "" {
			return nil, false
		}
		if component != domain.ToolchainComponentClippy && component != domain.ToolchainComponentRustfmt {
			return nil, false
		}
		if seen[component] {
			return nil, false
		}
		seen[component] = true
		components = append(components, component)
	}
	sort.Strings(components)
	return components, true
}

func portableWorkflowToolchainStepShape(step *yaml.Node, inputName string) (*yaml.Node, bool) {
	var with *yaml.Node
	for i := 0; i+1 < len(step.Content); i += 2 {
		key := step.Content[i].Value
		switch key {
		case "name", "uses":
		case "with":
			with = step.Content[i+1]
		default:
			return nil, false
		}
	}
	if with == nil || with.Kind != yaml.MappingNode || len(with.Content) != 2 {
		return nil, false
	}
	for i := 0; i+1 < len(with.Content); i += 2 {
		key := with.Content[i]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!str" || key.Value != inputName {
			return nil, false
		}
	}
	return with, true
}

func portableWorkflowToolchainVersion(with *yaml.Node, inputName string) string {
	value := yamlMappingValue(with, inputName)
	if value == nil || value.Kind != yaml.ScalarNode || strings.Contains(value.Value, "${{") || strings.TrimSpace(value.Value) != value.Value {
		return ""
	}
	if value.Tag != "!!str" && value.Tag != "!!int" && value.Tag != "!!float" {
		return ""
	}
	if !portableWorkflowToolchainVersionSpec(value.Value) {
		return ""
	}
	return value.Value
}

func portableWorkflowToolchainVersionSpec(value string) bool {
	parts := strings.Split(value, ".")
	if len(parts) < 1 || len(parts) > 3 {
		return false
	}
	for _, part := range parts {
		if part == "" || len(part) > 4 {
			return false
		}
		for _, char := range part {
			if char < '0' || char > '9' {
				return false
			}
		}
		numeric, err := strconv.ParseUint(part, 10, 16)
		if err != nil || strconv.FormatUint(numeric, 10) != part {
			return false
		}
	}
	return true
}

func portableWorkflowShellSequence(scripts []portableWorkflowRunScript) string {
	var out strings.Builder
	out.WriteString("set -e\n")
	for _, script := range scripts {
		out.WriteString("smart_step_file=$(mktemp \"${TMPDIR:-/tmp}/smart-workflow-step.XXXXXX\") || exit 1\n")
		out.WriteString("printf '%s' ")
		out.WriteString(portableShellQuote(script.script))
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

func writePortableWorkflowEnvPrefix(out *strings.Builder, script portableWorkflowRunScript) {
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
		"name": true, "if": true, "runs-on": true, "timeout-minutes": true, "env": true, "permissions": true, "steps": true,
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

type portableWorkflowCheckoutEvidence struct {
	fetchDepth int64
	secondary  *portableWorkflowPendingSecondaryCheckout
}

func portableWorkflowCheckoutStep(index int, step *yaml.Node, uses string) (*portableWorkflowCheckoutEvidence, bool, error) {
	if !strings.HasPrefix(uses, "actions/checkout@") {
		return nil, false, nil
	}
	sha := strings.TrimPrefix(uses, "actions/checkout@")
	if !validSHA1Hex(sha) {
		return nil, true, fmt.Errorf("workflow checkout step %d is not pinned to a full commit SHA", index)
	}
	checkout, validShape := portableWorkflowCheckoutStepShape(step)
	if !validShape {
		return nil, true, fmt.Errorf("workflow checkout step %d has unsupported modifiers or inputs", index)
	}
	return checkout, true, nil
}

func portableWorkflowCheckoutStepShape(step *yaml.Node) (*portableWorkflowCheckoutEvidence, bool) {
	var checkout *portableWorkflowCheckoutEvidence
	for i := 0; i+1 < len(step.Content); i += 2 {
		key := step.Content[i].Value
		switch key {
		case "name", "uses":
		case "with":
			parsed, valid := portableWorkflowCheckoutWith(step.Content[i+1])
			if !valid {
				return nil, false
			}
			checkout = parsed
		default:
			return nil, false
		}
	}
	return checkout, checkout != nil
}

type portableWorkflowCheckoutInputs struct {
	fetchDepth          int64
	credentialsDisabled bool
	repository          string
	ref                 string
	path                string
}

func portableWorkflowCheckoutWith(with *yaml.Node) (*portableWorkflowCheckoutEvidence, bool) {
	if with == nil || with.Kind != yaml.MappingNode || len(with.Content) == 0 {
		return nil, false
	}
	inputs := portableWorkflowCheckoutInputs{fetchDepth: 1}
	for i := 0; i+1 < len(with.Content); i += 2 {
		if !inputs.set(with, with.Content[i], with.Content[i+1]) {
			return nil, false
		}
	}
	if !inputs.credentialsDisabled {
		return nil, false
	}
	return inputs.evidence()
}

func (inputs *portableWorkflowCheckoutInputs) set(with, key, value *yaml.Node) bool {
	switch key.Value {
	case "persist-credentials":
		if value.Kind != yaml.ScalarNode || value.Tag != "!!bool" || value.Value != "false" {
			return false
		}
		inputs.credentialsDisabled = true
	case "fetch-depth":
		depth, valid := portableWorkflowCheckoutFetchDepth(value)
		if !valid {
			return false
		}
		inputs.fetchDepth = depth
	case "repository", "ref", "path":
		scalar := portableWorkflowExactScalarValue(with, key.Value)
		if scalar == "" {
			return false
		}
		inputs.setSecondaryInput(key.Value, scalar)
	default:
		return false
	}
	return true
}

func (inputs *portableWorkflowCheckoutInputs) setSecondaryInput(key, value string) {
	switch key {
	case "repository":
		inputs.repository = value
	case "ref":
		inputs.ref = value
	case "path":
		inputs.path = value
	}
}

func (inputs portableWorkflowCheckoutInputs) evidence() (*portableWorkflowCheckoutEvidence, bool) {
	checkout := &portableWorkflowCheckoutEvidence{fetchDepth: inputs.fetchDepth}
	secondaryInputs := 0
	for _, value := range []string{inputs.repository, inputs.ref, inputs.path} {
		if value != "" {
			secondaryInputs++
		}
	}
	if secondaryInputs == 0 {
		return checkout, true
	}
	if secondaryInputs != 3 {
		return nil, false
	}
	if _, _, err := splitGitHubRepo(inputs.repository); err != nil {
		return nil, false
	}
	if !validSHA1Hex(inputs.ref) || !domain.ValidSecondaryCheckoutPath(inputs.path) {
		return nil, false
	}
	checkout.secondary = &portableWorkflowPendingSecondaryCheckout{repository: inputs.repository, ref: inputs.ref, path: inputs.path, fetchDepth: inputs.fetchDepth}
	return checkout, true
}

func portableWorkflowCheckoutFetchDepth(value *yaml.Node) (int64, bool) {
	if value.Kind != yaml.ScalarNode || (value.Tag != "!!int" && value.Tag != "!!str") || strings.TrimSpace(value.Value) != value.Value || strings.Contains(value.Value, "${{") {
		return 0, false
	}
	if value.Value == "" {
		return 0, false
	}
	for _, char := range value.Value {
		if char < '0' || char > '9' {
			return 0, false
		}
	}
	depth, err := strconv.ParseInt(value.Value, 10, 64)
	if err != nil {
		return 0, false
	}
	return depth, true
}
