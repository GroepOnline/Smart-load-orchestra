package workflow

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"go.yaml.in/yaml/v3"
	"golang.org/x/mod/modfile"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	wfcache "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow/cache"
	wfoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow/outputs"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow/services"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	maxWorkflowBindingBlobBytes = 256 << 10
	maxWorkflowYAMLDepth        = 64
	maxWorkflowYAMLNodes        = 8192
)

var (
	errWorkflowCommandNotPortable        = errors.New("direct workflow command is not an exact portable single-line run step")
	ErrWorkflowCommandBindingUnverified  = errors.New("direct workflow command binding could not be verified")
	ErrRepositoryIdentityResolverMissing = errors.New("immutable repository identity resolver is missing")
)

// ValidateDirectWorkflowCommandBinding binds selector command and portable run steps.
func ValidateDirectWorkflowCommandBinding(ctx context.Context, resolver policy.CommitTreeResolver, event policy.DirectTriggerEvent, trigger *policy.DirectTrigger, workflow *WorkflowClassificationWorkflow, approvedServices ...map[string]domain.ServiceTemplate) (*PortableWorkflowExecutionBinding, error) {
	if resolver == nil {
		return nil, policy.ErrTreeResolverMissing
	}
	owner, repo, err := policy.SplitGitHubRepo(event.Repo)
	if err != nil {
		return nil, err
	}
	if !domain.ValidImpactWorkflowPath(trigger.WorkflowPath) {
		return nil, errors.New("direct trigger workflow path is not a canonical workflow file path")
	}
	content, blobSHA, err := resolver.GetFileContent(ctx, owner, repo, trigger.WorkflowPath, event.ExecutionHeadSHA())
	if err != nil {
		return nil, fmt.Errorf("%w: resolve exact workflow file content: %w", ErrWorkflowCommandBindingUnverified, err)
	}
	if gitBlobSHA1(content) != blobSHA {
		return nil, fmt.Errorf("%w: workflow blob content does not match returned blob identity %s", ErrWorkflowCommandBindingUnverified, blobSHA)
	}
	if blobSHA != workflow.BlobSHA {
		return nil, fmt.Errorf("workflow file blob %s does not match classification blob %s", blobSHA, workflow.BlobSHA)
	}
	root, err := ParseWorkflowYAMLDocument(content)
	if err != nil {
		return nil, err
	}
	if err := ValidateDirectWorkflowJobIf(root, trigger.JobID, event); err != nil {
		return nil, err
	}
	fileRes := func(path string) ([]byte, string, error) {
		return resolver.GetFileContent(ctx, owner, repo, path, event.ExecutionHeadSHA())
	}
	secRes := PortableWorkflowSecondaryResolverForGitHub(ctx, resolver)
	var binding *PortableWorkflowExecutionBinding
	if len(approvedServices) > 0 {
		binding, err = derivePortableWorkflowExecutionBindingWithServices(content, blobSHA, trigger.JobID, trigger.Command, fileRes, secRes, approvedServices[0])
	} else {
		binding, err = derivePortableWorkflowExecutionBinding(content, blobSHA, trigger.JobID, trigger.Command, fileRes, secRes, nil, true)
	}
	if err != nil {
		return nil, err
	} else if err := validateDirectWorkflowEventFilters(ctx, resolver, event, root, workflow); err != nil {
		return nil, err
	} else if binding.Concurrency, err = evaluatePortableWorkflowConcurrency(root, trigger.WorkflowPath, event); err != nil {
		return nil, err
	}
	return binding, nil
}

type PortableWorkflowExecutionBinding struct {
	Command                 string
	ExecutionTimeoutSec     *int64
	ToolchainRequirements   []domain.ImpactToolchainRequirement
	CheckoutFetchDepth      int64
	SecondaryCheckouts      []domain.ImpactSecondaryCheckout
	Concurrency             *domain.ImpactWorkflowConcurrency
	Strategy                *PortableWorkflowStrategy
	Needs                   []string
	ServiceRefs             []string
	Outputs                 map[string]string
	OutputInputsByNeed      map[string][]domain.OutputInput
	ArtifactPaths           []string
	ArtifactUploads         []PortableWorkflowArtifactUpload
	ArtifactInputs          []domain.ArtifactInput
	ArtifactDownloads       []PortableWorkflowArtifactDownload
	MappedArtifactStepCount int64
	CacheEntries            []domain.ImpactCacheEntry
	Services                []domain.ServiceContainer
}

type PortableWorkflowSecondaryResolver func(owner, repo, headSHA string) (repositoryID int64, visibility, treeSHA string, err error)

type RepositoryIdentityResolver interface {
	GetRepositoryIdentity(ctx context.Context, owner, repo string) (int64, string, error)
}

func PortableWorkflowSecondaryResolverForGitHub(ctx context.Context, resolver policy.CommitTreeResolver) PortableWorkflowSecondaryResolver {
	return func(owner, repo, headSHA string) (int64, string, string, error) {
		identityResolver, ok := resolver.(RepositoryIdentityResolver)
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

type portableWorkflowFileResolver func(path string) ([]byte, string, error)

// BuildWorkflowDependsOn translates workflow job needs and output bindings.
var BuildWorkflowDependsOn = wfoutputs.BuildDependsOn

func derivePortableWorkflowExecutionBindingWithServices(content []byte, blobSHA, jobID, command string, fileResolver portableWorkflowFileResolver, secondaryResolver PortableWorkflowSecondaryResolver, approvedServices map[string]domain.ServiceTemplate) (*PortableWorkflowExecutionBinding, error) {
	return derivePortableWorkflowExecutionBinding(content, blobSHA, jobID, command, fileResolver, secondaryResolver, approvedServices, false)
}

func derivePortableWorkflowExecutionBinding(content []byte, blobSHA, jobID, command string, fileResolver portableWorkflowFileResolver, secondaryResolver PortableWorkflowSecondaryResolver, approvedServices map[string]domain.ServiceTemplate, allowInline bool) (*PortableWorkflowExecutionBinding, error) {
	if err := validateWorkflowBindingInputs(content, blobSHA, command); err != nil {
		return nil, err
	}
	root, steps, inheritedEnv, timeoutSec, strategy, needs, jobOutputs, jobOutputInputs, err := parsePortableWorkflowJob(content, jobID)
	if err != nil {
		return nil, err
	}
	serviceRefs, inlineServices, err := services.ParseWorkflowServices(root, jobID, approvedServices, allowInline, portableWorkflowEnvMapping)
	if err != nil {
		return nil, err
	}
	derivation, err := portableWorkflowRunScripts(steps, command, inheritedEnv, wfoutputs.AllowedNeedsSet(needs), fileResolver, secondaryResolver)
	if err != nil {
		return nil, err
	}
	return &PortableWorkflowExecutionBinding{
		Command: PortableWorkflowShellSequence(derivation.scripts), ExecutionTimeoutSec: timeoutSec,
		ToolchainRequirements: derivation.requirements, CheckoutFetchDepth: derivation.checkoutFetchDepth,
		SecondaryCheckouts: derivation.secondaryCheckouts, Strategy: strategy, Needs: needs, ServiceRefs: serviceRefs,
		Outputs: jobOutputs, OutputInputsByNeed: wfoutputs.MergeByNeed(jobOutputInputs, derivation.outputInputsByNeed),
		ArtifactPaths: derivation.artifactPaths, ArtifactUploads: derivation.artifactUploads,
		ArtifactInputs: derivation.artifactInputs, ArtifactDownloads: derivation.artifactDownloads,
		MappedArtifactStepCount: derivation.mappedArtifactSteps, CacheEntries: derivation.cacheEntries, Services: inlineServices,
	}, nil
}

func parsePortableWorkflowJob(content []byte, jobID string) (*yaml.Node, *yaml.Node, map[string]string, *int64, *PortableWorkflowStrategy, []string, map[string]string, map[string][]domain.OutputInput, error) {
	root, err := ParseWorkflowYAMLDocument(content)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, nil, nil, err
	}
	workflowEnv, err := portableWorkflowEnvMapping(yamlMappingValue(root, "env"), "workflow")
	if err != nil {
		return nil, nil, nil, nil, nil, nil, nil, nil, err
	}
	strategy, needs, err := parsePortableWorkflowJobStrategyAndNeeds(root, jobID)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, nil, nil, err
	}
	steps, jobEnv, timeoutSec, jobOutputInputs, err := portableWorkflowJobSteps(root, jobID, wfoutputs.AllowedNeedsSet(needs))
	if err != nil {
		return nil, nil, nil, nil, nil, nil, nil, nil, err
	}
	jobOutputs, err := wfoutputs.ParseJobOutputs(root, jobID)
	if err != nil {
		return nil, nil, nil, nil, nil, nil, nil, nil, err
	}
	return root, steps, mergePortableWorkflowEnv(workflowEnv, jobEnv), timeoutSec, strategy, needs, jobOutputs, jobOutputInputs, nil
}

func validateWorkflowBindingInputs(content []byte, blobSHA, command string) error {
	if len(content) == 0 || len(content) > maxWorkflowBindingBlobBytes {
		return errors.New("workflow blob content is empty or exceeds the bounded workflow size")
	}
	if !validSHA1Hex(blobSHA) || gitBlobSHA1(content) != blobSHA {
		return errors.New("workflow blob content does not match its exact blob identity")
	}
	if _, err := wfoutputs.ExtractRunNeeds(command, nil); err != nil {
		return fmt.Errorf("%w: %w", errWorkflowCommandNotPortable, err)
	}
	if !exactPortableCommandString(command) {
		return errWorkflowCommandNotPortable
	}
	return nil
}

func portableWorkflowJobSteps(root *yaml.Node, jobID string, allowedNeeds map[string]bool) (*yaml.Node, map[string]string, *int64, map[string][]domain.OutputInput, error) {
	if err := validatePortableWorkflowRootKeys(root); err != nil {
		return nil, nil, nil, nil, err
	}
	jobs := yamlMappingValue(root, "jobs")
	if jobs == nil || jobs.Kind != yaml.MappingNode {
		return nil, nil, nil, nil, errors.New("workflow jobs mapping is missing")
	}
	job := yamlMappingValue(jobs, jobID)
	if job == nil || job.Kind != yaml.MappingNode {
		return nil, nil, nil, nil, fmt.Errorf("workflow job %q is missing", jobID)
	}
	if err := validatePortableWorkflowJobKeys(job); err != nil {
		return nil, nil, nil, nil, fmt.Errorf("workflow job %q is not portable: %w", jobID, err)
	}
	if err := validatePortableWorkflowJobIfShape(job, jobID); err != nil {
		return nil, nil, nil, nil, err
	}
	jobEnv, outputInputs, err := wfoutputs.ParseEnvWithNeeds(yamlMappingValue(job, "env"), fmt.Sprintf("workflow job %q", jobID), allowedNeeds, portableWorkflowEnvName)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	timeoutSec, err := portableWorkflowJobTimeoutSeconds(job, jobID)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	steps := yamlMappingValue(job, "steps")
	if steps == nil || steps.Kind != yaml.SequenceNode || len(steps.Content) == 0 {
		return nil, nil, nil, nil, fmt.Errorf("workflow job %q has no steps", jobID)
	}
	return steps, jobEnv, timeoutSec, outputInputs, nil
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
	if err != nil || minutes <= 0 || minutes > math.MaxInt64/(60*int64(time.Second)) {
		return nil, fmt.Errorf("workflow job %q timeout-minutes is invalid or out of supported range", jobID)
	}
	seconds := minutes * 60
	return &seconds, nil
}

type PortableWorkflowRunScript struct {
	Script, workingDirectory string
	env                      map[string]string
	explicitBash             bool
}

func portableWorkflowRunScripts(steps *yaml.Node, command string, inheritedEnv map[string]string, allowedNeeds map[string]bool, fileResolver portableWorkflowFileResolver, secondaryResolver PortableWorkflowSecondaryResolver) (*portableWorkflowDerivation, error) {
	derivation, err := derivePortableWorkflowRunScripts(steps, inheritedEnv, allowedNeeds, fileResolver, secondaryResolver)
	if err != nil {
		return nil, err
	}
	matches := 0
	for _, script := range derivation.scripts {
		if script.Script == command {
			matches++
		}
	}
	if matches != 1 {
		if matches == 0 {
			return nil, errors.New("workflow job does not contain the exact portable selector command")
		}
		return nil, errors.New("workflow job contains the exact portable selector command more than once")
	}
	return derivation, nil
}

type portableWorkflowDerivation struct {
	checkoutSeen        bool
	checkoutFetchDepth  int64
	scripts             []PortableWorkflowRunScript
	requirements        []domain.ImpactToolchainRequirement
	requirementSeen     map[string]bool
	pendingVersionFiles map[int]string
	pendingSecondary    []portableWorkflowPendingSecondaryCheckout
	secondaryPaths      map[string]bool
	secondaryCheckouts  []domain.ImpactSecondaryCheckout
	artifactPaths       []string
	artifactPathSeen    map[string]bool
	artifactUploads     []PortableWorkflowArtifactUpload
	artifactInputs      []domain.ArtifactInput
	artifactDownloads   []PortableWorkflowArtifactDownload
	mappedArtifactSteps int64
	pendingCaches       []wfcache.PendingEntry
	cacheEntries        []domain.ImpactCacheEntry
	outputInputsByNeed  map[string][]domain.OutputInput
}

func newPortableWorkflowDerivation(stepCount int) *portableWorkflowDerivation {
	return &portableWorkflowDerivation{
		checkoutFetchDepth: 1, scripts: make([]PortableWorkflowRunScript, 0, stepCount),
		requirements: make([]domain.ImpactToolchainRequirement, 0, 2), requirementSeen: map[string]bool{},
		pendingVersionFiles: map[int]string{}, pendingSecondary: make([]portableWorkflowPendingSecondaryCheckout, 0, 1),
		secondaryPaths: map[string]bool{}, artifactPathSeen: map[string]bool{},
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
		if err := d.addToolchain(result, index); err != nil {
			return err
		}
		if result.cacheEntry != nil {
			d.pendingCaches = append(d.pendingCaches, *result.cacheEntry)
		}
		return nil
	}
	if result.artifact != nil {
		return d.addArtifactStep(result.artifact, index)
	}
	if !d.checkoutSeen {
		return fmt.Errorf("workflow step %d precedes pinned checkout materialization", index)
	}
	if result.cacheEntry != nil {
		d.pendingCaches = append(d.pendingCaches, *result.cacheEntry)
		return nil
	}
	d.outputInputsByNeed = wfoutputs.MergeByNeed(d.outputInputsByNeed, result.outputInputsByNeed)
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

func derivePortableWorkflowRunScripts(steps *yaml.Node, inheritedEnv map[string]string, allowedNeeds map[string]bool, fileResolver portableWorkflowFileResolver, secondaryResolver PortableWorkflowSecondaryResolver) (*portableWorkflowDerivation, error) {
	derivation := newPortableWorkflowDerivation(len(steps.Content))
	for index, step := range steps.Content {
		result, err := portableWorkflowStep(index, step, inheritedEnv, allowedNeeds)
		if err != nil {
			return nil, err
		}
		if err := derivation.addStep(result, index); err != nil {
			return nil, err
		}
	}
	if !derivation.checkoutSeen {
		return nil, errors.New("workflow job does not contain pinned checkout materialization")
	}
	if err := resolvePortableWorkflowVersionFiles(derivation.requirements, derivation.pendingVersionFiles, fileResolver); err != nil {
		return nil, err
	}
	cacheEntries, err := wfcache.ResolveEntries(derivation.pendingCaches, wfcache.FileResolver(fileResolver), ErrWorkflowCommandBindingUnverified)
	if err != nil {
		return nil, err
	}
	derivation.cacheEntries = cacheEntries
	secondaryCheckouts, err := resolvePortableWorkflowSecondaryCheckouts(derivation.pendingSecondary, secondaryResolver)
	if err != nil {
		return nil, err
	}
	derivation.secondaryCheckouts = secondaryCheckouts
	return derivation, nil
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

func resolvePortableWorkflowSecondaryCheckouts(pending []portableWorkflowPendingSecondaryCheckout, resolver PortableWorkflowSecondaryResolver) ([]domain.ImpactSecondaryCheckout, error) {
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

func resolvePortableWorkflowSecondaryCheckout(pending portableWorkflowPendingSecondaryCheckout, resolver PortableWorkflowSecondaryResolver) (domain.ImpactSecondaryCheckout, error) {
	if resolver == nil {
		return domain.ImpactSecondaryCheckout{}, fmt.Errorf("workflow secondary checkout repository %q lacks immutable repository resolution", pending.repository)
	}
	owner, repo, err := policy.SplitGitHubRepo(pending.repository)
	if err != nil {
		return domain.ImpactSecondaryCheckout{}, err
	}
	repositoryID, visibility, treeSHA, err := resolver(owner, repo, pending.ref)
	if err != nil {
		return domain.ImpactSecondaryCheckout{}, fmt.Errorf("%w: resolve exact secondary checkout repository %s commit %s: %w", ErrWorkflowCommandBindingUnverified, pending.repository, pending.ref, err)
	}
	if repositoryID <= 0 {
		return domain.ImpactSecondaryCheckout{}, fmt.Errorf("%w: secondary checkout repository %s did not resolve to a positive immutable repository id", ErrWorkflowCommandBindingUnverified, pending.repository)
	}
	if visibility != "public" {
		return domain.ImpactSecondaryCheckout{}, fmt.Errorf("workflow secondary checkout repository %q is not public credentialless checkout evidence", pending.repository)
	}
	if !validSHA1Hex(treeSHA) {
		return domain.ImpactSecondaryCheckout{}, fmt.Errorf("%w: secondary checkout repository %s commit %s did not resolve to an exact tree", ErrWorkflowCommandBindingUnverified, pending.repository, pending.ref)
	}
	return domain.ImpactSecondaryCheckout{Repository: pending.repository, RepositoryID: repositoryID, HeadSHA: pending.ref, TreeSHA: treeSHA, Path: pending.path, FetchDepth: pending.fetchDepth}, nil
}

func resolvePortableWorkflowGoVersionFile(path string, fileResolver portableWorkflowFileResolver) (string, error) {
	if fileResolver == nil {
		return "", fmt.Errorf("workflow go version file %q lacks immutable source-file resolution", path)
	}
	content, blobSHA, err := fileResolver(path)
	if err != nil {
		return "", fmt.Errorf("%w: resolve exact go version file %s: %w", ErrWorkflowCommandBindingUnverified, path, err)
	}
	if !validSHA1Hex(blobSHA) || gitBlobSHA1(content) != blobSHA {
		return "", fmt.Errorf("%w: go version file %s content does not match its exact blob identity", ErrWorkflowCommandBindingUnverified, path)
	}
	parsed, err := modfile.Parse(path, content, nil)
	if err != nil {
		return "", fmt.Errorf("workflow go version file %s is not parseable go.mod evidence: %w", path, err)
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
