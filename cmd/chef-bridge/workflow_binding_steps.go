package main

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"
	"golang.org/x/mod/modfile"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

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
	for requirementIndex := range requirements {
		path, ok := pending[requirementIndex]
		if !ok {
			continue
		}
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
