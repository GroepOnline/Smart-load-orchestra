package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
)

const discoveryCohortAuditSchemaVersion = "1.0"

type discoveryCohortAuditReport struct {
	Kind                string                           `json:"kind"`
	SchemaVersion       string                           `json:"schema_version"`
	Scope               string                           `json:"scope"`
	DiscoveryObservedAt string                           `json:"discovery_observed_at"`
	Counts              discoveryCohortAuditCounts       `json:"counts"`
	Repositories        []discoveryCohortAuditRepository `json:"repositories"`
}

type discoveryCohortAuditCounts struct {
	Repositories             int `json:"repositories"`
	RepositoriesObserved     int `json:"repositories_observed"`
	RepositoriesIncomplete   int `json:"repositories_incomplete"`
	CandidatesSeen           int `json:"candidates_seen"`
	CandidatesBlocked        int `json:"candidates_blocked"`
	CandidatesAudited        int `json:"candidates_audited"`
	CandidatesUnverified     int `json:"candidates_unverified"`
	JobsSeen                 int `json:"jobs_seen"`
	JobsEventInapplicable    int `json:"jobs_event_inapplicable"`
	JobsCapabilityBlocked    int `json:"jobs_capability_blocked"`
	JobsPortableCandidates   int `json:"jobs_portable_candidates"`
	JobsBindingBlocked       int `json:"jobs_binding_blocked"`
	JobsResolutionUnverified int `json:"jobs_resolution_unverified"`
}

type discoveryCohortAuditRepository struct {
	Repository string                          `json:"repository"`
	Status     string                          `json:"status"`
	Visibility string                          `json:"visibility,omitempty"`
	Errors     []string                        `json:"errors,omitempty"`
	Candidates []discoveryCohortAuditCandidate `json:"candidates,omitempty"`
}

type discoveryCohortAuditCandidate struct {
	SourceType           string                    `json:"source_type"`
	Ref                  string                    `json:"ref"`
	PullNumber           int                       `json:"pull_number,omitempty"`
	HeadSHA              string                    `json:"head_sha"`
	TreeSHA              string                    `json:"tree_sha,omitempty"`
	ExecutionHeadSHA     string                    `json:"execution_head_sha,omitempty"`
	ExecutionTreeSHA     string                    `json:"execution_tree_sha,omitempty"`
	Status               string                    `json:"status"`
	Blocker              string                    `json:"blocker,omitempty"`
	ClassificationStatus string                    `json:"classification_status,omitempty"`
	SourceProvenanceID   string                    `json:"source_provenance_id,omitempty"`
	Jobs                 []discoveryCohortAuditJob `json:"jobs,omitempty"`
}

type discoveryCohortAuditJob struct {
	WorkflowPath          string                              `json:"workflow_path"`
	JobID                 string                              `json:"job_id"`
	Status                string                              `json:"status"`
	Blocker               string                              `json:"blocker,omitempty"`
	BlockerDetail         string                              `json:"blocker_detail,omitempty"`
	FindingCodes          []string                            `json:"finding_codes,omitempty"`
	Selectors             []workflowClassificationSelector    `json:"selectors,omitempty"`
	SelectorCommand       string                              `json:"selector_command,omitempty"`
	RunStepCount          int                                 `json:"run_step_count,omitempty"`
	ExecutionTimeoutSec   *int64                              `json:"execution_timeout_sec,omitempty"`
	CheckoutFetchDepth    *int64                              `json:"checkout_fetch_depth,omitempty"`
	ToolchainRequirements []domain.ImpactToolchainRequirement `json:"toolchain_requirements,omitempty"`
	SecondaryCheckouts    []domain.ImpactSecondaryCheckout    `json:"secondary_checkouts,omitempty"`
}

type discoveryCohortCachingResolver struct {
	delegate commitTreeResolver
	trees    map[string]string
	parents  map[string][]string
	files    map[string]discoveryCohortResolverFile
}

type discoveryCohortResolverFile struct {
	content []byte
	blobSHA string
}

func newDiscoveryCohortCachingResolver(delegate commitTreeResolver) *discoveryCohortCachingResolver {
	return &discoveryCohortCachingResolver{
		delegate: delegate,
		trees:    map[string]string{},
		parents:  map[string][]string{},
		files:    map[string]discoveryCohortResolverFile{},
	}
}

func discoveryCohortResolverKey(parts ...string) string {
	return strings.Join(parts, "|")
}

func (r *discoveryCohortCachingResolver) GetRepositoryIdentity(ctx context.Context, owner, repo string) (int64, string, error) {
	identityResolver, ok := r.delegate.(repositoryIdentityResolver)
	if !ok {
		return 0, "", errRepositoryIdentityResolverMissing
	}
	return identityResolver.GetRepositoryIdentity(ctx, owner, repo)
}

func (r *discoveryCohortCachingResolver) GetCommitTree(ctx context.Context, owner, repo, commitSHA string) (string, error) {
	key := discoveryCohortResolverKey("tree", owner, repo, commitSHA)
	if tree, ok := r.trees[key]; ok {
		return tree, nil
	}
	tree, err := r.delegate.GetCommitTree(ctx, owner, repo, commitSHA)
	if err == nil {
		r.trees[key] = tree
	}
	return tree, err
}

func (r *discoveryCohortCachingResolver) GetCommitParents(ctx context.Context, owner, repo, commitSHA string) ([]string, error) {
	key := discoveryCohortResolverKey("parents", owner, repo, commitSHA)
	if parents, ok := r.parents[key]; ok {
		return append([]string(nil), parents...), nil
	}
	parents, err := r.delegate.GetCommitParents(ctx, owner, repo, commitSHA)
	if err == nil {
		r.parents[key] = append([]string(nil), parents...)
	}
	return parents, err
}

func (r *discoveryCohortCachingResolver) GetRefHead(ctx context.Context, owner, repo, ref string) (string, error) {
	return r.delegate.GetRefHead(ctx, owner, repo, ref)
}

func (r *discoveryCohortCachingResolver) GetFileContent(ctx context.Context, owner, repo, filePath, commitSHA string) ([]byte, string, error) {
	key := discoveryCohortResolverKey("file", owner, repo, filePath, commitSHA)
	if file, ok := r.files[key]; ok {
		return append([]byte(nil), file.content...), file.blobSHA, nil
	}
	content, blobSHA, err := r.delegate.GetFileContent(ctx, owner, repo, filePath, commitSHA)
	if err == nil {
		r.files[key] = discoveryCohortResolverFile{content: append([]byte(nil), content...), blobSHA: blobSHA}
	}
	return content, blobSHA, err
}

func (r *discoveryCohortCachingResolver) ListPullRequestFiles(ctx context.Context, owner, repo string, pullNumber int) ([]string, error) {
	files, ok := r.delegate.(pullRequestFileResolver)
	if !ok {
		return nil, errors.New("resolver does not expose authenticated pull request file evidence")
	}
	return files.ListPullRequestFiles(ctx, owner, repo, pullNumber)
}

func (r *discoveryCohortCachingResolver) CompareCommitFiles(ctx context.Context, owner, repo, beforeSHA, afterSHA string) ([]string, string, error) {
	files, ok := r.delegate.(compareCommitFileResolver)
	if !ok {
		return nil, "", errors.New("resolver does not expose authenticated compare file evidence")
	}
	return files.CompareCommitFiles(ctx, owner, repo, beforeSHA, afterSHA)
}

func parseSourceDiscoveryReportForAudit(data []byte) (*sourceDiscoveryReport, error) {
	if len(data) == 0 || len(data) > maxDiscoveryReportBytes {
		return nil, errors.New("discovery report is empty or exceeds the bounded input size")
	}
	var report sourceDiscoveryReport
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&report); err != nil {
		return nil, fmt.Errorf("decode discovery report: %w", err)
	}
	var trailing struct{}
	if err := dec.Decode(&trailing); err != io.EOF {
		if err == nil {
			return nil, errors.New("discovery report has trailing data")
		}
		return nil, fmt.Errorf("decode discovery report trailer: %w", err)
	}
	if err := validateDiscoveryReportEnvelope(&report); err != nil {
		return nil, err
	}
	seenRepositories := map[string]bool{}
	for _, repo := range report.Repositories {
		repoKey := strings.ToLower(repo.Repository)
		if seenRepositories[repoKey] {
			return nil, fmt.Errorf("discovery repository %s is duplicated", repo.Repository)
		}
		seenRepositories[repoKey] = true
		if err := validateDiscoveryRepositoryForAudit(repo); err != nil {
			return nil, err
		}
	}
	return &report, nil
}

func validateDiscoveryRepositoryForAudit(repo sourceDiscoveryRepository) error {
	if _, _, err := splitGitHubRepo(repo.Repository); err != nil {
		return fmt.Errorf("discovery repository %q is not canonical owner/repo: %w", repo.Repository, err)
	}
	switch repo.Status {
	case "OBSERVED", "SKIPPED_ARCHIVED", "OUT_OF_SCOPE_PUBLIC_OR_UNKNOWN_VISIBILITY", "UNKNOWN", "PARTIAL":
	default:
		return fmt.Errorf("discovery repository %s has unknown status %q", repo.Repository, repo.Status)
	}
	if repo.Status == "OBSERVED" || repo.Status == "PARTIAL" {
		if repo.Visibility != "private" && repo.Visibility != "internal" {
			return fmt.Errorf("discovery repository %s observed visibility %q is outside the private/internal scope", repo.Repository, repo.Visibility)
		}
		if repo.Private == nil {
			return fmt.Errorf("discovery repository %s observed private metadata is missing", repo.Repository)
		}
	}
	for _, candidate := range repo.Candidates {
		if err := validateDiscoveryCandidate(repo, candidate); err != nil {
			return fmt.Errorf("discovery candidate %s %s: %w", repo.Repository, candidate.HeadSHA, err)
		}
	}
	return nil
}

func auditDiscoveryCohort(ctx context.Context, report *sourceDiscoveryReport, resolver commitTreeResolver, classifier workflowClassifier) (discoveryCohortAuditReport, error) {
	if resolver == nil {
		return discoveryCohortAuditReport{}, errTreeResolverMissing
	}
	resolver = newDiscoveryCohortCachingResolver(resolver)
	if classifier == nil {
		return discoveryCohortAuditReport{}, errors.New("discovery cohort audit requires a configured workflow classifier")
	}
	classificationCache := map[string]*workflowClassificationReport{}
	out := discoveryCohortAuditReport{
		Kind:                "chef.bridge.discovery_cohort_audit",
		SchemaVersion:       discoveryCohortAuditSchemaVersion,
		Scope:               "current_state_portable_binding_measurement_not_admission_authorization",
		DiscoveryObservedAt: report.ObservedAt,
		Counts:              discoveryCohortAuditCounts{Repositories: len(report.Repositories)},
		Repositories:        make([]discoveryCohortAuditRepository, 0, len(report.Repositories)),
	}
	for _, repository := range report.Repositories {
		record := newDiscoveryCohortRepositoryAudit(repository, &out.Counts)
		for _, candidate := range repository.Candidates {
			audited, err := auditDiscoveryCohortCandidateEntry(ctx, repository, candidate, resolver, classifier, classificationCache, &out.Counts)
			if err != nil {
				return discoveryCohortAuditReport{}, err
			}
			record.Candidates = append(record.Candidates, audited)
		}
		out.Repositories = append(out.Repositories, record)
	}
	return out, nil
}

func newDiscoveryCohortRepositoryAudit(repository sourceDiscoveryRepository, counts *discoveryCohortAuditCounts) discoveryCohortAuditRepository {
	if repository.Status == "OBSERVED" {
		counts.RepositoriesObserved++
	}
	if repository.Status == "PARTIAL" || repository.Status == "UNKNOWN" {
		counts.RepositoriesIncomplete++
	}
	return discoveryCohortAuditRepository{
		Repository: repository.Repository,
		Status:     repository.Status,
		Visibility: repository.Visibility,
		Errors:     append([]string(nil), repository.Errors...),
	}
}

func auditDiscoveryCohortCandidateEntry(ctx context.Context, repository sourceDiscoveryRepository, candidate sourceDiscoveryCandidate, resolver commitTreeResolver, classifier workflowClassifier, classificationCache map[string]*workflowClassificationReport, counts *discoveryCohortAuditCounts) (discoveryCohortAuditCandidate, error) {
	counts.CandidatesSeen++
	audited := discoveryCohortAuditCandidate{
		SourceType: candidate.SourceType,
		Ref:        candidate.Ref,
		PullNumber: candidate.PullNumber,
		HeadSHA:    candidate.HeadSHA,
		TreeSHA:    candidate.TreeSHA,
		Status:     "candidate_blocked",
		Blocker:    "repository_outside_measurement_scope",
	}
	if repository.Status == "OBSERVED" || repository.Status == "PARTIAL" {
		audited = auditDiscoveryCohortCandidate(ctx, repository, candidate, resolver, classifier, classificationCache)
	}
	if err := countDiscoveryCohortCandidateStatus(counts, audited.Status); err != nil {
		return discoveryCohortAuditCandidate{}, err
	}
	for _, job := range audited.Jobs {
		if err := countDiscoveryCohortJobStatus(counts, job.Status); err != nil {
			return discoveryCohortAuditCandidate{}, err
		}
	}
	return audited, nil
}

func countDiscoveryCohortCandidateStatus(counts *discoveryCohortAuditCounts, status string) error {
	switch status {
	case "candidate_blocked":
		counts.CandidatesBlocked++
	case "provenance_unverified", "classification_unverified", "classification_invalid":
		counts.CandidatesUnverified++
	case "audited":
		counts.CandidatesAudited++
	default:
		return fmt.Errorf("discovery cohort audit produced unknown candidate status %q", status)
	}
	return nil
}

func countDiscoveryCohortJobStatus(counts *discoveryCohortAuditCounts, status string) error {
	counts.JobsSeen++
	switch status {
	case "event_not_triggered":
		counts.JobsEventInapplicable++
	case "capability_blocked":
		counts.JobsCapabilityBlocked++
	case "portable_candidate":
		counts.JobsPortableCandidates++
	case "binding_blocked":
		counts.JobsBindingBlocked++
	case "resolution_unverified":
		counts.JobsResolutionUnverified++
	default:
		return fmt.Errorf("discovery cohort audit produced unknown job status %q", status)
	}
	return nil
}

func auditDiscoveryCohortCandidate(ctx context.Context, repository sourceDiscoveryRepository, candidate sourceDiscoveryCandidate, resolver commitTreeResolver, classifier workflowClassifier, classificationCache map[string]*workflowClassificationReport) discoveryCohortAuditCandidate {
	out := discoveryCohortAuditCandidate{
		SourceType: candidate.SourceType,
		Ref:        candidate.Ref,
		PullNumber: candidate.PullNumber,
		HeadSHA:    candidate.HeadSHA,
		TreeSHA:    candidate.TreeSHA,
	}
	event, provenanceID, blocked := directEventFromDiscovery(repository, candidate)
	out.SourceProvenanceID = provenanceID
	if blocked != "" {
		out.Status = "candidate_blocked"
		out.Blocker = blocked
		return out
	}
	if err := resolveDirectTree(ctx, &event, resolver); err != nil {
		out.Status = "provenance_unverified"
		out.Blocker = err.Error()
		return out
	}
	out.ExecutionHeadSHA = event.executionHeadSHA()
	out.ExecutionTreeSHA = event.executionTreeSHA()
	cacheKey := strings.ToLower(event.Repo) + "|" + event.executionHeadSHA() + "|" + event.executionTreeSHA()
	classification, ok := classificationCache[cacheKey]
	if !ok {
		var err error
		classification, err = classifier.ClassifyWorkflow(ctx, event.Repo, event.executionHeadSHA(), event.executionTreeSHA())
		if err != nil {
			out.Status = "classification_unverified"
			out.Blocker = err.Error()
			return out
		}
		classificationCache[cacheKey] = classification
	}
	if classification == nil {
		out.Status = "classification_unverified"
		out.Blocker = "workflow classifier returned no report"
		return out
	}
	out.ClassificationStatus = classification.Status
	if classification.Status != "OBSERVED" {
		out.Status = "classification_unverified"
		out.Blocker = "workflow classification status is not OBSERVED"
		return out
	}
	if err := validateWorkflowClassificationReport(classification, event); err != nil {
		out.Status = "classification_invalid"
		out.Blocker = err.Error()
		return out
	}
	out.Status = "audited"
	for i := range classification.Jobs {
		job := &classification.Jobs[i]
		out.Jobs = append(out.Jobs, auditDiscoveryCohortJob(ctx, resolver, event, classification, job))
	}
	return out
}

func auditDiscoveryCohortJob(ctx context.Context, resolver commitTreeResolver, event directTriggerEvent, classification *workflowClassificationReport, job *workflowClassificationJob) discoveryCohortAuditJob {
	out := discoveryCohortAuditJob{
		WorkflowPath: job.Workflow,
		JobID:        job.Job,
		FindingCodes: append([]string(nil), job.FindingCodes...),
		Selectors:    append([]workflowClassificationSelector(nil), job.Selectors...),
	}
	trigger := &directTrigger{WorkflowPath: job.Workflow, JobID: job.Job}
	_, workflow, reason := directJobClassificationDecision(classification, trigger, event.Event)
	if reason != "" {
		if reason == "workflow_trigger_event_missing" {
			out.Status = "event_not_triggered"
		} else {
			out.Status = "capability_blocked"
		}
		out.Blocker = reason
		return out
	}
	if workflow == nil {
		out.Status = "capability_blocked"
		out.Blocker = "workflow_classification_workflow_missing"
		return out
	}
	owner, repo, err := splitGitHubRepo(event.Repo)
	if err != nil {
		out.Status = "resolution_unverified"
		out.Blocker = "source repository identity is malformed"
		return out
	}
	content, blobSHA, err := resolver.GetFileContent(ctx, owner, repo, job.Workflow, event.executionHeadSHA())
	if err != nil || blobSHA != workflow.BlobSHA {
		out.Status = "resolution_unverified"
		out.Blocker = "exact workflow blob could not be resolved or did not match classification"
		return out
	}
	if root, parseErr := parseWorkflowYAMLDocument(content); parseErr == nil {
		if err := validateDirectWorkflowJobIf(root, job.Job, event); errors.Is(err, errWorkflowJobIfSkipped) {
			out.Status = "event_not_triggered"
			out.Blocker = "workflow_job_if_excluded"
			out.BlockerDetail = err.Error()
			return out
		}
	}
	fileResolver := func(path string) ([]byte, string, error) {
		return resolver.GetFileContent(ctx, owner, repo, path, event.executionHeadSHA())
	}
	audit, err := auditPortableWorkflowJobWithSecondaryResolver(content, job.Job, fileResolver, portableWorkflowSecondaryResolverForGitHub(ctx, resolver))
	if err != nil {
		if errors.Is(err, errWorkflowCommandBindingUnverified) {
			out.Status = "resolution_unverified"
		} else {
			out.Status = "binding_blocked"
		}
		out.Blocker = err.Error()
		return out
	}
	trigger.Command = audit.selectorCommand
	binding, err := validateDirectWorkflowCommandBinding(ctx, resolver, event, trigger, workflow)
	out.SelectorCommand = audit.selectorCommand
	out.RunStepCount = audit.runStepCount
	out.ExecutionTimeoutSec = audit.executionTimeoutSec
	checkoutFetchDepth := audit.checkoutFetchDepth
	out.CheckoutFetchDepth = &checkoutFetchDepth
	out.ToolchainRequirements = audit.toolchainRequirements
	out.SecondaryCheckouts = audit.secondaryCheckouts
	if err != nil {
		reason, unverified := directWorkflowBindingFailure(err)
		out.Blocker = reason
		out.BlockerDetail = err.Error()
		if errors.Is(err, errWorkflowJobIfSkipped) {
			out.Status = "event_not_triggered"
		} else if unverified {
			out.Status = "resolution_unverified"
		} else {
			out.Status = "binding_blocked"
		}
		return out
	}
	if binding.Command == "" {
		out.Status = "resolution_unverified"
		out.Blocker = "portable workflow binding returned no exact command evidence"
		return out
	}
	out.Status = "portable_candidate"
	return out
}

func writeDiscoveryCohortAuditReport(path string, report discoveryCohortAuditReport, stdout io.Writer) error {
	out, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	out = append(out, '\n')
	if path == "" {
		_, err := stdout.Write(out)
		return err
	}
	if err := os.WriteFile(path, out, 0o600); err != nil {
		return err
	}
	return os.Chmod(path, 0o600)
}

func cmdAuditDiscoveryCohort(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := newFlagSet("audit-discovery-cohort", stderr)
	discoveryPath := fs.String("discovery", "", "path to ci-runners read-only discovery JSON, or - for stdin (required)")
	outputPath := fs.String("output", "", "write the machine-readable audit report to this path instead of stdout")
	githubAPIURL := fs.String("github-api-url", "", "GitHub API base URL (required)")
	githubTokenFile := fs.String("github-token-file", "", "least-privilege GitHub token file (required)")
	classifierCommand := fs.String("classifier-command", "", "read-only ci-runners workflow classifier command (required)")
	httpTimeout := fs.Duration("http-timeout", 30*time.Second, "GitHub resolver timeout")
	if code := parseFlags(fs, args); code >= 0 {
		return code
	}
	if fs.NArg() != 0 {
		warn(stderr, "chef-bridge audit-discovery-cohort: unexpected arguments: %v\n", fs.Args())
		return 1
	}
	if *discoveryPath == "" || *githubAPIURL == "" || *githubTokenFile == "" || *classifierCommand == "" {
		warn(stderr, "chef-bridge audit-discovery-cohort: --discovery, --github-api-url, --github-token-file and --classifier-command are required\n")
		return 1
	}
	if *httpTimeout <= 0 {
		warn(stderr, "chef-bridge audit-discovery-cohort: --http-timeout must be positive\n")
		return 1
	}
	report, err := loadSourceDiscoveryReportForAudit(*discoveryPath, stdin)
	if err != nil {
		warn(stderr, "chef-bridge audit-discovery-cohort: read discovery: %v\n", err)
		return 1
	}
	token, err := readWebhookSecretFile(*githubTokenFile)
	if err != nil {
		warn(stderr, "chef-bridge audit-discovery-cohort: read github token file: %v\n", err)
		return 1
	}
	resolver, err := githubbridge.NewChecksClient(*githubAPIURL, string(token), version, *httpTimeout)
	if err != nil {
		warn(stderr, "chef-bridge audit-discovery-cohort: configure github resolver: %v\n", err)
		return 1
	}
	classifier, err := newCommandWorkflowClassifier(*classifierCommand, string(token))
	if err != nil {
		warn(stderr, "chef-bridge audit-discovery-cohort: configure workflow classifier: %v\n", err)
		return 1
	}
	out, err := auditDiscoveryCohort(context.Background(), report, resolver, classifier)
	if err != nil {
		warn(stderr, "chef-bridge audit-discovery-cohort: %v\n", err)
		return 1
	}
	if err := writeDiscoveryCohortAuditReport(*outputPath, out, stdout); err != nil {
		warn(stderr, "chef-bridge audit-discovery-cohort: write report: %v\n", err)
		return 1
	}
	return 0
}

func loadSourceDiscoveryReportForAudit(path string, stdin io.Reader) (*sourceDiscoveryReport, error) {
	var reader io.Reader
	if path == "-" {
		reader = stdin
	} else {
		file, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		defer func() { _ = file.Close() }()
		reader = file
	}
	data, err := io.ReadAll(io.LimitReader(reader, maxDiscoveryReportBytes+1))
	if err != nil {
		return nil, err
	}
	return parseSourceDiscoveryReportForAudit(data)
}
