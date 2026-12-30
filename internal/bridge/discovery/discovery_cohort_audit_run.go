package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	bridgecontrol "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	bridgedirect "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/direct"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	bridgeworkflow "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/workflow"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
	"io"
	"os"
	"strings"
	"time"
)

func auditDiscoveryCohort(ctx context.Context, report *sourceDiscoveryReport, resolver bridgepolicy.CommitTreeResolver, classifier bridgeworkflow.WorkflowClassifier) (discoveryCohortAuditReport, error) {
	if resolver == nil {
		return discoveryCohortAuditReport{}, bridgepolicy.ErrTreeResolverMissing
	}
	resolver = newDiscoveryCohortCachingResolver(resolver)
	if classifier == nil {
		return discoveryCohortAuditReport{}, errors.New("discovery cohort audit requires a configured workflow classifier")
	}
	classificationCache := map[string]*bridgeworkflow.WorkflowClassificationReport{}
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

func auditDiscoveryCohortCandidateEntry(ctx context.Context, repository sourceDiscoveryRepository, candidate sourceDiscoveryCandidate, resolver bridgepolicy.CommitTreeResolver, classifier bridgeworkflow.WorkflowClassifier, classificationCache map[string]*bridgeworkflow.WorkflowClassificationReport, counts *discoveryCohortAuditCounts) (discoveryCohortAuditCandidate, error) {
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

func auditDiscoveryCohortCandidate(ctx context.Context, repository sourceDiscoveryRepository, candidate sourceDiscoveryCandidate, resolver bridgepolicy.CommitTreeResolver, classifier bridgeworkflow.WorkflowClassifier, classificationCache map[string]*bridgeworkflow.WorkflowClassificationReport) discoveryCohortAuditCandidate {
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
	if err := bridgedirect.ResolveDirectTree(ctx, &event, resolver); err != nil {
		out.Status = "provenance_unverified"
		out.Blocker = err.Error()
		return out
	}
	out.ExecutionHeadSHA = event.ExecutionHeadSHA()
	out.ExecutionTreeSHA = event.ExecutionTreeSHA()
	cacheKey := strings.ToLower(event.Repo) + "|" + event.ExecutionHeadSHA() + "|" + event.ExecutionTreeSHA()
	classification, ok := classificationCache[cacheKey]
	if !ok {
		var err error
		classification, err = classifier.ClassifyWorkflow(ctx, event.Repo, event.ExecutionHeadSHA(), event.ExecutionTreeSHA())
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
	if err := bridgeworkflow.ValidateWorkflowClassificationReport(classification, event); err != nil {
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

func auditDiscoveryCohortJob(ctx context.Context, resolver bridgepolicy.CommitTreeResolver, event bridgepolicy.DirectTriggerEvent, classification *bridgeworkflow.WorkflowClassificationReport, job *bridgeworkflow.WorkflowClassificationJob) discoveryCohortAuditJob {
	out := discoveryCohortAuditJob{
		WorkflowPath: job.Workflow,
		JobID:        job.Job,
		FindingCodes: append([]string(nil), job.FindingCodes...),
		Selectors:    append([]bridgeworkflow.WorkflowClassificationSelector(nil), job.Selectors...),
	}
	trigger := &bridgepolicy.DirectTrigger{WorkflowPath: job.Workflow, JobID: job.Job}
	_, workflow, reason := bridgeworkflow.DirectJobClassificationDecision(classification, trigger, event.Event)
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
	owner, repo, err := bridgepolicy.SplitGitHubRepo(event.Repo)
	if err != nil {
		out.Status = "resolution_unverified"
		out.Blocker = "source repository identity is malformed"
		return out
	}
	content, blobSHA, err := resolver.GetFileContent(ctx, owner, repo, job.Workflow, event.ExecutionHeadSHA())
	if err != nil || blobSHA != workflow.BlobSHA {
		out.Status = "resolution_unverified"
		out.Blocker = "exact workflow blob could not be resolved or did not match classification"
		return out
	}
	if root, parseErr := bridgeworkflow.ParseWorkflowYAMLDocument(content); parseErr == nil {
		if err := bridgeworkflow.ValidateDirectWorkflowJobIf(root, job.Job, event); errors.Is(err, bridgeworkflow.ErrWorkflowJobIfSkipped) {
			out.Status = "event_not_triggered"
			out.Blocker = "workflow_job_if_excluded"
			out.BlockerDetail = err.Error()
			return out
		}
	}
	fileResolver := func(path string) ([]byte, string, error) {
		return resolver.GetFileContent(ctx, owner, repo, path, event.ExecutionHeadSHA())
	}
	audit, err := bridgeworkflow.AuditPortableWorkflowJobWithSecondaryResolver(content, job.Job, fileResolver, bridgeworkflow.PortableWorkflowSecondaryResolverForGitHub(ctx, resolver))
	if err != nil {
		if errors.Is(err, bridgeworkflow.ErrWorkflowCommandBindingUnverified) {
			out.Status = "resolution_unverified"
		} else {
			out.Status = "binding_blocked"
		}
		out.Blocker = err.Error()
		return out
	}
	trigger.Command = audit.SelectorCommand
	binding, err := bridgeworkflow.ValidateDirectWorkflowCommandBinding(ctx, resolver, event, trigger, workflow)
	out.SelectorCommand = audit.SelectorCommand
	out.RunStepCount = audit.RunStepCount
	out.ExecutionTimeoutSec = audit.ExecutionTimeoutSec
	checkoutFetchDepth := audit.CheckoutFetchDepth
	out.CheckoutFetchDepth = &checkoutFetchDepth
	out.ToolchainRequirements = audit.ToolchainRequirements
	out.SecondaryCheckouts = audit.SecondaryCheckouts
	if err != nil {
		reason, unverified := bridgedirect.DirectWorkflowBindingFailure(err)
		out.Blocker = reason
		out.BlockerDetail = err.Error()
		if errors.Is(err, bridgeworkflow.ErrWorkflowJobIfSkipped) {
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

func CmdAuditDiscoveryCohort(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := bridgecontrol.NewFlagSet("audit-discovery-cohort", stderr)
	discoveryPath := fs.String("discovery", "", "path to ci-runners read-only discovery JSON, or - for stdin (required)")
	outputPath := fs.String("output", "", "write the machine-readable audit report to this path instead of stdout")
	githubAPIURL := fs.String("github-api-url", "", "GitHub API base URL (required)")
	githubTokenFile := fs.String("github-token-file", "", "least-privilege GitHub token file (required)")
	classifierCommand := fs.String("classifier-command", "", "read-only ci-runners workflow classifier command (required)")
	httpTimeout := fs.Duration("http-timeout", 30*time.Second, "GitHub resolver timeout")
	if code := bridgecontrol.ParseFlags(fs, args); code >= 0 {
		return code
	}
	if fs.NArg() != 0 {
		bridgecontrol.Warn(stderr, "chef-bridge audit-discovery-cohort: unexpected arguments: %v\n", fs.Args())
		return 1
	}
	if *discoveryPath == "" || *githubAPIURL == "" || *githubTokenFile == "" || *classifierCommand == "" {
		bridgecontrol.Warn(stderr, "chef-bridge audit-discovery-cohort: --discovery, --github-api-url, --github-token-file and --classifier-command are required\n")
		return 1
	}
	if *httpTimeout <= 0 {
		bridgecontrol.Warn(stderr, "chef-bridge audit-discovery-cohort: --http-timeout must be positive\n")
		return 1
	}
	report, err := loadSourceDiscoveryReportForAudit(*discoveryPath, stdin)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge audit-discovery-cohort: read discovery: %v\n", err)
		return 1
	}
	token, err := bridgecontrol.ReadSecretFile(*githubTokenFile)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge audit-discovery-cohort: read github token file: %v\n", err)
		return 1
	}
	resolver, err := githubbridge.NewChecksClient(*githubAPIURL, string(token), bridgecontrol.Version(), *httpTimeout)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge audit-discovery-cohort: configure github resolver: %v\n", err)
		return 1
	}
	classifier, err := bridgeworkflow.NewCommandWorkflowClassifier(*classifierCommand, string(token))
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge audit-discovery-cohort: configure workflow classifier: %v\n", err)
		return 1
	}
	out, err := auditDiscoveryCohort(context.Background(), report, resolver, classifier)
	if err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge audit-discovery-cohort: %v\n", err)
		return 1
	}
	if err := writeDiscoveryCohortAuditReport(*outputPath, out, stdout); err != nil {
		bridgecontrol.Warn(stderr, "chef-bridge audit-discovery-cohort: write report: %v\n", err)
		return 1
	}
	return 0
}

func loadSourceDiscoveryReportForAudit(path string, stdin io.Reader) (*sourceDiscoveryReport, error) {
	var reader io.Reader
	if path == "-" {
		reader = stdin
	} else {
		file, err := os.Open(path) //nolint:gosec // reads validated or operator-configured file path
		if err != nil {
			return nil, err
		}
		defer func() { _ = file.Close() }()
		reader = file
	}
	data, err := io.ReadAll(io.LimitReader(reader, bridgepolicy.MaxDiscoveryReportBytes+1))
	if err != nil {
		return nil, err
	}
	return parseSourceDiscoveryReportForAudit(data)
}
