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
	"github.com/GroepOnline/Smart-load-orchestra/internal/httpclient"
)

const (
	ciRunnersDiscoveryMode          = "READ_ONLY_SOURCE_DISCOVERY_NO_ADMISSION"
	ciRunnersDiscoverySchemaVersion = 1
	discoveryObservedAction         = "observed"
	maxDiscoveryReportBytes         = 8 << 20
)

var requiredDiscoveryControls = []string{
	"treat every item as a current-state observation, not proof that a new event occurred",
	"dedupe by repository, source type, ref or pull number and exact head SHA in the consumer ledger",
	"compare the candidate head with the current branch/pull-request head immediately before execution",
	"classify workflow jobs for secrets, write authority, deployment environments, artifacts, provenance, sudo and docker before execution",
	"execute only within the admitted trust/capability class of the selected route",
	"publish evidence only as distinct local/* check-runs for the exact head/tree, never as replacement required checks",
}

type sourceDiscoveryReport struct {
	SchemaVersion        int                         `json:"schema_version"`
	Mode                 string                      `json:"mode"`
	ObservedAt           string                      `json:"observed_at"`
	RepositoriesTotal    *int                        `json:"repositories_total"`
	RepositoriesByStatus map[string]int              `json:"repositories_by_status"`
	SourceCandidates     *int                        `json:"source_candidates"`
	RequiredControls     []string                    `json:"required_controls"`
	Repositories         []sourceDiscoveryRepository `json:"repositories"`
}

type sourceDiscoveryRepository struct {
	Repository string                     `json:"repository"`
	Visibility string                     `json:"visibility"`
	Private    *bool                      `json:"private"`
	Status     string                     `json:"status"`
	Errors     []string                   `json:"errors"`
	Candidates []sourceDiscoveryCandidate `json:"candidates"`
}

type sourceDiscoveryCandidate struct {
	SourceType             string `json:"source_type"`
	Ref                    string `json:"ref"`
	HeadSHA                string `json:"head_sha"`
	TreeSHA                string `json:"tree_sha"`
	TreeResolution         string `json:"tree_resolution"`
	AdmissionReady         bool   `json:"admission_ready"`
	FreshnessCheck         string `json:"freshness_check"`
	EventDedupe            string `json:"event_dedupe"`
	WorkloadClassification string `json:"workload_classification"`
	PullNumber             int    `json:"pull_number"`
	Draft                  *bool  `json:"draft"`
	SameRepository         bool   `json:"same_repository"`
	HeadRepo               string `json:"head_repo"`
	BaseRef                string `json:"base_ref"`
	BaseSHA                string `json:"base_sha"`
}

type discoveryAdmissionItem struct {
	Repository         string                  `json:"repository"`
	SourceType         string                  `json:"source_type"`
	Ref                string                  `json:"ref"`
	PullNumber         int                     `json:"pull_number,omitempty"`
	HeadSHA            string                  `json:"head_sha"`
	TreeSHA            string                  `json:"tree_sha,omitempty"`
	SourceProvenanceID string                  `json:"source_provenance_id,omitempty"`
	BlockedReason      string                  `json:"blocked_reason,omitempty"`
	Admissions         []directAdmissionReport `json:"admissions,omitempty"`
}

type dispatchDiscoveryReport struct {
	Kind                string                   `json:"kind"`
	SchemaVersion       string                   `json:"schema_version"`
	DiscoveryObservedAt string                   `json:"discovery_observed_at"`
	CandidatesSeen      int                      `json:"candidates_seen"`
	CandidatesEligible  int                      `json:"candidates_eligible"`
	Items               []discoveryAdmissionItem `json:"items"`
}

func loadSourceDiscoveryReport(path string, stdin io.Reader) (*sourceDiscoveryReport, error) {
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
	return parseSourceDiscoveryReport(data)
}

func parseSourceDiscoveryReport(data []byte) (*sourceDiscoveryReport, error) {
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
	if err := validateSourceDiscoveryReport(&report); err != nil {
		return nil, err
	}
	return &report, nil
}

func validateSourceDiscoveryReport(report *sourceDiscoveryReport) error {
	if err := validateDiscoveryReportEnvelope(report); err != nil {
		return err
	}
	seenRepositories := map[string]bool{}
	for _, repo := range report.Repositories {
		repoKey := strings.ToLower(repo.Repository)
		if seenRepositories[repoKey] {
			return fmt.Errorf("discovery repository %s is duplicated", repo.Repository)
		}
		seenRepositories[repoKey] = true
		if err := validateDiscoveryRepository(repo); err != nil {
			return err
		}
	}
	return nil
}

func validateDiscoveryReportEnvelope(report *sourceDiscoveryReport) error {
	if report.SchemaVersion != ciRunnersDiscoverySchemaVersion {
		return fmt.Errorf("discovery schema_version must be %d", ciRunnersDiscoverySchemaVersion)
	}
	if report.Mode != ciRunnersDiscoveryMode {
		return errors.New("discovery mode must be READ_ONLY_SOURCE_DISCOVERY_NO_ADMISSION")
	}
	if strings.TrimSpace(report.ObservedAt) == "" {
		return errors.New("discovery observed_at is required")
	}
	if _, err := time.Parse(time.RFC3339Nano, report.ObservedAt); err != nil {
		return errors.New("discovery observed_at must be RFC3339")
	}
	if len(report.Repositories) == 0 {
		return errors.New("discovery report contains no repositories")
	}
	if report.RepositoriesTotal == nil || *report.RepositoriesTotal != len(report.Repositories) {
		return errors.New("discovery repositories_total does not match the repository records")
	}
	if err := validateDiscoveryControlEvidence(report); err != nil {
		return err
	}
	return validateDiscoverySummary(report)
}

func validateDiscoverySummary(report *sourceDiscoveryReport) error {
	statusTally := map[string]int{}
	candidateCount := 0
	for _, repo := range report.Repositories {
		statusTally[repo.Status]++
		candidateCount += len(repo.Candidates)
	}
	if report.SourceCandidates == nil || *report.SourceCandidates != candidateCount {
		return errors.New("discovery source_candidates does not match the candidate records")
	}
	if len(report.RepositoriesByStatus) == 0 {
		return errors.New("discovery repositories_by_status summary is required")
	}
	for status, count := range report.RepositoriesByStatus {
		if count < 0 || statusTally[status] != count {
			return errors.New("discovery repositories_by_status summary does not match the repository records")
		}
		delete(statusTally, status)
	}
	for _, count := range statusTally {
		if count != 0 {
			return errors.New("discovery repositories_by_status summary omits an observed repository status")
		}
	}
	return nil
}

func validateDiscoveryControlEvidence(report *sourceDiscoveryReport) error {
	controls := map[string]bool{}
	for _, control := range report.RequiredControls {
		if !exactNonEmptyContractString(control) || controls[control] {
			return errors.New("discovery required_controls must be exact and unique")
		}
		controls[control] = true
	}
	for _, required := range requiredDiscoveryControls {
		if !controls[required] {
			return errors.New("discovery required_controls are incomplete")
		}
	}
	return nil
}

func validateDiscoveryRepository(repo sourceDiscoveryRepository) error {
	if _, _, err := splitGitHubRepo(repo.Repository); err != nil {
		return fmt.Errorf("discovery repository %q is not canonical owner/repo: %w", repo.Repository, err)
	}
	switch repo.Status {
	case "OBSERVED", "SKIPPED_ARCHIVED", "OUT_OF_SCOPE_PUBLIC_OR_UNKNOWN_VISIBILITY":
	case "UNKNOWN", "PARTIAL":
		return fmt.Errorf("discovery coverage for %s is incomplete with status %s", repo.Repository, repo.Status)
	default:
		return fmt.Errorf("discovery repository %s has unknown status %q", repo.Repository, repo.Status)
	}
	if repo.Status != "OBSERVED" && len(repo.Candidates) != 0 {
		return fmt.Errorf("discovery repository %s status %s must not carry candidates", repo.Repository, repo.Status)
	}
	if repo.Status == "OBSERVED" {
		if repo.Visibility != "private" && repo.Visibility != "internal" {
			return fmt.Errorf("discovery repository %s observed visibility %q is outside the private/internal scope", repo.Repository, repo.Visibility)
		}
		if repo.Private == nil {
			return fmt.Errorf("discovery repository %s observed private metadata is missing", repo.Repository)
		}
	}
	for _, candidate := range repo.Candidates {
		if err := validateDiscoveryCandidate(repo.Repository, candidate); err != nil {
			return fmt.Errorf("discovery candidate %s %s: %w", repo.Repository, candidate.HeadSHA, err)
		}
	}
	return nil
}

func validateDiscoveryCandidate(repo string, candidate sourceDiscoveryCandidate) error {
	if err := validateDiscoveryCandidateControls(candidate); err != nil {
		return err
	}
	switch candidate.SourceType {
	case "default_branch":
		if err := validateDefaultBranchDiscoveryCandidate(candidate); err != nil {
			return err
		}
	case "pull_request":
		if err := validatePullRequestDiscoveryCandidate(repo, candidate); err != nil {
			return err
		}
	default:
		return errors.New("source_type must be default_branch or pull_request")
	}
	if candidate.TreeResolution == "RESOLVED_AUTHENTICATED_READ" && !validNonZeroBridgeGitSHA(candidate.TreeSHA) {
		return errors.New("resolved tree_sha must be a non-zero lowercase 40-character hex SHA")
	}
	return nil
}

func validateDiscoveryCandidateControls(candidate sourceDiscoveryCandidate) error {
	if candidate.AdmissionReady {
		return errors.New("admission_ready must remain false in a read-only discovery report")
	}
	if candidate.FreshnessCheck != "REQUIRED_BEFORE_EXECUTION" || candidate.EventDedupe != "REQUIRED_BY_CONSUMER" || candidate.WorkloadClassification != "REQUIRED_BEFORE_EXECUTION" {
		return errors.New("required downstream control markers are missing or changed")
	}
	if !validNonZeroBridgeGitSHA(candidate.HeadSHA) {
		return errors.New("head_sha must be a non-zero lowercase 40-character hex SHA")
	}
	return nil
}

func validateDefaultBranchDiscoveryCandidate(candidate sourceDiscoveryCandidate) error {
	if candidate.PullNumber != 0 {
		return errors.New("default_branch candidate must not carry a pull number")
	}
	if !strings.HasPrefix(candidate.Ref, "refs/heads/") || !domain.ValidFreshnessRef(candidate.Ref) {
		return errors.New("default_branch ref must be an exact conservative branch ref")
	}
	return nil
}

func validatePullRequestDiscoveryCandidate(repo string, candidate sourceDiscoveryCandidate) error {
	if candidate.PullNumber <= 0 {
		return errors.New("pull_request candidate requires a positive pull number")
	}
	if strings.HasPrefix(candidate.Ref, "refs/") || !domain.ValidFreshnessRef("refs/heads/"+candidate.Ref) {
		return errors.New("pull_request ref must be exact branch-name provenance")
	}
	if !exactNonEmptyContractString(candidate.BaseRef) || strings.HasPrefix(candidate.BaseRef, "refs/") || !domain.ValidFreshnessRef("refs/heads/"+candidate.BaseRef) {
		return errors.New("pull_request base_ref must be exact branch-name provenance")
	}
	if candidate.BaseSHA != "" && !validNonZeroBridgeGitSHA(candidate.BaseSHA) {
		return errors.New("pull_request base_sha must be exact non-zero lowercase provenance when present")
	}
	if candidate.SameRepository && candidate.BaseSHA == "" {
		return errors.New("same-repository pull_request base_sha exact provenance is required")
	}
	if candidate.TreeResolution != "RESOLVED_AUTHENTICATED_READ" {
		return nil
	}
	if !candidate.SameRepository {
		return errors.New("resolved pull_request candidate must be same-repository")
	}
	if !strings.EqualFold(candidate.HeadRepo, repo) {
		return errors.New("resolved pull_request head_repo must match the repository")
	}
	return nil
}

func directEventFromDiscovery(repository sourceDiscoveryRepository, candidate sourceDiscoveryCandidate) (directTriggerEvent, string, string) {
	repo := repository.Repository
	base := directTriggerEvent{
		Repo:                 repo,
		RepositoryVisibility: repository.Visibility,
		RepositoryPrivate:    repository.Private != nil && *repository.Private,
		HeadSHA:              candidate.HeadSHA,
		TreeSHA:              candidate.TreeSHA,
		DeliveryID:           fmt.Sprintf("discovery:%s:%s:%s", strings.ToLower(repo), candidate.SourceType, candidate.HeadSHA),
	}
	if candidate.TreeResolution != "RESOLVED_AUTHENTICATED_READ" {
		return base, "", "tree_resolution_blocked"
	}
	switch candidate.SourceType {
	case "default_branch":
		base.Event = "push"
		base.Ref = candidate.Ref
		base.FreshnessRef = candidate.Ref
		base.DeliveryID = fmt.Sprintf("discovery:%s:default_branch:%s:%s", strings.ToLower(repo), candidate.Ref, candidate.HeadSHA)
	case "pull_request":
		if !candidate.SameRepository || !strings.EqualFold(candidate.HeadRepo, repo) {
			return base, "", "fork_or_unknown_head"
		}
		base.Event = "pull_request"
		base.Action = discoveryObservedAction
		base.Ref = candidate.Ref
		base.BaseRef = candidate.BaseRef
		base.BaseSHA = candidate.BaseSHA
		base.PullNumber = candidate.PullNumber
		base.Draft = candidate.Draft
		base.FreshnessRef = "refs/heads/" + candidate.Ref
		base.DeliveryID = fmt.Sprintf("discovery:%s:pull_request:%d:%s", strings.ToLower(repo), candidate.PullNumber, candidate.HeadSHA)
	default:
		return base, "", "source_type_blocked"
	}
	return base, base.DeliveryID, ""
}

func discoveryCandidateDedupeKey(repo string, candidate sourceDiscoveryCandidate) string {
	sourceIdentity := candidate.Ref
	if candidate.SourceType == "pull_request" {
		sourceIdentity = fmt.Sprintf("pull/%d", candidate.PullNumber)
	}
	return strings.ToLower(repo) + "|" + candidate.SourceType + "|" + sourceIdentity + "|" + candidate.HeadSHA
}

func executeDiscoveryAdmissions(ctx context.Context, policy *canaryPolicy, report *sourceDiscoveryReport, resolver commitTreeResolver, classifier workflowClassifier, inventory *directRouteInventory, target string, client *httpclient.Client, stderr io.Writer) (dispatchDiscoveryReport, int) {
	out := dispatchDiscoveryReport{
		Kind:                "chef.bridge.discovery_admission",
		SchemaVersion:       "1.0",
		DiscoveryObservedAt: report.ObservedAt,
		Items:               []discoveryAdmissionItem{},
	}
	exitCode := 0
	seenCandidates := map[string]bool{}
	for _, repo := range report.Repositories {
		for _, candidate := range repo.Candidates {
			out.CandidatesSeen++
			event, provenanceID, blocked := directEventFromDiscovery(repo, candidate)
			candidateKey := discoveryCandidateDedupeKey(repo.Repository, candidate)
			if seenCandidates[candidateKey] {
				if blocked == "" {
					blocked = "duplicate_candidate"
				}
			} else {
				seenCandidates[candidateKey] = true
			}
			item := discoveryAdmissionItem{
				Repository:         repo.Repository,
				SourceType:         candidate.SourceType,
				Ref:                candidate.Ref,
				PullNumber:         candidate.PullNumber,
				HeadSHA:            candidate.HeadSHA,
				TreeSHA:            candidate.TreeSHA,
				SourceProvenanceID: provenanceID,
				BlockedReason:      blocked,
			}
			if blocked != "" {
				out.Items = append(out.Items, item)
				continue
			}
			out.CandidatesEligible++
			reports, code := executeDirectAdmissions(ctx, "dispatch-discovery", policy, event, resolver, classifier, inventory, target, client, stderr)
			item.Admissions = reports
			if code != 0 {
				exitCode = 1
			}
			out.Items = append(out.Items, item)
		}
	}
	return out, exitCode
}

type dispatchDiscoveryOptions struct {
	policyPath        string
	discoveryPath     string
	target            string
	githubAPIURL      string
	githubTokenFile   string
	routeInventory    string
	classifierCommand string
	timeout           time.Duration
}

func parseDispatchDiscoveryOptions(args []string, stderr io.Writer) (dispatchDiscoveryOptions, int) {
	opts := dispatchDiscoveryOptions{}
	fs := newFlagSet("dispatch-discovery", stderr)
	policyPath := fs.String("policy", "", "path to the Class-C canary selector policy JSON (required)")
	discoveryPath := fs.String("discovery", "", "path to ci-runners discovery report JSON ('-' reads stdin; required)")
	endpointFlag := fs.String("endpoint", "", "control-plane jobs endpoint or base URL (overrides "+envControlEndpoint+")")
	githubAPIURL := fs.String("github-api-url", "", "GitHub REST API base URL used to re-resolve exact commit trees (required)")
	githubTokenFile := fs.String("github-token-file", "", "file containing the GitHub API token used for exact tree readback (required)")
	routeInventory := fs.String("route-inventory", "", "path to the ci-runners inventory/workflow-routing.json contract mirror (required)")
	classifierCommand := fs.String("classifier-command", "", "absolute path to the ci-runners exact workflow classification command wrapper (required)")
	timeout := fs.Duration("control-timeout", 30*time.Second, "overall control and GitHub readback budget")
	if code := parseFlags(fs, args); code >= 0 {
		return opts, code
	}
	if fs.NArg() != 0 {
		warn(stderr, "chef-bridge dispatch-discovery: unexpected arguments: %v\n", fs.Args())
		return opts, 1
	}
	missing := []string{}
	for name, value := range map[string]string{
		"--policy":             *policyPath,
		"--discovery":          *discoveryPath,
		"--github-api-url":     strings.TrimSpace(*githubAPIURL),
		"--github-token-file":  strings.TrimSpace(*githubTokenFile),
		"--route-inventory":    strings.TrimSpace(*routeInventory),
		"--classifier-command": strings.TrimSpace(*classifierCommand),
	} {
		if value == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) != 0 {
		warn(stderr, "chef-bridge dispatch-discovery: missing required flags: %s\n", strings.Join(missing, ", "))
		return opts, 1
	}
	if !secureGitHubAPIURL(strings.TrimSpace(*githubAPIURL)) {
		warn(stderr, "chef-bridge dispatch-discovery: --github-api-url must use https, or http only on loopback for tests\n")
		return opts, 1
	}
	endpoint := strings.TrimSpace(*endpointFlag)
	if endpoint == "" {
		endpoint = os.Getenv(envControlEndpoint)
	}
	if endpoint == "" {
		warn(stderr, "chef-bridge dispatch-discovery: endpoint is required (set --endpoint or %s)\n", envControlEndpoint)
		return opts, 1
	}
	target, err := canonicalJobsEndpoint(endpoint)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-discovery: %v\n", err)
		return opts, 1
	}
	if *timeout <= 0 {
		warn(stderr, "chef-bridge dispatch-discovery: --control-timeout must be positive\n")
		return opts, 1
	}
	opts.policyPath = *policyPath
	opts.discoveryPath = *discoveryPath
	opts.target = target
	opts.githubAPIURL = strings.TrimSpace(*githubAPIURL)
	opts.githubTokenFile = strings.TrimSpace(*githubTokenFile)
	opts.routeInventory = strings.TrimSpace(*routeInventory)
	opts.classifierCommand = strings.TrimSpace(*classifierCommand)
	opts.timeout = *timeout
	return opts, -1
}

func cmdDispatchDiscovery(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	opts, code := parseDispatchDiscoveryOptions(args, stderr)
	if code >= 0 {
		return code
	}
	policy, err := loadCanaryPolicy(opts.policyPath)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-discovery: %v\n", err)
		return 1
	}
	report, err := loadSourceDiscoveryReport(opts.discoveryPath, stdin)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-discovery: %v\n", err)
		return 1
	}
	inventory, err := loadDirectRouteInventory(opts.routeInventory)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-discovery: %v\n", err)
		return 1
	}
	token, err := readWebhookSecretFile(opts.githubTokenFile)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-discovery: read github token file: %v\n", err)
		return 1
	}
	resolver, err := githubbridge.NewChecksClient(opts.githubAPIURL, string(token), version, opts.timeout)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-discovery: configure github commit tree resolver: %v\n", err)
		return 1
	}
	classifier, err := newCommandWorkflowClassifier(opts.classifierCommand, string(token))
	if err != nil {
		warn(stderr, "chef-bridge dispatch-discovery: configure workflow classifier: %v\n", err)
		return 1
	}
	client, err := newControlClient(opts.timeout)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-discovery: configure control client: %v\n", err)
		return 1
	}
	ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
	defer cancel()
	out, exitCode := executeDiscoveryAdmissions(ctx, policy, report, resolver, classifier, inventory, opts.target, client, stderr)
	data, err := json.Marshal(out)
	if err != nil {
		warn(stderr, "chef-bridge dispatch-discovery: encode report: %v\n", err)
		return 1
	}
	if _, err := stdout.Write(append(data, '\n')); err != nil {
		warn(stderr, "chef-bridge dispatch-discovery: write report: %v\n", err)
		return 1
	}
	return exitCode
}
