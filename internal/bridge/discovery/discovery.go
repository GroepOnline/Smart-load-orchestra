package discovery

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	bridgedirect "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/direct"
	bridgepolicy "github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"io"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	ciRunnersDiscoveryMode          = "READ_ONLY_SOURCE_DISCOVERY_NO_ADMISSION"
	ciRunnersDiscoverySchemaVersion = 1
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
	Repository   string                     `json:"repository"`
	RepositoryID int64                      `json:"repository_id"`
	Visibility   string                     `json:"visibility"`
	Private      *bool                      `json:"private"`
	Status       string                     `json:"status"`
	Errors       []string                   `json:"errors"`
	Candidates   []sourceDiscoveryCandidate `json:"candidates"`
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
	SameRepository         *bool  `json:"same_repository"`
	RepositoryID           int64  `json:"repository_id"`
	HeadRepo               string `json:"head_repo"`
	HeadRepoID             int64  `json:"head_repo_id"`
	BaseRepo               string `json:"base_repo"`
	BaseRepoID             int64  `json:"base_repo_id"`
	BaseRepositoryExact    *bool  `json:"base_repository_exact"`
	BaseRef                string `json:"base_ref"`
	BaseSHA                string `json:"base_sha"`
}

type discoveryAdmissionItem struct {
	Repository         string                               `json:"repository"`
	SourceType         string                               `json:"source_type"`
	Ref                string                               `json:"ref"`
	PullNumber         int                                  `json:"pull_number,omitempty"`
	HeadSHA            string                               `json:"head_sha"`
	TreeSHA            string                               `json:"tree_sha,omitempty"`
	SourceProvenanceID string                               `json:"source_provenance_id,omitempty"`
	BlockedReason      string                               `json:"blocked_reason,omitempty"`
	Admissions         []bridgedirect.DirectAdmissionReport `json:"admissions,omitempty"`
}

type dispatchDiscoveryReport struct {
	Kind                string                         `json:"kind"`
	SchemaVersion       string                         `json:"schema_version"`
	DiscoveryObservedAt string                         `json:"discovery_observed_at"`
	CandidatesSeen      int                            `json:"candidates_seen"`
	CandidatesEligible  int                            `json:"candidates_eligible"`
	Items               []discoveryAdmissionItem       `json:"items"`
	Reconciliation      *discoveryReconciliationReport `json:"reconciliation,omitempty"`
}

func loadSourceDiscoveryReport(path string, stdin io.Reader) (*sourceDiscoveryReport, error) {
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
	return parseSourceDiscoveryReport(data)
}

func parseSourceDiscoveryReport(data []byte) (*sourceDiscoveryReport, error) {
	if len(data) == 0 || len(data) > bridgepolicy.MaxDiscoveryReportBytes {
		return nil, errors.New("discovery report is empty or exceeds the bounded input size")
	}
	var report sourceDiscoveryReport
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&report); err != nil {
		return nil, fmt.Errorf("decode discovery report: %w", err)
	}
	var trailing struct{}
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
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
	seenRepositoryIDs := map[int64]string{}
	for _, repo := range report.Repositories {
		repoKey := strings.ToLower(repo.Repository)
		if seenRepositories[repoKey] {
			return fmt.Errorf("discovery repository %s is duplicated", repo.Repository)
		}
		seenRepositories[repoKey] = true
		if previous, exists := seenRepositoryIDs[repo.RepositoryID]; exists {
			return fmt.Errorf("discovery repository id %d is duplicated by %s and %s", repo.RepositoryID, previous, repo.Repository)
		}
		seenRepositoryIDs[repo.RepositoryID] = repo.Repository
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
		if !bridgepolicy.ExactNonEmptyContractString(control) || controls[control] {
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
	if _, _, err := bridgepolicy.SplitGitHubRepo(repo.Repository); err != nil {
		return fmt.Errorf("discovery repository %q is not canonical owner/repo: %w", repo.Repository, err)
	}
	if repo.RepositoryID <= 0 {
		return fmt.Errorf("discovery repository %s missing exact positive repository id", repo.Repository)
	}
	if err := validateDiscoveryRepositoryStatus(repo); err != nil {
		return err
	}
	if err := validateDiscoveryRepositoryMetadata(repo); err != nil {
		return err
	}
	seenCandidateIdentities := map[string]bool{}
	for _, candidate := range repo.Candidates {
		identity := candidate.SourceType + "|" + candidate.Ref
		if candidate.SourceType == "pull_request" {
			identity = fmt.Sprintf("%s|pull/%d", candidate.SourceType, candidate.PullNumber)
		}
		if seenCandidateIdentities[identity] {
			return fmt.Errorf("discovery repository %s has duplicate %s candidate identity", repo.Repository, identity)
		}
		seenCandidateIdentities[identity] = true
		if err := validateDiscoveryCandidate(repo, candidate); err != nil {
			return fmt.Errorf("discovery candidate %s %s: %w", repo.Repository, candidate.HeadSHA, err)
		}
	}
	return nil
}

func validateDiscoveryRepositoryStatus(repo sourceDiscoveryRepository) error {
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
	if repo.Status == "OBSERVED" && repo.Visibility != "private" && repo.Visibility != "internal" {
		return fmt.Errorf("discovery repository %s observed visibility %q is outside the private/internal scope", repo.Repository, repo.Visibility)
	}
	return nil
}

func validateDiscoveryRepositoryMetadata(repo sourceDiscoveryRepository) error {
	switch repo.Visibility {
	case "public", "private", "internal":
	default:
		return fmt.Errorf("discovery repository %s visibility %q is not exact provenance", repo.Repository, repo.Visibility)
	}
	if repo.Private == nil {
		return fmt.Errorf("discovery repository %s private boolean provenance is missing", repo.Repository)
	}
	if (repo.Visibility == "public") == *repo.Private {
		return fmt.Errorf("discovery repository %s visibility/private metadata is internally inconsistent", repo.Repository)
	}
	return nil
}

func validateDiscoveryCandidate(repo sourceDiscoveryRepository, candidate sourceDiscoveryCandidate) error {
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
	if candidate.TreeResolution == "RESOLVED_AUTHENTICATED_READ" && !bridgepolicy.ValidNonZeroBridgeGitSHA(candidate.TreeSHA) {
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
	if !bridgepolicy.ValidNonZeroBridgeGitSHA(candidate.HeadSHA) {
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

func validatePullRequestDiscoveryCandidate(repo sourceDiscoveryRepository, candidate sourceDiscoveryCandidate) error {
	if err := validatePullRequestDiscoveryProvenance(repo, candidate); err != nil {
		return err
	}
	if err := validatePullRequestDiscoveryRepoIdentity(repo, candidate); err != nil {
		return err
	}
	if *candidate.SameRepository && candidate.BaseSHA == "" {
		return errors.New("same-repository pull_request base_sha exact provenance is required")
	}
	if candidate.TreeResolution != "RESOLVED_AUTHENTICATED_READ" {
		return nil
	}
	if !*candidate.SameRepository {
		return errors.New("resolved pull_request candidate must be same-repository")
	}
	return nil
}

func validatePullRequestDiscoveryProvenance(repo sourceDiscoveryRepository, candidate sourceDiscoveryCandidate) error {
	if candidate.PullNumber <= 0 {
		return errors.New("pull_request candidate requires a positive pull number")
	}
	if !bridgepolicy.ExactNonEmptyContractString(candidate.Ref) || strings.HasPrefix(candidate.Ref, "refs/") || !domain.ValidFreshnessRef("refs/heads/"+candidate.Ref) {
		return errors.New("pull_request ref must be exact branch-name provenance")
	}
	if candidate.Draft == nil {
		return errors.New("pull_request draft boolean provenance is required")
	}
	if candidate.SameRepository == nil || candidate.BaseRepositoryExact == nil {
		return errors.New("pull_request repository equality boolean provenance is required")
	}
	if candidate.RepositoryID <= 0 || candidate.RepositoryID != repo.RepositoryID {
		return errors.New("pull_request repository_id must equal exact repository identity")
	}
	if !bridgepolicy.ExactNonEmptyContractString(candidate.BaseRef) || strings.HasPrefix(candidate.BaseRef, "refs/") || !domain.ValidFreshnessRef("refs/heads/"+candidate.BaseRef) {
		return errors.New("pull_request base_ref must be exact branch-name provenance")
	}
	if candidate.BaseSHA != "" && !bridgepolicy.ValidNonZeroBridgeGitSHA(candidate.BaseSHA) {
		return errors.New("pull_request base_sha must be exact non-zero lowercase provenance when present")
	}
	return nil
}

func validatePullRequestDiscoveryRepoIdentity(repo sourceDiscoveryRepository, candidate sourceDiscoveryCandidate) error {
	if _, _, err := bridgepolicy.SplitGitHubRepo(candidate.HeadRepo); err != nil {
		return fmt.Errorf("pull_request head_repo is not exact repository identity: %w", err)
	}
	if _, _, err := bridgepolicy.SplitGitHubRepo(candidate.BaseRepo); err != nil {
		return fmt.Errorf("pull_request base_repo is not exact repository identity: %w", err)
	}
	if candidate.HeadRepoID <= 0 || candidate.BaseRepoID <= 0 {
		return errors.New("pull_request head/base repository ids must be positive exact provenance")
	}
	baseExact := strings.EqualFold(candidate.BaseRepo, repo.Repository) && candidate.BaseRepoID == repo.RepositoryID
	if !baseExact || !*candidate.BaseRepositoryExact {
		return errors.New("pull_request base repository must exactly match discovery repository identity")
	}
	headNameMatches := strings.EqualFold(candidate.HeadRepo, repo.Repository)
	if headNameMatches && candidate.HeadRepoID != repo.RepositoryID {
		return errors.New("same-name pull_request head repository id contradicts discovery repository identity")
	}
	headExact := headNameMatches && candidate.HeadRepoID == repo.RepositoryID
	if *candidate.SameRepository != headExact {
		return errors.New("pull_request same_repository evidence is inconsistent with exact repository ids")
	}
	return nil
}
