package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/bridge/policy"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	githubbridge "github.com/GroepOnline/Smart-load-orchestra/internal/github"
)

const workloadCatalogAuditSchemaVersion = "1.0"

var errPortableSelectorCommandMissing = errors.New("workflow job has no unique exact portable single-line selector command")

type workloadCatalogInput struct {
	CatalogVersion string                       `json:"catalog_version"`
	Workloads      []workloadCatalogInputRecord `json:"workloads"`
	WorkloadShards []workloadCatalogShardInput  `json:"workload_shards"`
}

type workloadCatalogShardInput struct {
	Path          string `json:"path"`
	WorkloadCount int    `json:"workload_count"`
	SHA256        string `json:"sha256"`
}

type workloadCatalogInputRecord struct {
	Fit                 string          `json:"fit"`
	Repo                string          `json:"repo"`
	WorkflowName        string          `json:"workflow_name"`
	WorkflowPath        string          `json:"workflow_path"`
	JobID               string          `json:"job_id"`
	Language            string          `json:"language"`
	Arch                string          `json:"arch"`
	RunsOn              json.RawMessage `json:"runs_on"`
	OrchestratorMapping json.RawMessage `json:"orchestrator_mapping"`
	SourceCommitSHA     string          `json:"source_commit_sha"`
	SourceTreeSHA       string          `json:"source_tree_sha"`
}

type workloadCatalogAuditReport struct {
	SchemaVersion  string                       `json:"schema_version"`
	Scope          string                       `json:"scope"`
	CatalogVersion string                       `json:"catalog_version"`
	Counts         workloadCatalogAuditCounts   `json:"counts"`
	Workloads      []workloadCatalogAuditRecord `json:"workloads"`
}

type workloadCatalogAuditCounts struct {
	CatalogRecords       int `json:"catalog_records"`
	Input                int `json:"input"`
	PortableCandidates   int `json:"portable_candidates"`
	BindingBlocked       int `json:"binding_blocked"`
	ResolutionUnverified int `json:"resolution_unverified"`
	CatalogInputInvalid  int `json:"catalog_input_invalid"`
}

type workloadCatalogAuditRecord struct {
	Repo                   string                              `json:"repo"`
	WorkflowName           string                              `json:"workflow_name,omitempty"`
	WorkflowPath           string                              `json:"workflow_path"`
	JobID                  string                              `json:"job_id"`
	Language               string                              `json:"language,omitempty"`
	Arch                   string                              `json:"arch,omitempty"`
	RunsOn                 json.RawMessage                     `json:"runs_on,omitempty"`
	OrchestratorMapping    json.RawMessage                     `json:"orchestrator_mapping,omitempty"`
	SourceCommitSHA        string                              `json:"source_commit_sha"`
	SourceTreeSHA          string                              `json:"source_tree_sha"`
	Status                 string                              `json:"status"`
	Blocker                string                              `json:"blocker,omitempty"`
	WorkflowBlobSHA        string                              `json:"workflow_blob_sha,omitempty"`
	SelectorCommand        string                              `json:"selector_command,omitempty"`
	SelectorCandidateCount int                                 `json:"selector_candidate_count,omitempty"`
	RunStepCount           int                                 `json:"run_step_count,omitempty"`
	ExecutionTimeoutSec    *int64                              `json:"execution_timeout_sec,omitempty"`
	CheckoutFetchDepth     *int64                              `json:"checkout_fetch_depth,omitempty"`
	ToolchainRequirements  []domain.ImpactToolchainRequirement `json:"toolchain_requirements,omitempty"`
	SecondaryCheckouts     []domain.ImpactSecondaryCheckout    `json:"secondary_checkouts,omitempty"`
}

type PortableWorkflowJobAudit struct {
	SelectorCommand        string
	selectorCandidateCount int
	RunStepCount           int
	ExecutionTimeoutSec    *int64
	CheckoutFetchDepth     int64
	ToolchainRequirements  []domain.ImpactToolchainRequirement
	SecondaryCheckouts     []domain.ImpactSecondaryCheckout
}

func auditPortableWorkflowJob(content []byte, jobID string) (PortableWorkflowJobAudit, error) {
	return auditPortableWorkflowJobWithFileResolver(content, jobID, nil)
}

func auditPortableWorkflowJobWithFileResolver(content []byte, jobID string, fileResolver portableWorkflowFileResolver) (PortableWorkflowJobAudit, error) {
	return AuditPortableWorkflowJobWithSecondaryResolver(content, jobID, fileResolver, nil)
}

func AuditPortableWorkflowJobWithSecondaryResolver(content []byte, jobID string, fileResolver portableWorkflowFileResolver, secondaryResolver PortableWorkflowSecondaryResolver) (PortableWorkflowJobAudit, error) {
	if len(content) == 0 || len(content) > maxWorkflowBindingBlobBytes {
		return PortableWorkflowJobAudit{}, errors.New("workflow blob content is empty or exceeds the bounded workflow size")
	}
	_, steps, inheritedEnv, timeoutSec, err := parsePortableWorkflowJob(content, jobID)
	if err != nil {
		return PortableWorkflowJobAudit{}, err
	}
	derivation, err := derivePortableWorkflowRunScripts(steps, inheritedEnv, fileResolver, secondaryResolver)
	if err != nil {
		return PortableWorkflowJobAudit{}, err
	}
	scripts := derivation.scripts
	requirements := derivation.requirements
	checkoutFetchDepth := derivation.checkoutFetchDepth
	secondaryCheckouts := derivation.secondaryCheckouts
	occurrences := map[string]int{}
	for _, script := range scripts {
		if exactPortableCommandString(script.Script) {
			occurrences[script.Script]++
		}
	}
	candidates := make([]string, 0, len(scripts))
	for _, script := range scripts {
		if occurrences[script.Script] == 1 {
			candidates = append(candidates, script.Script)
		}
	}
	if len(candidates) == 0 {
		return PortableWorkflowJobAudit{}, errPortableSelectorCommandMissing
	}
	return PortableWorkflowJobAudit{
		SelectorCommand:        candidates[0],
		selectorCandidateCount: len(candidates),
		RunStepCount:           len(scripts),
		ExecutionTimeoutSec:    timeoutSec,
		CheckoutFetchDepth:     checkoutFetchDepth,
		ToolchainRequirements:  requirements,
		SecondaryCheckouts:     secondaryCheckouts,
	}, nil
}

func readWorkloadCatalogInput(catalogPath string) (workloadCatalogInput, error) {
	var input workloadCatalogInput
	raw, err := os.ReadFile(catalogPath)
	if err != nil {
		return input, fmt.Errorf("read workload catalog: %w", err)
	}
	if err := json.Unmarshal(raw, &input); err != nil {
		return input, fmt.Errorf("parse workload catalog: %w", err)
	}
	if len(input.Workloads) != 0 {
		return input, nil
	}
	if len(input.WorkloadShards) == 0 {
		return input, nil
	}
	rows := make([]workloadCatalogInputRecord, 0)
	for index, shard := range input.WorkloadShards {
		if shard.Path == "" || filepath.IsAbs(shard.Path) {
			return input, fmt.Errorf("workload shard %d path is empty or absolute", index)
		}
		cleanPath := filepath.Clean(shard.Path)
		if cleanPath == ".." || strings.HasPrefix(cleanPath, "../") {
			return input, fmt.Errorf("workload shard %d path escapes the catalog directory", index)
		}
		payload, err := os.ReadFile(filepath.Join(filepath.Dir(catalogPath), cleanPath))
		if err != nil {
			return input, fmt.Errorf("read workload shard %q: %w", shard.Path, err)
		}
		actualSHA256 := fmt.Sprintf("%x", sha256.Sum256(payload))
		if shard.SHA256 != actualSHA256 {
			return input, fmt.Errorf("workload shard %q sha256 mismatch: expected %q, got %q", shard.Path, shard.SHA256, actualSHA256)
		}
		var shardRows []workloadCatalogInputRecord
		if err := json.Unmarshal(payload, &shardRows); err != nil {
			return input, fmt.Errorf("parse workload shard %q: %w", shard.Path, err)
		}
		if shard.WorkloadCount != len(shardRows) {
			return input, fmt.Errorf("workload shard %q workload_count %d does not match rows length %d", shard.Path, shard.WorkloadCount, len(shardRows))
		}
		rows = append(rows, shardRows...)
	}
	input.Workloads = rows
	return input, nil
}

func auditWorkloadCatalog(ctx context.Context, catalogPath, fit string, resolver policy.CommitTreeResolver) (workloadCatalogAuditReport, error) {
	if resolver == nil {
		return workloadCatalogAuditReport{}, policy.ErrTreeResolverMissing
	}
	if fit == "" || strings.ContainsAny(fit, "\x00\r\n") {
		return workloadCatalogAuditReport{}, errors.New("catalog fit filter is empty or malformed")
	}
	input, err := readWorkloadCatalogInput(catalogPath)
	if err != nil {
		return workloadCatalogAuditReport{}, err
	}
	if input.CatalogVersion == "" || len(input.Workloads) == 0 {
		return workloadCatalogAuditReport{}, errors.New("workload catalog lacks catalog_version or workloads")
	}
	report := workloadCatalogAuditReport{
		SchemaVersion:  workloadCatalogAuditSchemaVersion,
		Scope:          "portable_binding_only_not_admission_authorization",
		CatalogVersion: input.CatalogVersion,
		Counts:         workloadCatalogAuditCounts{CatalogRecords: len(input.Workloads)},
		Workloads:      make([]workloadCatalogAuditRecord, 0),
	}
	for _, workload := range input.Workloads {
		if workload.Fit != fit {
			continue
		}
		report.Counts.Input++
		record := workloadCatalogAuditRecord{
			Repo:                workload.Repo,
			WorkflowName:        workload.WorkflowName,
			WorkflowPath:        workload.WorkflowPath,
			JobID:               workload.JobID,
			Language:            workload.Language,
			Arch:                workload.Arch,
			RunsOn:              workload.RunsOn,
			OrchestratorMapping: workload.OrchestratorMapping,
			SourceCommitSHA:     workload.SourceCommitSHA,
			SourceTreeSHA:       workload.SourceTreeSHA,
		}
		auditCatalogWorkload(ctx, resolver, workload, &record)
		switch record.Status {
		case "portable_candidate":
			report.Counts.PortableCandidates++
		case "binding_blocked":
			report.Counts.BindingBlocked++
		case "resolution_unverified":
			report.Counts.ResolutionUnverified++
		case "catalog_input_invalid":
			report.Counts.CatalogInputInvalid++
		default:
			return workloadCatalogAuditReport{}, fmt.Errorf("catalog audit produced unknown status %q", record.Status)
		}
		report.Workloads = append(report.Workloads, record)
	}
	return report, nil
}

func auditCatalogWorkload(ctx context.Context, resolver policy.CommitTreeResolver, workload workloadCatalogInputRecord, record *workloadCatalogAuditRecord) {
	owner, repo, err := policy.SplitGitHubRepo(workload.Repo)
	if err != nil || !domain.ValidImpactWorkflowPath(workload.WorkflowPath) || workload.JobID == "" || !validSHA1Hex(workload.SourceCommitSHA) || !validSHA1Hex(workload.SourceTreeSHA) {
		record.Status = "catalog_input_invalid"
		record.Blocker = "repo, workflow path, job id or exact source identity is malformed"
		return
	}
	treeSHA, err := resolver.GetCommitTree(ctx, owner, repo, workload.SourceCommitSHA)
	if err != nil || treeSHA != workload.SourceTreeSHA {
		record.Status = "resolution_unverified"
		record.Blocker = "exact source commit tree could not be verified"
		return
	}
	content, blobSHA, err := resolver.GetFileContent(ctx, owner, repo, workload.WorkflowPath, workload.SourceCommitSHA)
	if err != nil {
		record.Status = "resolution_unverified"
		record.Blocker = "exact workflow blob could not be resolved"
		return
	}
	if !validSHA1Hex(blobSHA) || gitBlobSHA1(content) != blobSHA {
		record.Status = "resolution_unverified"
		record.Blocker = "workflow blob content does not match its exact blob identity"
		return
	}
	fileResolver := func(path string) ([]byte, string, error) {
		return resolver.GetFileContent(ctx, owner, repo, path, workload.SourceCommitSHA)
	}
	audit, err := AuditPortableWorkflowJobWithSecondaryResolver(content, workload.JobID, fileResolver, PortableWorkflowSecondaryResolverForGitHub(ctx, resolver))
	record.WorkflowBlobSHA = blobSHA
	if err != nil {
		if errors.Is(err, ErrWorkflowCommandBindingUnverified) {
			record.Status = "resolution_unverified"
		} else {
			record.Status = "binding_blocked"
		}
		record.Blocker = err.Error()
		return
	}
	record.Status = "portable_candidate"
	record.SelectorCommand = audit.SelectorCommand
	record.SelectorCandidateCount = audit.selectorCandidateCount
	record.RunStepCount = audit.RunStepCount
	record.ExecutionTimeoutSec = audit.ExecutionTimeoutSec
	checkoutFetchDepth := audit.CheckoutFetchDepth
	record.CheckoutFetchDepth = &checkoutFetchDepth
	record.ToolchainRequirements = audit.ToolchainRequirements
	record.SecondaryCheckouts = audit.SecondaryCheckouts
}

func encodeWorkloadCatalogAuditReport(report workloadCatalogAuditReport) ([]byte, error) {
	out, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(out, '\n'), nil
}

func writeWorkloadCatalogAuditReport(path string, report workloadCatalogAuditReport, stdout io.Writer) error {
	out, err := encodeWorkloadCatalogAuditReport(report)
	if err != nil {
		return err
	}
	if path == "" {
		_, err := stdout.Write(out)
		return err
	}
	if err := os.WriteFile(path, out, 0o600); err != nil {
		return err
	}
	return os.Chmod(path, 0o600)
}

func CmdAuditWorkloadCatalog(args []string, stdout, stderr io.Writer) int {
	fs := control.NewFlagSet("audit-workload-catalog", stderr)
	catalogPath := fs.String("catalog", "", "path to the CI-03 workload catalog JSON (required)")
	fit := fs.String("fit", "go-candidate", "catalog fit bucket to audit")
	outputPath := fs.String("output", "", "write the machine-readable audit report to this path instead of stdout")
	githubAPIURL := fs.String("github-api-url", "", "GitHub API base URL (required)")
	githubTokenFile := fs.String("github-token-file", "", "least-privilege GitHub token file (required)")
	httpTimeout := fs.Duration("http-timeout", 30*time.Second, "GitHub resolver timeout")
	if code := control.ParseFlags(fs, args); code >= 0 {
		return code
	}
	if fs.NArg() != 0 {
		control.Warn(stderr, "chef-bridge audit-workload-catalog: unexpected arguments: %v\n", fs.Args())
		return 1
	}
	if *catalogPath == "" || *githubAPIURL == "" || *githubTokenFile == "" {
		control.Warn(stderr, "chef-bridge audit-workload-catalog: --catalog, --github-api-url and --github-token-file are required\n")
		return 1
	}
	if *httpTimeout <= 0 {
		control.Warn(stderr, "chef-bridge audit-workload-catalog: --http-timeout must be positive\n")
		return 1
	}
	token, err := control.ReadSecretFile(*githubTokenFile)
	if err != nil {
		control.Warn(stderr, "chef-bridge audit-workload-catalog: read github token file: %v\n", err)
		return 1
	}
	resolver, err := githubbridge.NewChecksClient(*githubAPIURL, string(token), control.Version(), *httpTimeout)
	if err != nil {
		control.Warn(stderr, "chef-bridge audit-workload-catalog: configure github resolver: %v\n", err)
		return 1
	}
	report, err := auditWorkloadCatalog(context.Background(), *catalogPath, *fit, resolver)
	if err != nil {
		control.Warn(stderr, "chef-bridge audit-workload-catalog: %v\n", err)
		return 1
	}
	if err := writeWorkloadCatalogAuditReport(*outputPath, report, stdout); err != nil {
		control.Warn(stderr, "chef-bridge audit-workload-catalog: write report: %v\n", err)
		return 1
	}
	return 0
}
