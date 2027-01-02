// Command slo-tool provides native Go CI, release, and hygiene tooling for Smart Load Orchestra.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/hygiene"
	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/release"
	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/semvertool"
	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/testperf"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

type subcommandFunc func(args []string, stdin io.Reader, stdout, stderr io.Writer) int

var subcommands = map[string]subcommandFunc{
	"next-semver":                        runNextSemVer,
	"release-evidence":                   runReleaseEvidence,
	"write-milestone-evidence":           func(a []string, _ io.Reader, _, e io.Writer) int { return runWriteMilestoneEvidence(a, e) },
	"sort-workflow-runs":                 runSortWorkflowRuns,
	"ghcr-check-tags":                    func(a []string, _ io.Reader, _, e io.Writer) int { return runGHCRCheckTags(a, e) },
	"check-attestations":                 func(a []string, _ io.Reader, _, e io.Writer) int { return runCheckAttestations(a, e) },
	"check-release-workflow-eligibility": func(a []string, i io.Reader, _, e io.Writer) int { return runCheckReleaseWorkflowEligibility(a, i, e) },
	"write-target-source-receipt":        func(a []string, _ io.Reader, _, e io.Writer) int { return runWriteTargetSourceReceipt(a, e) },
	"write-m4-staging-handoff":           func(a []string, _ io.Reader, _, e io.Writer) int { return runWriteM4StagingHandoff(a, e) },
	"highest-stable":                     runHighestStable,
	"extract-image-digest":               func(a []string, _ io.Reader, o, e io.Writer) int { return runExtractImageDigest(a, o, e) },
	"check-workflow-perms":               func(a []string, _ io.Reader, _, e io.Writer) int { return runCheckWorkflowPerms(a, e) },
	"check-no-new-python":                func(a []string, _ io.Reader, _, e io.Writer) int { return runCheckNoNewPython(a, e) },
	"check-curl-hygiene":                 func(a []string, _ io.Reader, _, e io.Writer) int { return runCheckCurlHygiene(a, e) },
	"test-perf-report":                   func(a []string, _ io.Reader, o, e io.Writer) int { return runTestPerfReport(a, o, e) },
	"bench-report":                       func(a []string, _ io.Reader, o, e io.Writer) int { return runBenchReport(a, o, e) },
	"generate-httpapi-tests":             func(a []string, _ io.Reader, o, e io.Writer) int { return runGenerateHTTPAPITests(a, o, e) },
	"generate-control-crud-adapters":     func(a []string, _ io.Reader, o, e io.Writer) int { return runGenerateControlCRUDAdapters(a, o, e) },
	"generate-mcp-tools":                 func(a []string, _ io.Reader, o, e io.Writer) int { return runGenerateMCPTools(a, o, e) },
	"check-surface-parity":               func(a []string, _ io.Reader, o, e io.Writer) int { return runCheckSurfaceParity(a, o, e) },
	"bench-dispatch-truncated":           func(a []string, _ io.Reader, o, e io.Writer) int { return runBenchDispatchTruncated(a, o, e) },
	"ci03-workload-scan":                 func(a []string, _ io.Reader, o, e io.Writer) int { return runCI03WorkloadScan(a, o, e) },
	"check-ci03-catalog":                 func(a []string, _ io.Reader, o, e io.Writer) int { return runCheckCI03Catalog(a, o, e) },
	"check-ci03-shadow-canary":           func(a []string, _ io.Reader, o, e io.Writer) int { return runCheckCI03ShadowCanary(a, o, e) },
	"check-ci03-shadow-coverage":         func(a []string, _ io.Reader, o, e io.Writer) int { return runCheckCI03ShadowCoverage(a, o, e) },
	"generate-ci03-shadow-fixtures":      func(a []string, _ io.Reader, o, e io.Writer) int { return runGenerateCI03ShadowFixtures(a, o, e) },
	"sentinel-classify":                  func(a []string, _ io.Reader, o, e io.Writer) int { return runSentinelClassify(a, o, e) },
	"sentinel-collect":                   func(a []string, _ io.Reader, o, e io.Writer) int { return runSentinelCollect(a, o, e) },
	"sentinel-summary":                   func(a []string, _ io.Reader, _, e io.Writer) int { return runSentinelSummary(a, e) },
	"sync-meta":                          func(a []string, i io.Reader, _, e io.Writer) int { return runSyncMeta(a, i, e) },
	"sync-linear":                        func(a []string, _ io.Reader, o, e io.Writer) int { return runSyncLinear(a, o, e) },
	"sync-notion":                        func(a []string, _ io.Reader, o, e io.Writer) int { return runSyncNotion(a, o, e) },
	"sync-report":                        func(a []string, _ io.Reader, _, e io.Writer) int { return runSyncReport(a, e) },
	"learn":                              func(a []string, _ io.Reader, o, e io.Writer) int { return runLearn(a, o, e) },
	"cloud-chrome":                       func(a []string, _ io.Reader, o, e io.Writer) int { return runCloudChrome(a, o, e) },
	"verify-gate":                        func(a []string, _ io.Reader, o, e io.Writer) int { return runVerifyGate(a, o, e) },
	"load-lua-scripts":                   func(a []string, _ io.Reader, o, e io.Writer) int { return runLoadLuaScripts(a, o, e) },
	"deploy":                             func(a []string, _ io.Reader, o, e io.Writer) int { return runDeploy(a, o, e) },
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}
	cmd, rest := args[0], args[1:]
	if cmd == "-h" || cmd == "--help" || cmd == "help" {
		printUsage(stdout)
		return 0
	}
	handler, ok := subcommands[cmd]
	if !ok {
		_, _ = fmt.Fprintf(stderr, "slo-tool: unknown subcommand %q\n", cmd)
		printUsage(stderr)
		return 2
	}
	return handler(rest, stdin, stdout, stderr)
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "Usage: slo-tool <subcommand> [flags]")
	_, _ = fmt.Fprintln(w, "Subcommands:")
	_, _ = fmt.Fprintln(w, "  next-semver                    Compute next SemVer tag from Conventional Commits")
	_, _ = fmt.Fprintln(w, "  release-evidence               Validate release check-runs or milestone evidence")
	_, _ = fmt.Fprintln(w, "  write-milestone-evidence       Write canonical milestone-evidence.json")
	_, _ = fmt.Fprintln(w, "  sort-workflow-runs             Sort GitHub workflow runs JSONL newest-first")
	_, _ = fmt.Fprintln(w, "  ghcr-check-tags                Verify required GHCR OCI image tags exist")
	_, _ = fmt.Fprintln(w, "  check-attestations                 Verify SLSA provenance attestations for release assets and OCI digests")
	_, _ = fmt.Fprintln(w, "  check-release-workflow-eligibility Verify a tagged release.yml enforces immutable tag-ref source binding")
	_, _ = fmt.Fprintln(w, "  write-target-source-receipt        Write a canonical legacy default-branch target-source receipt JSON")
	_, _ = fmt.Fprintln(w, "  write-m4-staging-handoff           Verify published M4 release/OCI provenance and write M4 staging handoff JSON")
	_, _ = fmt.Fprintln(w, "  highest-stable                 Check if version is the highest stable SemVer tag")
	_, _ = fmt.Fprintln(w, "  extract-image-digest           Extract containerimage.digest from buildx metadata")
	_, _ = fmt.Fprintln(w, "  check-workflow-perms           Fail if workflows declare top-level write permissions")
	_, _ = fmt.Fprintln(w, "  check-no-new-python            Enforce no-new-Python ratchet across files and workflows")
	_, _ = fmt.Fprintln(w, "  check-curl-hygiene             Fail if GNUmakefile, actions, workflows, or tools invoke curl without --retry and --max-time")
	_, _ = fmt.Fprintln(w, "  test-perf-report               Summarize go test -json output and slowest tests")
	_, _ = fmt.Fprintln(w, "  bench-report                   Run Go benchmarks across Orchestra planes and summarize ns/op, B/op, allocs/op")
	_, _ = fmt.Fprintln(w, "  generate-httpapi-tests         Generate HTTP API server wrapper tests")
	_, _ = fmt.Fprintln(w, "  generate-control-crud-adapters Generate control plane CRUD adapters and tests")
	_, _ = fmt.Fprintln(w, "  generate-mcp-tools             Generate modular MCP tool registrations from OpenAPI and surface manifest")
	_, _ = fmt.Fprintln(w, "  check-surface-parity           Verify OpenAPI control operations against MCP and chef-cli coverage")
	_, _ = fmt.Fprintln(w, "  bench-dispatch-truncated       Measure median wall time for dispatch truncation test")
	_, _ = fmt.Fprintln(w, "  ci03-workload-scan             Scan candidate repos for CI-03 workload catalog")
	_, _ = fmt.Fprintln(w, "  check-ci03-catalog             Validate CI-03 sharded workload catalog")
	_, _ = fmt.Fprintln(w, "  check-ci03-shadow-canary       Validate CI-03 shadow cohort and canary policy alignment")
	_, _ = fmt.Fprintln(w, "  check-ci03-shadow-coverage     Validate CI-03 shadow required-gate coverage")
	_, _ = fmt.Fprintln(w, "  generate-ci03-shadow-fixtures  Generate or validate CI-03 shadow parity fixtures")
	_, _ = fmt.Fprintln(w, "  sentinel-classify              Fail-open draft-PR verification sentinel classifier")
	_, _ = fmt.Fprintln(w, "  sentinel-collect               Collect workflow, dispatch, and Sentry error events")
	_, _ = fmt.Fprintln(w, "  sentinel-summary               Publish error-to-insight Markdown job summary")
	_, _ = fmt.Fprintln(w, "  sync-meta                      Extract GitHub event metadata and Linear issue IDs")
	_, _ = fmt.Fprintln(w, "  sync-linear                    Post status comments to referenced Linear issues")
	_, _ = fmt.Fprintln(w, "  sync-notion                    Append changelog entry to Notion spec page")
	_, _ = fmt.Fprintln(w, "  sync-report                    Report Linear/Notion sync outcome and rerun guard")
	_, _ = fmt.Fprintln(w, "  learn                          Manage two-layer CHANGELOG / LEARNED / operations.log")
	_, _ = fmt.Fprintln(w, "  load-lua-scripts               Pre-warm Valkey with composed embedded Lua scripts or write them to disk")
	_, _ = fmt.Fprintln(w, "  cloud-chrome                   Manage persistent Chrome profiles for cloud agents")
	_, _ = fmt.Fprintln(w, "  verify-gate                    Run fail-closed local CI parity gate and receipts")
	_, _ = fmt.Fprintln(w, "  deploy                         Verify OCI images, render Valkey ACL/env, and drive blue-green Compose rollouts")
}

func newFlagSet(name string, stderr io.Writer) *pflag.FlagSet {
	fs := pflag.NewFlagSet(name, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

func parseFlags(fs *pflag.FlagSet, args []string) (int, bool) {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return 0, false
		}
		return 2, false
	}
	return 0, true
}

func runNextSemVer(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := newFlagSet("next-semver", stderr)
	latestTag := fs.String("latest-tag", "", "Most recent reachable v* SemVer tag")
	prerelease := fs.String("prerelease", "", "Optional explicit prerelease suffix override")
	fullMessages := fs.Bool("full-messages", false, "Read NUL-separated full commit messages")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if *latestTag == "" {
		_, _ = fmt.Fprintln(stderr, "next-semver: --latest-tag is required")
		return 2
	}
	raw, err := io.ReadAll(stdin)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "next-semver: read stdin: %v\n", err)
		return 2
	}
	var messages []string
	if *fullMessages {
		messages = strings.Split(string(raw), "\x00")
	} else {
		messages = strings.Split(string(raw), "\n")
	}
	nextTag, err := semvertool.ComputeNext(*latestTag, messages, *prerelease)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "next-semver: %v\n", err)
		return 2
	}
	if nextTag != "" {
		_, _ = fmt.Fprintln(stdout, nextTag)
	}
	return 0
}

func countTrue(flags ...bool) int {
	n := 0
	for _, f := range flags {
		if f {
			n++
		}
	}
	return n
}

func runReleaseEvidence(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := newFlagSet("release-evidence", stderr)
	targetSHA := fs.String("target-sha", "", "Target commit SHA")
	checkRuns := fs.Bool("check-runs", false, "Validate required check runs from stdin JSONL")
	checkPending := fs.Bool("check-runs-pending", false, "Exit 1 on terminal check-run failure, 0 if pending/green")
	evidencePath := fs.String("evidence", "", "Path to milestone-evidence.json")
	apiFallback := fs.Bool("api-fallback", false, "Validate a candidate push verify.yml run from GitHub API JSONL without an artifact")
	workflowRunsPath := fs.String("workflow-runs", "", "Path to verify.yml workflow runs JSONL (required with --api-fallback)")
	runJobsPath := fs.String("run-jobs", "", "Path to workflow run jobs JSONL (required with --api-fallback)")
	commitProfile := fs.String("commit-profile", "", "Cumulative milestone profile derived from GNUmakefile at --target-sha (required with --api-fallback)")
	runID := fs.Int64("run-id", -1, "Verification workflow run ID")
	expectedProfile := fs.String("expected-profile", "", "Expected cumulative milestone profile (m0..m4)")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if *targetSHA == "" {
		_, _ = fmt.Fprintln(stderr, "release-evidence: --target-sha is required")
		return 2
	}
	if countTrue(*checkRuns, *checkPending, *evidencePath != "", *apiFallback) != 1 {
		_, _ = fmt.Fprintln(stderr, "release-evidence: specify exactly one of --check-runs, --check-runs-pending, --evidence, or --api-fallback")
		return 2
	}
	if *checkRuns {
		return release.CheckRuns(*targetSHA, stdin, stdout, stderr)
	}
	if *checkPending {
		return release.CheckRunsPending(*targetSHA, stdin, stderr)
	}
	if *apiFallback {
		if !fs.Changed("run-id") || *runID <= 0 || *workflowRunsPath == "" || *runJobsPath == "" || *commitProfile == "" {
			_, _ = fmt.Fprintln(stderr, "release-evidence: --run-id, --workflow-runs, --run-jobs, and --commit-profile are required with --api-fallback")
			return 2
		}
		return release.ValidateAPIFallback(*workflowRunsPath, *runJobsPath, *targetSHA, *runID, *commitProfile, *expectedProfile, stdout, stderr)
	}
	if !fs.Changed("run-id") {
		_, _ = fmt.Fprintln(stderr, "release-evidence: --run-id is required with --evidence")
		return 2
	}
	return release.ValidateEvidence(*evidencePath, *targetSHA, *runID, *expectedProfile, stdout, stderr)
}

func runWriteMilestoneEvidence(args []string, stderr io.Writer) int {
	fs := newFlagSet("write-milestone-evidence", stderr)
	output := fs.String("output", "", "Destination JSON file path")
	profile := fs.String("profile", "", "Active milestone profile (m0..m4)")
	sha := fs.String("sha", "", "Head commit SHA")
	runID := fs.Int64("run-id", 0, "GitHub Actions run ID")
	runAttempt := fs.Int64("run-attempt", 1, "GitHub Actions run attempt")
	workflowURL := fs.String("workflow-url", "", "GitHub Actions workflow run URL")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if *output == "" || *profile == "" || *sha == "" || *runID <= 0 || *workflowURL == "" {
		_, _ = fmt.Fprintln(stderr, "write-milestone-evidence: --output, --profile, --sha, --run-id, and --workflow-url are required")
		return 2
	}
	if err := release.WriteMilestoneEvidence(*output, *profile, *sha, *runID, *runAttempt, *workflowURL); err != nil {
		_, _ = fmt.Fprintf(stderr, "write-milestone-evidence: %v\n", err)
		return 1
	}
	return 0
}

func runSortWorkflowRuns(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := newFlagSet("sort-workflow-runs", stderr)
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if err := release.SortWorkflowRuns(stdin, stdout); err != nil {
		_, _ = fmt.Fprintf(stderr, "sort-workflow-runs: %v\n", err)
		return 1
	}
	return 0
}

func runGHCRCheckTags(args []string, stderr io.Writer) int {
	fs := newFlagSet("ghcr-check-tags", stderr)
	owner := fs.String("owner", "", "Lowercase GHCR repository owner")
	version := fs.String("version", "", "OCI image version tag without v prefix")
	baseURL := fs.String("base-url", "", "Optional GHCR base URL override")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if *owner == "" || *version == "" {
		_, _ = fmt.Fprintln(stderr, "ghcr-check-tags: --owner and --version are required")
		return 2
	}
	cfg := release.GHCRConfig{
		Owner:        *owner,
		ImageVersion: *version,
		Actor:        os.Getenv("GITHUB_ACTOR"),
		Token:        os.Getenv("GH_TOKEN"),
		BaseURL:      *baseURL,
	}
	return release.CheckGHCRTags(context.Background(), cfg, stderr)
}

func runHighestStable(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := newFlagSet("highest-stable", stderr)
	version := fs.String("version", "", "Candidate release version")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if *version == "" {
		_, _ = fmt.Fprintln(stderr, "highest-stable: --version is required")
		return 2
	}
	raw, err := io.ReadAll(stdin)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "highest-stable: read stdin: %v\n", err)
		return 2
	}
	tags := strings.Split(string(raw), "\n")
	if semvertool.IsHighestStable(*version, tags) {
		_, _ = fmt.Fprintln(stdout, "1")
	} else {
		_, _ = fmt.Fprintln(stdout, "0")
	}
	return 0
}

func runExtractImageDigest(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("extract-image-digest", stderr)
	metadataFile := fs.String("metadata-file", "", "Path to docker buildx metadata JSON")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if *metadataFile == "" {
		_, _ = fmt.Fprintln(stderr, "extract-image-digest: --metadata-file is required")
		return 2
	}
	if err := release.ExtractImageDigest(*metadataFile, stdout); err != nil {
		_, _ = fmt.Fprintf(stderr, "extract-image-digest: %v\n", err)
		return 1
	}
	return 0
}

func runCheckWorkflowPerms(args []string, stderr io.Writer) int {
	fs := newFlagSet("check-workflow-perms", stderr)
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if fs.NArg() == 0 {
		_, _ = fmt.Fprintln(stderr, "check-workflow-perms: at least one workflow file path is required")
		return 2
	}
	return hygiene.CheckWorkflowPermissions(fs.Args(), stderr)
}

func runTestPerfReport(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("test-perf-report", stderr)
	eventsPath := fs.String("events", "", "Path to go test -json output file")
	goTestRC := fs.Int("go-test-rc", 0, "Exit code returned by go test")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if *eventsPath == "" {
		_, _ = fmt.Fprintln(stderr, "test-perf-report: --events is required")
		return 2
	}
	return testperf.RunReport(*eventsPath, *goTestRC, stdout, stderr)
}
