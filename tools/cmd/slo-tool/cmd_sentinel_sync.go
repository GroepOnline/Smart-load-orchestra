package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/sentinel"
	gosync "github.com/GroepOnline/Smart-load-orchestra/tools/internal/sync"
)

func runSentinelClassify(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("sentinel-classify", stderr)
	root := fs.String("root", ".", "Repository root directory")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return sentinel.RunClassify(context.Background(), sentinel.ClassifyConfig{
		EventName:    os.Getenv("EVENT_NAME"),
		EventPath:    os.Getenv("EVENT_PATH"),
		RunID:        os.Getenv("RUN_ID"),
		Repository:   os.Getenv("REPOSITORY"),
		Token:        os.Getenv("GH_TOKEN"),
		GitHubOutput: os.Getenv("GITHUB_OUTPUT"),
		Root:         *root,
	}, stdout, stderr)
}

func runSentinelCollect(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("sentinel-collect", stderr)
	root := fs.String("root", ".", "Repository root directory")
	outDir := fs.String("out-dir", "", "Output directory (defaults to $RUNNER_TEMP/insight)")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	targetOut := *outDir
	if targetOut == "" {
		targetOut = filepath.Join(os.Getenv("RUNNER_TEMP"), "insight")
	}
	return sentinel.RunCollect(context.Background(), sentinel.CollectConfig{
		EventName:       os.Getenv("EVENT_NAME"),
		EventPath:       os.Getenv("EVENT_PATH"),
		RunID:           os.Getenv("RUN_ID"),
		Repository:      os.Getenv("REPOSITORY"),
		Token:           os.Getenv("GH_TOKEN"),
		OutDir:          targetOut,
		Root:            *root,
		SentryOrg:       os.Getenv("SENTRY_ORG"),
		SentryProject:   os.Getenv("SENTRY_PROJECT"),
		SentryAuthToken: os.Getenv("SENTRY_AUTH_TOKEN"),
	}, stdout, stderr)
}

func runSentinelSummary(args []string, stderr io.Writer) int {
	fs := newFlagSet("sentinel-summary", stderr)
	summaryFile := fs.String("summary-file", "", "Path to chef-cli insight summary.json (defaults to $RUNNER_TEMP/insight/summary.json)")
	stepSummary := fs.String("step-summary", "", "Path to GITHUB_STEP_SUMMARY (defaults to $GITHUB_STEP_SUMMARY)")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	inPath := *summaryFile
	if inPath == "" {
		inPath = filepath.Join(os.Getenv("RUNNER_TEMP"), "insight", "summary.json")
	}
	outPath := *stepSummary
	if outPath == "" {
		outPath = os.Getenv("GITHUB_STEP_SUMMARY")
	}
	return sentinel.RunSummary(inPath, outPath, stderr)
}

func runSyncMeta(args []string, stdin io.Reader, stderr io.Writer) int {
	fs := newFlagSet("sync-meta", stderr)
	releaseTag := fs.String("release-tag", "", "SemVer release tag (enables release metadata mode)")
	commitSHA := fs.String("commit-sha", "", "Commit SHA override (defaults to GITHUB_SHA)")
	releaseURL := fs.String("release-url", "", "Release URL for release metadata mode")
	ociImage := fs.String("oci-image", "", "Published OCI image name for release metadata mode")
	ociDigest := fs.String("oci-digest", "", "Published OCI image digest for release metadata mode")
	commitsStdin := fs.Bool("commits-stdin", false, "Read commit messages from stdin in release metadata mode")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	if *releaseTag != "" {
		sha := *commitSHA
		if sha == "" {
			sha = os.Getenv("GITHUB_SHA")
		}
		var commitReader io.Reader
		if *commitsStdin {
			commitReader = stdin
		}
		return gosync.RunReleaseMeta(gosync.ReleaseMetaConfig{
			ReleaseTag:   *releaseTag,
			CommitSHA:    sha,
			ReleaseURL:   *releaseURL,
			OCIImage:     *ociImage,
			OCIDigest:    *ociDigest,
			GitHubOutput: os.Getenv("GITHUB_OUTPUT"),
		}, commitReader, stderr)
	}
	eventPath := os.Getenv("GITHUB_EVENT_PATH")
	if eventPath == "" {
		_, _ = fmt.Fprintln(stderr, "sync-meta: GITHUB_EVENT_PATH is required")
		return 2
	}
	return gosync.RunMeta(
		os.Getenv("GITHUB_EVENT_NAME"),
		eventPath,
		os.Getenv("GITHUB_SHA"),
		os.Getenv("GITHUB_OUTPUT"),
		stderr,
	)
}

func runSyncLinear(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("sync-linear", stderr)
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return gosync.RunLinear(context.Background(), gosync.LinearConfig{
		APIKey:          os.Getenv("LINEAR_API_KEY"),
		Summary:         os.Getenv("SUMMARY"),
		EventURL:        os.Getenv("EVENT_URL"),
		IssueIDs:        os.Getenv("ISSUE_IDS"),
		EventType:       os.Getenv("EVENT_TYPE"),
		PRState:         os.Getenv("PR_STATE"),
		CommitSHA:       os.Getenv("COMMIT_SHA"),
		ReleaseTag:      os.Getenv("RELEASE_TAG"),
		OCIDigest:       os.Getenv("OCI_DIGEST"),
		IdempotencyKey:  os.Getenv("IDEMPOTENCY_KEY"),
		ReleasePromoted: os.Getenv("RELEASE_PROMOTED") == "true",
		StateInProgress: os.Getenv("LINEAR_STATE_IN_PROGRESS"),
		StateInReview:   os.Getenv("LINEAR_STATE_IN_REVIEW"),
		StateMerged:     os.Getenv("LINEAR_STATE_MERGED"),
		StateDone:       os.Getenv("LINEAR_STATE_DONE"),
		GitHubOutput:    os.Getenv("GITHUB_OUTPUT"),
		StepSummary:     os.Getenv("GITHUB_STEP_SUMMARY"),
	}, stdout, stderr)
}

func runSyncNotion(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("sync-notion", stderr)
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return gosync.RunNotion(context.Background(), gosync.NotionConfig{
		Token:          os.Getenv("NOTION_TOKEN"),
		PageID:         os.Getenv("NOTION_SPEC_PAGE_ID"),
		Summary:        os.Getenv("SUMMARY"),
		EventURL:       os.Getenv("EVENT_URL"),
		IssueIDs:       os.Getenv("ISSUE_IDS"),
		IdempotencyKey: os.Getenv("IDEMPOTENCY_KEY"),
		GitHubOutput:   os.Getenv("GITHUB_OUTPUT"),
		StepSummary:    os.Getenv("GITHUB_STEP_SUMMARY"),
	}, stdout, stderr)
}

func runSyncReport(args []string, stderr io.Writer) int {
	fs := newFlagSet("sync-report", stderr)
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return gosync.RunReport(gosync.ReportConfig{
		MetaOutcome:        os.Getenv("META_OUTCOME"),
		MetaConclusion:     os.Getenv("META_CONCLUSION"),
		LinearOutcome:      os.Getenv("LINEAR_OUTCOME"),
		LinearConclusion:   os.Getenv("LINEAR_CONCLUSION"),
		LinearPosted:       os.Getenv("LINEAR_POSTED"),
		LinearSkipped:      os.Getenv("LINEAR_SKIPPED"),
		LinearTransitioned: os.Getenv("LINEAR_TRANSITIONED"),
		LinearFailed:       os.Getenv("LINEAR_FAILED"),
		NotionOutcome:      os.Getenv("NOTION_OUTCOME"),
		NotionConclusion:   os.Getenv("NOTION_CONCLUSION"),
		NotionSkipped:      os.Getenv("NOTION_SKIPPED"),
		RunAttempt:         os.Getenv("RUN_ATTEMPT"),
		StepSummary:        os.Getenv("GITHUB_STEP_SUMMARY"),
	}, stderr)
}
