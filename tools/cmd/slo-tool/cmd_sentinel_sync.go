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

func runSyncMeta(args []string, stderr io.Writer) int {
	fs := newFlagSet("sync-meta", stderr)
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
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
		APIKey:       os.Getenv("LINEAR_API_KEY"),
		Summary:      os.Getenv("SUMMARY"),
		EventURL:     os.Getenv("EVENT_URL"),
		IssueIDs:     os.Getenv("ISSUE_IDS"),
		GitHubOutput: os.Getenv("GITHUB_OUTPUT"),
		StepSummary:  os.Getenv("GITHUB_STEP_SUMMARY"),
	}, stdout, stderr)
}

func runSyncNotion(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("sync-notion", stderr)
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return gosync.RunNotion(context.Background(), gosync.NotionConfig{
		Token:        os.Getenv("NOTION_TOKEN"),
		PageID:       os.Getenv("NOTION_SPEC_PAGE_ID"),
		Summary:      os.Getenv("SUMMARY"),
		EventURL:     os.Getenv("EVENT_URL"),
		IssueIDs:     os.Getenv("ISSUE_IDS"),
		GitHubOutput: os.Getenv("GITHUB_OUTPUT"),
		StepSummary:  os.Getenv("GITHUB_STEP_SUMMARY"),
	}, stdout, stderr)
}

func runSyncReport(args []string, stderr io.Writer) int {
	fs := newFlagSet("sync-report", stderr)
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return gosync.RunReport(gosync.ReportConfig{
		MetaOutcome:      os.Getenv("META_OUTCOME"),
		MetaConclusion:   os.Getenv("META_CONCLUSION"),
		LinearOutcome:    os.Getenv("LINEAR_OUTCOME"),
		LinearConclusion: os.Getenv("LINEAR_CONCLUSION"),
		LinearPosted:     os.Getenv("LINEAR_POSTED"),
		LinearFailed:     os.Getenv("LINEAR_FAILED"),
		NotionOutcome:    os.Getenv("NOTION_OUTCOME"),
		NotionConclusion: os.Getenv("NOTION_CONCLUSION"),
		RunAttempt:       os.Getenv("RUN_ATTEMPT"),
		StepSummary:      os.Getenv("GITHUB_STEP_SUMMARY"),
	}, stderr)
}
