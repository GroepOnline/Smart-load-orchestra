package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func validateEnvFilePath(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("file path is empty")
	}
	if strings.ContainsRune(trimmed, '\x00') {
		return "", fmt.Errorf("file path contains NUL byte")
	}
	for _, part := range strings.Split(strings.ReplaceAll(trimmed, "\\", "/"), "/") {
		if part == ".." {
			return "", fmt.Errorf("file path must not contain parent traversal")
		}
	}
	return filepath.Clean(trimmed), nil
}

func writeGitHubOutput(path string, value bool) error {
	cleanPath, err := validateEnvFilePath(path)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(cleanPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	_, err = fmt.Fprintf(f, "sentinel_only=%t\n", value)
	return err
}

func envMap() map[string]string {
	out := make(map[string]string)
	for _, entry := range os.Environ() {
		if k, v, ok := strings.Cut(entry, "="); ok {
			out[k] = v
		}
	}
	return out
}

func (c *sentinelClient) classifyEnv(env map[string]string, root string, stdout io.Writer) int {
	result := false
	if env["EVENT_NAME"] == "workflow_run" {
		if err := func() error {
			eventPath, err := validateEnvFilePath(env["EVENT_PATH"])
			if err != nil {
				return err
			}
			raw, err := os.ReadFile(eventPath)
			if err != nil {
				return err
			}
			event, err := decodeJSONObject(raw)
			if err != nil {
				return err
			}
			runObj, ok := event["workflow_run"].(map[string]any)
			if !ok {
				return fmt.Errorf("workflow_run event payload is malformed")
			}
			token := env["GH_TOKEN"]
			repo := env["REPOSITORY"]
			runID := env["RUN_ID"]
			if runID == "" {
				runID = fmt.Sprint(runObj["id"])
			}
			jobs, err := c.fetchJobs(repo, runID, token)
			if err != nil {
				return err
			}
			trusted := c.sentinelTrustFor(runObj, repo, token, root)
			result, err = classifySentinelOnly(runObj, jobs, trusted)
			return err
		}(); err != nil {
			// Fail open: malformed sentinel evidence must not stop collection.
			_, _ = fmt.Fprintf(stdout, "::warning title=Draft sentinel prefilter skipped::%v\n", err)
			result = false
		}
	}
	if err := writeGitHubOutput(env["GITHUB_OUTPUT"], result); err != nil {
		_, _ = fmt.Fprintf(stdout, "::warning title=Draft sentinel output write failed::%v\n", err)
		return 1
	}
	if result {
		_, _ = fmt.Fprintln(stdout, "draft verification sentinel; skipping expensive insight collection")
	}
	return 0
}

func runCLI(args []string, env map[string]string, root string, client *sentinelClient, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("error-to-insight-sentinel", flag.ContinueOnError)
	fs.SetOutput(stderr)
	mode := fs.String("mode", "classify", "operation mode: classify or collect")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	switch *mode {
	case "classify":
		return client.classifyEnv(env, root, stdout)
	case "collect":
		if err := client.collectErrorEvents(env, root, time.Now(), stdout); err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		return 0
	default:
		_, _ = fmt.Fprintf(stderr, "unsupported mode %q\n", *mode)
		return 2
	}
}

func main() {
	os.Exit(runCLI(os.Args[1:], envMap(), ".", newSentinelClient(), os.Stdout, os.Stderr))
}
