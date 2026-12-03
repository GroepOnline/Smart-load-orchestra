package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/insight"
)

const (
	toolVersion       = "0.1.0"
	defaultMaxBytes   = int64(8 << 20)
	defaultAPITimeout = 30 * time.Second
)

type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, ",") }

func (m *multiFlag) Set(value string) error {
	if !strings.Contains(value, "=") {
		return errors.New("expected <source>=<path>")
	}
	*m = append(*m, value)
	return nil
}

type summary struct {
	DryRun    bool               `json:"dry_run"`
	Events    int                `json:"events"`
	Insights  int                `json:"insights"`
	Created   int                `json:"created"`
	Commented int                `json:"commented"`
	Skipped   int                `json:"skipped"`
	Plans     []insight.Plan     `json:"plans,omitempty"`
	Items     []insight.SyncItem `json:"items,omitempty"`
}

func main() {
	if err := run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "chef-insight:", err)
		os.Exit(1)
	}
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	flags := flag.NewFlagSet("chef-insight", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var inputs multiFlag
	flags.Var(&inputs, "input", "error payload as <source>=<path>; repeatable, '-' reads stdin (default: auto stdin)")
	repo := flags.String("repo", os.Getenv("GITHUB_REPOSITORY"), "repository as owner/name for links and issue creation")
	branch := flags.String("branch", "main", "default branch used in runbook links")
	apply := flags.Bool("apply", false, "create or comment on GitHub issues (default: dry run)")
	label := flags.String("label", "insight:auto", "label used to find existing insight issues")
	labels := flags.String("labels", "", "extra comma-separated labels for new issues")
	existingPath := flags.String("existing", "", "optional JSON file with existing open issues for offline dedupe")
	apiBase := flags.String("api-base", "https://api.github.com", "GitHub REST API base URL")
	tokenEnv := flags.String("token-env", "GITHUB_TOKEN", "environment variable holding the GitHub token")
	maxBytes := flags.Int64("max-bytes", defaultMaxBytes, "maximum bytes read per input payload")
	timeout := flags.Duration("timeout", defaultAPITimeout, "GitHub API request timeout")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments: %s", strings.Join(flags.Args(), " "))
	}
	if *maxBytes <= 0 {
		return errors.New("--max-bytes must be positive")
	}
	events, err := collect(inputs, stdin, *maxBytes)
	if err != nil {
		return err
	}
	insights, err := insight.Build(events)
	if err != nil {
		return err
	}
	result := summary{DryRun: !*apply, Events: len(events), Insights: len(insights)}
	render := insight.RenderContext{RepoURL: repoURL(*repo), Branch: *branch}
	if !*apply {
		existing, err := readExisting(*existingPath)
		if err != nil {
			return err
		}
		result.Plans = insight.PlanAll(insights, existing)
		for _, plan := range result.Plans {
			switch plan.Action {
			case insight.ActionCreate:
				result.Created++
			case insight.ActionComment:
				result.Commented++
			default:
				result.Skipped++
			}
		}
		return writeSummary(stdout, stderr, result)
	}
	if len(insights) == 0 {
		return writeSummary(stdout, stderr, result)
	}
	owner, name, err := splitRepo(*repo)
	if err != nil {
		return err
	}
	token := os.Getenv(*tokenEnv)
	if strings.TrimSpace(token) == "" {
		return fmt.Errorf("--apply requires a token in %s", *tokenEnv)
	}
	tracker, err := insight.NewGitHubTracker(*apiBase, token, owner, name, toolVersion, *timeout)
	if err != nil {
		return err
	}
	synced, err := insight.Sync(context.Background(), tracker, insights, insight.SyncOptions{
		Label:       *label,
		ExtraLabels: splitLabels(*labels),
		Render:      render,
	})
	if err != nil {
		return err
	}
	result.Created = synced.Created
	result.Commented = synced.Commented
	result.Skipped = synced.Skipped
	result.Items = synced.Items
	return writeSummary(stdout, stderr, result)
}

func collect(inputs []string, stdin io.Reader, maxBytes int64) ([]insight.Event, error) {
	if len(inputs) == 0 {
		data, err := readLimited(stdin, maxBytes)
		if err != nil {
			return nil, err
		}
		return insight.Parse(insight.SourceAuto, data)
	}
	var events []insight.Event
	for _, spec := range inputs {
		source, path, _ := strings.Cut(spec, "=")
		var data []byte
		var err error
		if path == "-" {
			data, err = readLimited(stdin, maxBytes)
		} else {
			data, err = readFileLimited(path, maxBytes)
		}
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", path, err)
		}
		parsed, err := insight.Parse(insight.Source(source), data)
		if err != nil {
			return nil, fmt.Errorf("parse %s (%s): %w", path, source, err)
		}
		events = append(events, parsed...)
	}
	return events, nil
}

func readFileLimited(path string, maxBytes int64) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	return readLimited(file, maxBytes)
}

func readLimited(reader io.Reader, maxBytes int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(reader, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("payload exceeds %d bytes", maxBytes)
	}
	return data, nil
}

func readExisting(path string) ([]insight.ExistingIssue, error) {
	if strings.TrimSpace(path) == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read existing issues: %w", err)
	}
	var issues []insight.ExistingIssue
	if err := json.Unmarshal(data, &issues); err != nil {
		return nil, fmt.Errorf("decode existing issues: %w", err)
	}
	return issues, nil
}

func splitRepo(repo string) (string, string, error) {
	parts := strings.Split(strings.TrimSpace(repo), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("--repo must be owner/name, got %q", repo)
	}
	return parts[0], parts[1], nil
}

func repoURL(repo string) string {
	repo = strings.TrimSpace(repo)
	if repo == "" {
		return ""
	}
	return "https://github.com/" + repo
}

func splitLabels(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	labels := make([]string, 0, len(parts))
	for _, part := range parts {
		if label := strings.TrimSpace(part); label != "" {
			labels = append(labels, label)
		}
	}
	return labels
}

func writeSummary(stdout, stderr io.Writer, result summary) error {
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(result); err != nil {
		return fmt.Errorf("write summary: %w", err)
	}
	mode := "applied"
	if result.DryRun {
		mode = "dry-run"
	}
	if _, err := fmt.Fprintf(stderr, "chef-insight: %s; %d events -> %d insights; created=%d commented=%d skipped=%d\n",
		mode, result.Events, result.Insights, result.Created, result.Commented, result.Skipped); err != nil {
		return err
	}
	return nil
}
