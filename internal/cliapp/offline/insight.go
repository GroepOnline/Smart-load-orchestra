package offline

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

type insightOptions struct {
	inputs              multiFlag
	connectorConfigPath string
	branch              string
	apply               bool
	label               string
	labels              string
	existingPath        string
	maxBytes            int64
	conn                insight.ConnectorOverrides
}

func parseInsightFlags(args []string, cliVersion func() string, stderr io.Writer) (insightOptions, error) {
	flags := flag.NewFlagSet("chef-cli insight", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var opts insightOptions
	flags.Var(&opts.inputs, "input", "error payload as <source>=<path>; repeatable, '-' reads stdin (default: auto stdin)")
	flags.StringVar(&opts.conn.Kind, "tracker", string(insight.ConnectorGitHub), "issue tracker connector kind (github, linear, composio)")
	flags.StringVar(&opts.connectorConfigPath, "connector-config", "", "optional JSON file with dynamic tracker connector configuration")
	flags.StringVar(&opts.conn.Repo, "repo", os.Getenv("GITHUB_REPOSITORY"), "repository as owner/name for links and GitHub issue creation")
	flags.StringVar(&opts.branch, "branch", "main", "default branch used in runbook links")
	flags.BoolVar(&opts.apply, "apply", false, "create or comment on tracker issues (default: dry run)")
	flags.StringVar(&opts.label, "label", "insight:auto", "label used to find existing insight issues")
	flags.StringVar(&opts.labels, "labels", "", "extra comma-separated labels for new issues")
	flags.StringVar(&opts.existingPath, "existing", "", "optional JSON file with existing open issues for offline dedupe")
	flags.StringVar(&opts.conn.Endpoint, "api-base", "https://api.github.com", "tracker API endpoint URL")
	flags.StringVar(&opts.conn.TokenEnv, "token-env", "GITHUB_TOKEN", "environment variable holding the tracker credential")
	flags.StringVar(&opts.conn.TokenFile, "token-file", "", "optional file holding the tracker credential")
	flags.StringVar(&opts.conn.LinearTeamID, "linear-team-id", "", "Linear team ID when --tracker=linear")
	flags.StringVar(&opts.conn.LinearProjectID, "linear-project-id", "", "optional Linear project ID when --tracker=linear")
	flags.StringVar(&opts.conn.ComposioAccountID, "composio-account-id", "", "optional Composio connected_account_id when --tracker=composio")
	flags.StringVar(&opts.conn.ComposioEntityID, "composio-entity-id", "", "optional Composio entity_id when --tracker=composio")
	flags.StringVar(&opts.conn.ComposioListAction, "composio-list-action", "", "Composio action slug for listing open issues")
	flags.StringVar(&opts.conn.ComposioComments, "composio-comments-action", "", "Composio action slug for listing issue comments")
	flags.StringVar(&opts.conn.ComposioCreate, "composio-create-action", "", "Composio action slug for creating issues")
	flags.StringVar(&opts.conn.ComposioComment, "composio-comment-action", "", "Composio action slug for commenting on issues")
	flags.Int64Var(&opts.maxBytes, "max-bytes", defaultMaxBytes, "maximum bytes read per input payload")
	flags.DurationVar(&opts.conn.Timeout, "timeout", defaultAPITimeout, "tracker API request timeout")
	if err := flags.Parse(args); err != nil {
		return opts, err
	}
	if flags.NArg() != 0 {
		return opts, fmt.Errorf("unexpected positional arguments: %s", strings.Join(flags.Args(), " "))
	}
	if opts.maxBytes <= 0 {
		return opts, errors.New("--max-bytes must be positive")
	}
	opts.conn.Explicit = make(map[string]bool)
	flags.Visit(func(f *flag.Flag) { opts.conn.Explicit[f.Name] = true })
	opts.conn.Version = cliVersion()
	return opts, nil
}

func runInsightCmd(ctx context.Context, cliVersion func() string, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	opts, err := parseInsightFlags(args, cliVersion, stderr)
	if err != nil {
		return err
	}
	events, err := collect(opts.inputs, stdin, opts.maxBytes)
	if err != nil {
		return err
	}
	insights, err := insight.Build(events)
	if err != nil {
		return err
	}
	result := summary{DryRun: !opts.apply, Events: len(events), Insights: len(insights)}
	render := insight.RenderContext{RepoURL: repoURL(opts.conn.Repo), Branch: opts.branch}
	if !opts.apply {
		return planInsightDryRun(opts, insights, result, stdout, stderr)
	}
	return applyInsights(ctx, opts, insights, render, result, stdout, stderr)
}

func planInsightDryRun(opts insightOptions, insights []insight.Insight, result summary, stdout, stderr io.Writer) error {
	existing, err := readExisting(opts.existingPath)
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

func applyInsights(ctx context.Context, opts insightOptions, insights []insight.Insight, render insight.RenderContext, result summary, stdout, stderr io.Writer) error {
	if len(insights) == 0 {
		return writeSummary(stdout, stderr, result)
	}
	connCfg, err := insight.LoadConnectorConfig(opts.connectorConfigPath, opts.conn)
	if err != nil {
		return err
	}
	tracker, err := insight.NewTrackerConnector(connCfg)
	if err != nil {
		return err
	}
	synced, err := insight.Sync(ctx, tracker, insights, insight.SyncOptions{
		Label:       opts.label,
		ExtraLabels: splitLabels(opts.labels),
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
	file, err := os.Open(path) //nolint:gosec // CLI/server reads operator-specified file path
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
	data, err := os.ReadFile(path) //nolint:gosec // CLI/server reads operator-specified file path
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
	if owner, name, err := splitRepo(repo); err == nil {
		return "https://github.com/" + owner + "/" + name
	}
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
	if _, err := fmt.Fprintf(stderr, "chef-cli insight: %s; %d events -> %d insights; created=%d commented=%d skipped=%d\n",
		mode, result.Events, result.Insights, result.Created, result.Commented, result.Skipped); err != nil {
		return err
	}
	return nil
}
