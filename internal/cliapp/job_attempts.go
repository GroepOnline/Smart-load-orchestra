package cliapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strings"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/execcmd"
	"github.com/GroepOnline/Smart-load-orchestra/internal/cliapp/ops"
)

type jobAttemptsPage = execcmd.AttemptsPage

func isJobSubcommand(arg string) bool {
	switch arg {
	case "list", "cancel", "retry", "retry-subgraph", "attempts", "inspect", "create", "template", "batch", "deps", "approve", "reject":
		return true
	default:
		return false
	}
}

func jobFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--idempotency-key", "--if-match", "--expected-dispatch-mode",
		"--state", "--tenant-id", "--repository-id", "--pool-id", "--cursor", "--limit",
		"--profile-id", "--priority", "--cpu-millis", "--memory-bytes", "--disk-bytes", "--budget-id",
		"--ids", "--reason", "--depends-on", "--service-ref", "--service", "--output-input",
		"--format", "--file", "-f", "--source-id", "--trust-tier", "--handoff-mode", "--estimated-units", "--log-tail-lines":
		return true
	default:
		return false
	}
}

func jobUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli job <jobId> [--endpoint <url>]
  chef-cli job create [--file <path|->] [--resolve-defaults] [--depends-on <job_id>[:allow_failure]] [--service-ref <name>] [--service <name=image|json>] [--output-input <job_id:key[=env][@needs][:required]>] [--tenant-id <id>] [--pool-id <id>] [--source-id <id>] [--profile-id <id>] [--idempotency-key <key>] [--dry-run] [--endpoint <url>]
  chef-cli job template [--tenant-id <id>] [--pool-id <id>] [--source-id <id>] [--profile-id <id>] [--priority <n>] [--trust-tier <tier>] [--handoff-mode <mode>] [--estimated-units <n>] [--budget-id <id>] [--depends-on <job_id>[:allow_failure]] [--service-ref <name>] [--service <name=image|json>] [--output-input <job_id:key[=env][@needs][:required]>] [--endpoint <url>]
  chef-cli job batch --file <path|-> [--idempotency-key <key>] [--dry-run] [--expected-dispatch-mode <shadow|canary|live>] [--endpoint <url>]
  chef-cli job retry-subgraph <jobId> [--file <path|->] [--idempotency-key <key>] [--dry-run] [--expected-dispatch-mode <shadow|canary|live>] [--endpoint <url>]
  chef-cli job deps <jobId> [--format table|tree|mermaid|json] [--depth <n>] [--direction both|upstream|downstream] [--json] [--endpoint <url>]
  chef-cli job approve <jobId> [--if-match <rev>] [--idempotency-key <key>] [--yes] [--dry-run] [--endpoint <url>]
  chef-cli job reject <jobId> [--if-match <rev>] [--idempotency-key <key>] [--yes] [--dry-run] [--endpoint <url>]
  chef-cli job list [--state <state>] [--tenant-id <id>] [--repository-id <id>] [--pool-id <id>] [--cursor <cursor>] [--limit <n>] [--endpoint <url>]
  chef-cli job attempts <jobId> [--cursor <cursor>] [--format table|json] [--table] [--json] [--endpoint <url>]
  chef-cli job inspect <jobId> [--log-tail-lines <n>] [--json] [--endpoint <url>]
  chef-cli job cancel <jobId> [--idempotency-key <key>] [--dry-run] [--endpoint <url>]
  chef-cli job cancel (--ids <id[,id...]> | [--state <state>] [--tenant-id <id>] [--repository-id <id>] [--pool-id <id>] [--cursor <cursor>] [--yes]) [--limit <n>] [--reason <text>] [--idempotency-key <key>] [--dry-run] [--endpoint <url>]
  chef-cli job retry <jobId> [--pool-id <id>] [--profile-id <id>] [--priority <n>] [--cpu-millis <n>] [--memory-bytes <n>] [--disk-bytes <n>] [--budget-id <id>] [--idempotency-key <key>] [--dry-run] [--expected-dispatch-mode <shadow|canary|live>] [--endpoint <url>]
  chef-cli job retry (--ids <id[,id...]> | [--state <state>] [--tenant-id <id>] [--repository-id <id>] [--pool-id <id>] [--cursor <cursor>] [--yes]) [--limit <n>] [--reason <text>] [--idempotency-key <key>] [--dry-run] [--expected-dispatch-mode <shadow|canary|live>] [--endpoint <url>]
`)
}

func jobCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		jobUsage(stderr)
		return fmt.Errorf("job requires a subcommand or job id")
	}
	if action, remaining, ok := extractCommandAction(args, jobFlagTakesValue, isJobSubcommand); ok {
		switch action {
		case "create":
			return jobCreateCmd(ctx, remaining, stdin, stdout, stderr)
		case "template":
			return jobTemplateCmd(ctx, remaining, stdout, stderr)
		case "batch":
			return controlRunner.JobBatch(ctx, remaining, stdin, stdout, stderr)
		case "retry-subgraph":
			return controlRunner.JobRetrySubgraph(ctx, remaining, stdin, stdout, stderr)
		case "deps":
			return jobDepsCmd(ctx, remaining, stdout, stderr)
		case "approve", "reject":
			return ops.JobApprovalDecision(ctx, action, remaining, stdin, stdout, stderr)
		case "list":
			return jobListCmd(ctx, remaining, stdout, stderr)
		case "attempts":
			return jobAttemptsCmd(ctx, remaining, stdout, stderr)
		case "inspect":
			return jobInspectCmd(ctx, remaining, stdout, stderr)
		default:
			return jobActionCmd(ctx, action, remaining, stdout, stderr)
		}
	}
	if hasCommandHelpArg(args, jobFlagTakesValue) {
		jobUsage(stdout)
		return nil
	}
	return idGetCmd("job", "/v1/control/jobs/{id}")(ctx, args, stdin, stdout, stderr)
}

func jobAttemptsPath(jobID, cursor string) string {
	path := "/v1/telemetry/jobs/" + jobID + "/attempts"
	if cursor != "" {
		q := url.Values{}
		q.Set("cursor", cursor)
		path += "?" + q.Encode()
	}
	return path
}

func jobAttemptsCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("job attempts", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", telemetryEndpointFlagHelp)
	cursor := fs.String("cursor", "", "exclusive pagination cursor from the previous page")
	format := fs.String("format", "table", "output format (table|json)")
	asTable := fs.Bool("table", false, "emit formatted attempt telemetry table (alias for --format table)")
	asJSON := fs.Bool("json", false, "emit raw JSON response (alias for --format json)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("job attempts requires exactly one job id")
	}
	effectiveFormat, err := resolveAttemptsFormat(*format, fs.Changed("format"), *asTable, *asJSON)
	if err != nil {
		return err
	}
	jobID, err := resourceID(fs.Arg(0), "job id")
	if err != nil {
		return err
	}
	ep, err := resolveTelemetryEndpoint(*endpoint)
	if err != nil {
		return err
	}
	path := jobAttemptsPath(jobID, strings.TrimSpace(*cursor))
	if effectiveFormat == "json" {
		return telemetryGetPath(ctx, ep.BaseURL, ep.ControlFallback, path, stdout)
	}
	page, err := fetchJobAttemptsPage(ctx, ep.BaseURL, ep.ControlFallback, jobID, strings.TrimSpace(*cursor))
	if err != nil {
		return err
	}
	return execcmd.WriteJobAttemptsTable(stdout, page)
}

func resolveAttemptsFormat(raw string, formatChanged, asTable, asJSON bool) (string, error) {
	if asTable && asJSON {
		return "", fmt.Errorf("cannot combine --table and --json")
	}
	f := strings.TrimSpace(raw)
	if asTable {
		if formatChanged && f != "table" {
			return "", fmt.Errorf("cannot combine --table with --format %q", f)
		}
		return "table", nil
	}
	if asJSON {
		if formatChanged && f != "json" {
			return "", fmt.Errorf("cannot combine --json with --format %q", f)
		}
		return "json", nil
	}
	switch f {
	case "", "table":
		return "table", nil
	case "json":
		return "json", nil
	default:
		return "", fmt.Errorf("invalid --format %q (want table or json)", raw)
	}
}

func parseAttemptOrJobTarget(fs *pflag.FlagSet, jobFlag, commandName, argLabel string) (string, string, error) {
	hasJob := fs.Changed("job")
	if hasJob && fs.NArg() > 0 {
		return "", "", fmt.Errorf("%s cannot combine a positional attempt id with --job", commandName)
	}
	if hasJob {
		jobID, err := resourceID(jobFlag, "job id")
		if err != nil {
			return "", "", err
		}
		return "", jobID, nil
	}
	if fs.NArg() != 1 {
		return "", "", fmt.Errorf("%s requires either one attempt id or --job <jobId>", commandName)
	}
	attID, err := resourceID(fs.Arg(0), argLabel)
	if err != nil {
		return "", "", err
	}
	return attID, "", nil
}

func fetchJobAttemptsPage(ctx context.Context, endpoint string, controlFallback bool, jobID, cursor string) (jobAttemptsPage, error) {
	path := jobAttemptsPath(jobID, cursor)
	body, err := telemetryGetJSONBody(ctx, endpoint, controlFallback, path)
	if err != nil {
		return jobAttemptsPage{}, err
	}
	var page jobAttemptsPage
	if err := json.Unmarshal(body, &page); err != nil {
		return jobAttemptsPage{}, fmt.Errorf("decode %s response: %w", path, err)
	}
	return page, nil
}

func resolveTargetAttemptID(ctx context.Context, endpoint string, controlFallback bool, attemptID, jobID string) (string, error) {
	if attemptID != "" {
		return attemptID, nil
	}
	if jobID == "" {
		return "", fmt.Errorf("missing attempt id or job id")
	}
	cursor := ""
	seen := map[string]bool{}
	latest := ""
	for {
		page, err := fetchJobAttemptsPage(ctx, endpoint, controlFallback, jobID, cursor)
		if err != nil {
			return "", err
		}
		for _, item := range page.Items {
			if strings.TrimSpace(item.ID) != "" {
				latest = item.ID
			}
		}
		if page.NextCursor == "" || seen[page.NextCursor] {
			break
		}
		seen[page.NextCursor] = true
		cursor = page.NextCursor
	}
	if latest == "" {
		return "", fmt.Errorf("job %q has no attempts yet", jobID)
	}
	return resourceID(latest, "attempt id")
}
