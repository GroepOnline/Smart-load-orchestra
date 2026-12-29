package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func isScheduleSubcommand(arg string) bool {
	switch arg {
	case "list", "get", "create", "pause", "resume", "trigger", "backfill", "delete":
		return true
	default:
		return false
	}
}

func scheduleFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--cursor", "--file", "-f", "--idempotency-key", "--if-match", "--start", "--end", "--overlap-policy":
		return true
	case "--table", "--yes", "--dry-run":
		return false
	default:
		return false
	}
}

func extractScheduleAction(args []string) (string, []string, bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return "", nil, false
		}
		if strings.HasPrefix(arg, "-") {
			if !strings.Contains(arg, "=") && scheduleFlagTakesValue(arg) && i+1 < len(args) {
				i++
			}
			continue
		}
		if isScheduleSubcommand(arg) {
			remaining := make([]string, 0, len(args)-1)
			remaining = append(remaining, args[:i]...)
			remaining = append(remaining, args[i+1:]...)
			return arg, remaining, true
		}
		return "", nil, false
	}
	return "", nil, false
}

func scheduleUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli schedule <scheduleId> [--endpoint <url>]
  chef-cli schedule get <scheduleId> [--endpoint <url>]
  chef-cli schedule list [--cursor <cursor>] [--table] [--endpoint <url>]
  chef-cli schedule create --file <path|-> [--idempotency-key <key>] [--dry-run] [--endpoint <url>]
  chef-cli schedule pause <scheduleId> [--if-match <rev>] [--idempotency-key <key>] [--dry-run] [--endpoint <url>]
  chef-cli schedule resume <scheduleId> [--if-match <rev>] [--idempotency-key <key>] [--dry-run] [--endpoint <url>]
  chef-cli schedule trigger <scheduleId> [--if-match <rev>] [--idempotency-key <key>] [--dry-run] [--endpoint <url>]
  chef-cli schedule backfill <scheduleId> --start <rfc3339> --end <rfc3339> [--overlap-policy <SKIP|ALLOW|CANCEL_OTHER|BUFFER_ONE>] [--if-match <rev>] [--idempotency-key <key>] [--dry-run] [--endpoint <url>]
  chef-cli schedule delete <scheduleId> [--if-match <rev>] [--yes] [--dry-run] [--endpoint <url>]
`)
}

func scheduleCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		scheduleUsage(stderr)
		return fmt.Errorf("schedule requires a subcommand or schedule id")
	}
	if action, remaining, ok := extractScheduleAction(args); ok {
		switch action {
		case "list":
			return scheduleListCmd(ctx, remaining, stdout, stderr)
		case "get":
			return idGetCmd("schedule get", "/v1/control/schedules/{id}")(ctx, remaining, stdin, stdout, stderr)
		case "create":
			return scheduleCreateCmd(ctx, remaining, stdin, stdout, stderr)
		case "pause", "resume", "trigger":
			return scheduleActionCmd(ctx, action, remaining, stdout, stderr)
		case "backfill":
			return scheduleBackfillCmd(ctx, remaining, stdout, stderr)
		case "delete":
			return scheduleDeleteCmd(ctx, remaining, stdin, stdout, stderr)
		}
	}
	if hasCommandHelpArg(args, scheduleFlagTakesValue) {
		scheduleUsage(stdout)
		return nil
	}
	return idGetCmd("schedule", "/v1/control/schedules/{id}")(ctx, args, stdin, stdout, stderr)
}

func scheduleListCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("schedule list", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	cursor := fs.String("cursor", "", "exclusive cursor from the previous page")
	table := fs.Bool("table", false, "render schedules as a human-readable table instead of JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("schedule list does not accept positional arguments: %v", fs.Args())
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	path := "/v1/control/schedules"
	if fs.Changed("cursor") {
		c := strings.TrimSpace(*cursor)
		if c == "" {
			return fmt.Errorf("--cursor must not be empty")
		}
		path += "?" + url.Values{"cursor": []string{c}}.Encode()
	}
	if !*table {
		return getPath(ctx, ep, path, stdout)
	}
	var page struct {
		Items      []domain.Schedule `json:"items"`
		NextCursor string            `json:"next_cursor,omitempty"`
	}
	if err := getJSON(ctx, ep, path, &page); err != nil {
		return err
	}
	if err := writeSchedulesTable(stdout, page.Items); err != nil {
		return err
	}
	if page.NextCursor != "" {
		_, err = fmt.Fprintf(stderr, "next_cursor: %s\n", page.NextCursor)
		return err
	}
	return nil
}

func writeSchedulesTable(w io.Writer, items []domain.Schedule) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "ID\tCRON\tTZ\tPAUSED\tOVERLAP\tNEXT_RUN_AT\tREV"); err != nil {
		return err
	}
	for _, item := range items {
		rev := "-"
		if item.Revision > 0 {
			rev = fmt.Sprintf("rev-%d", item.Revision)
		}
		next := "-"
		if item.NextRunAt != nil {
			next = item.NextRunAt.UTC().Format(time.RFC3339)
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%t\t%s\t%s\t%s\n",
			item.ID, item.CronExpression, item.Timezone, item.Paused, item.OverlapPolicy, next, rev); err != nil {
			return err
		}
	}
	return tw.Flush()
}

func scheduleCreateCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("schedule create", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	filePath := fs.StringP("file", "f", "", "path to JSON schedule document, or '-' for stdin (required)")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated when omitted)")
	dryRun := fs.Bool("dry-run", false, "validate without persisting")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("schedule create does not accept positional arguments: %v", fs.Args())
	}
	if strings.TrimSpace(*filePath) == "" {
		return fmt.Errorf("schedule create requires --file")
	}
	payload, err := readSchedulePayload(*filePath, stdin)
	if err != nil {
		return err
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := resolveIdempotencyKey("schedule-create", "new", *dryRun, *idempotencyKey, explicitKey)
	if err != nil {
		return err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	rawurl := ep + "/v1/control/schedules"
	if *dryRun {
		rawurl += "?dry_run=true"
	}
	headers := http.Header{
		"Content-Type":    []string{"application/json"},
		"Idempotency-Key": []string{key},
	}
	return doMutatingRequest(ctx, mutatingRequest{
		method:         http.MethodPost,
		rawURL:         rawurl,
		apiPath:        "/v1/control/schedules",
		payload:        payload,
		headers:        headers,
		idempotencyKey: key,
		generatedKey:   !explicitKey,
		dryRun:         *dryRun,
	}, stdout)
}

func readSchedulePayload(path string, stdin io.Reader) ([]byte, error) {
	return readBoundedJSONInput("schedule payload", path, stdin)
}

func resolveScheduleETag(ctx context.Context, ep, id, rawIfMatch string, hasIfMatch bool) (string, error) {
	if hasIfMatch {
		return normalizeIfMatch(rawIfMatch)
	}
	var current domain.Schedule
	if err := getJSON(ctx, ep, "/v1/control/schedules/"+id, &current); err != nil {
		return "", err
	}
	if current.Revision < 1 {
		return "", fmt.Errorf("schedule %s response is missing a positive revision (%d)", id, current.Revision)
	}
	return fmt.Sprintf(`"rev-%d"`, current.Revision), nil
}

func scheduleActionCmd(ctx context.Context, verb string, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("schedule "+verb, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	ifMatch := fs.String("if-match", "", "expected revision ETag (auto-fetched when omitted)")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated when omitted)")
	dryRun := fs.Bool("dry-run", false, "validate without persisting")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("schedule %s requires exactly one schedule id", verb)
	}
	id, err := resourceID(fs.Arg(0), "schedule id")
	if err != nil {
		return err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	etag, err := resolveScheduleETag(ctx, ep, id, *ifMatch, fs.Changed("if-match"))
	if err != nil {
		return err
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := resolveIdempotencyKey("schedule-"+verb, id, *dryRun, *idempotencyKey, explicitKey)
	if err != nil {
		return err
	}
	apiPath := "/v1/control/schedules/" + id + "/" + verb
	rawurl := ep + apiPath
	if *dryRun {
		rawurl += "?dry_run=true"
	}
	headers := http.Header{
		"If-Match":        []string{etag},
		"Idempotency-Key": []string{key},
	}
	return doMutatingRequest(ctx, mutatingRequest{
		method:         http.MethodPost,
		rawURL:         rawurl,
		apiPath:        apiPath,
		headers:        headers,
		idempotencyKey: key,
		generatedKey:   !explicitKey,
		dryRun:         *dryRun,
	}, stdout)
}

func scheduleBackfillCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("schedule backfill", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	startRaw := fs.String("start", "", "backfill window start in RFC3339 UTC (required)")
	endRaw := fs.String("end", "", "backfill window end in RFC3339 UTC (required)")
	overlapRaw := fs.String("overlap-policy", "", "optional overlap policy override (SKIP, ALLOW, CANCEL_OTHER, BUFFER_ONE)")
	ifMatch := fs.String("if-match", "", "expected revision ETag (auto-fetched when omitted)")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated when omitted)")
	dryRun := fs.Bool("dry-run", false, "validate without persisting")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("schedule backfill requires exactly one schedule id")
	}
	id, err := resourceID(fs.Arg(0), "schedule id")
	if err != nil {
		return err
	}
	payload, err := buildScheduleBackfillPayload(*startRaw, *endRaw, *overlapRaw, fs.Changed("overlap-policy"))
	if err != nil {
		return err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	etag, err := resolveScheduleETag(ctx, ep, id, *ifMatch, fs.Changed("if-match"))
	if err != nil {
		return err
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := resolveIdempotencyKey("schedule-backfill", id, *dryRun, *idempotencyKey, explicitKey)
	if err != nil {
		return err
	}
	apiPath := "/v1/control/schedules/" + id + "/backfill"
	rawurl := ep + apiPath
	if *dryRun {
		rawurl += "?dry_run=true"
	}
	headers := http.Header{
		"Content-Type":    []string{"application/json"},
		"If-Match":        []string{etag},
		"Idempotency-Key": []string{key},
	}
	return doMutatingRequest(ctx, mutatingRequest{
		method:         http.MethodPost,
		rawURL:         rawurl,
		apiPath:        apiPath,
		payload:        payload,
		headers:        headers,
		idempotencyKey: key,
		generatedKey:   !explicitKey,
		dryRun:         *dryRun,
	}, stdout)
}

func buildScheduleBackfillPayload(startRaw, endRaw, overlapRaw string, overlapSet bool) ([]byte, error) {
	startAt, err := time.Parse(time.RFC3339, strings.TrimSpace(startRaw))
	if err != nil {
		return nil, fmt.Errorf("invalid --start %q: want RFC3339 timestamp", startRaw)
	}
	endAt, err := time.Parse(time.RFC3339, strings.TrimSpace(endRaw))
	if err != nil {
		return nil, fmt.Errorf("invalid --end %q: want RFC3339 timestamp", endRaw)
	}
	if endAt.Before(startAt) {
		return nil, fmt.Errorf("--end must be >= --start")
	}
	payloadMap := map[string]any{
		"start_at": startAt.UTC().Format(time.RFC3339),
		"end_at":   endAt.UTC().Format(time.RFC3339),
	}
	if overlapSet {
		p := domain.ScheduleOverlapPolicy(strings.TrimSpace(overlapRaw))
		if !p.Valid() {
			return nil, fmt.Errorf("invalid --overlap-policy %q: want SKIP, ALLOW, CANCEL_OTHER, or BUFFER_ONE", overlapRaw)
		}
		payloadMap["overlap_policy"] = string(p)
	}
	return json.Marshal(payloadMap)
}

func scheduleDeleteCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("schedule delete", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	ifMatch := fs.String("if-match", "", "expected revision ETag (auto-fetched when omitted)")
	yes := fs.Bool("yes", false, "confirm schedule deletion non-interactively")
	dryRun := fs.Bool("dry-run", false, "fetch schedule and print delete preview without deleting")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("schedule delete requires exactly one schedule id")
	}
	id, err := resourceID(fs.Arg(0), "schedule id")
	if err != nil {
		return err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	if *dryRun {
		return runScheduleDeleteDryRun(ctx, ep, id, *ifMatch, fs.Changed("if-match"), stdout)
	}
	etag, err := resolveScheduleETag(ctx, ep, id, *ifMatch, fs.Changed("if-match"))
	if err != nil {
		return err
	}
	if !*yes {
		if err := confirmScheduleDelete(stdin, stderr, id, etag); err != nil {
			return err
		}
	}
	apiPath := "/v1/control/schedules/" + id
	res, err := apiDo(ctx, http.MethodDelete, ep+apiPath, nil, http.Header{"If-Match": []string{etag}}, false)
	if err != nil {
		return err
	}
	body, err := readBody(res)
	if err != nil {
		return err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return responseError(http.MethodDelete, apiPath, res, body)
	}
	if len(body) == 0 {
		_, err = fmt.Fprintf(stdout, "deleted %s\n", id)
		return err
	}
	return writeBody(stdout, body)
}

func runScheduleDeleteDryRun(ctx context.Context, ep, id, rawIfMatch string, hasIfMatch bool, stdout io.Writer) error {
	var etag string
	if hasIfMatch {
		var err error
		etag, err = normalizeIfMatch(rawIfMatch)
		if err != nil {
			return err
		}
	}
	var current domain.Schedule
	if err := getJSON(ctx, ep, "/v1/control/schedules/"+id, &current); err != nil {
		return err
	}
	if !hasIfMatch {
		if current.Revision < 1 {
			return fmt.Errorf("schedule %s response is missing a positive revision (%d)", id, current.Revision)
		}
		etag = fmt.Sprintf(`"rev-%d"`, current.Revision)
	}
	_, err := fmt.Fprintf(stdout,
		"Dry-run: would delete schedule %s\n"+
			"  id:             %s\n"+
			"  if_match:       %s\n"+
			"  cron:           %s\n"+
			"  timezone:       %s\n"+
			"  paused:         %t\n"+
			"  overlap_policy: %s\n",
		id, id, etag, current.CronExpression, current.Timezone, current.Paused, current.OverlapPolicy,
	)
	return err
}

func confirmScheduleDelete(stdin io.Reader, stderr io.Writer, id, etag string) error {
	if _, err := fmt.Fprintf(stderr, "Delete schedule %s (If-Match: %s)? [y/N]: ", id, etag); err != nil {
		return err
	}
	if stdin == nil {
		stdin = strings.NewReader("")
	}
	line, err := bufio.NewReader(stdin).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read confirmation: %w", err)
	}
	if errors.Is(err, io.EOF) && line == "" {
		return fmt.Errorf("schedule delete requires interactive confirmation on stdin (non-interactive EOF); pass --yes to delete non-interactively or --dry-run to preview")
	}
	answer := strings.ToLower(strings.TrimSpace(line))
	if answer != "y" && answer != "yes" {
		return fmt.Errorf("schedule delete aborted by operator")
	}
	return nil
}
