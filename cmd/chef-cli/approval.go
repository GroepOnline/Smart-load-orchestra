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
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func isApprovalSubcommand(arg string) bool {
	switch arg {
	case "list", "get", "create", "approve", "reject":
		return true
	default:
		return false
	}
}

func approvalFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--status", "--cursor", "--limit", "--action", "--resource-id", "--idempotency-key", "--if-match":
		return true
	default:
		return false
	}
}

func extractApprovalAction(args []string) (string, []string, bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return "", nil, false
		}
		if strings.HasPrefix(arg, "-") {
			if !strings.Contains(arg, "=") && approvalFlagTakesValue(arg) && i+1 < len(args) {
				i++
			}
			continue
		}
		if isApprovalSubcommand(arg) {
			remaining := make([]string, 0, len(args)-1)
			remaining = append(remaining, args[:i]...)
			remaining = append(remaining, args[i+1:]...)
			return arg, remaining, true
		}
		return "", nil, false
	}
	return "", nil, false
}

func approvalUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli approval <approvalId> [--endpoint <url>]
  chef-cli approval get <approvalId> [--endpoint <url>]
  chef-cli approval list [--cursor <cursor>] [--endpoint <url>]
  chef-cli approval create --action <systems:delete|budgets:increase|deploy:prod|dlq:replay> --resource-id <id> [--idempotency-key <key>] [--dry-run] [--endpoint <url>]
  chef-cli approval approve <approvalId> [--if-match <rev>] [--dry-run] [--endpoint <url>]
  chef-cli approval reject <approvalId> [--if-match <rev>] [--dry-run] [--endpoint <url>]
`)
}

func approvalCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		approvalUsage(stderr)
		return fmt.Errorf("approval requires a subcommand or approval id")
	}
	if action, remaining, ok := extractApprovalAction(args); ok {
		switch action {
		case "list":
			return approvalListCmd(ctx, remaining, stdout, stderr)
		case "get":
			return idGetCmd("approval get", "/v1/control/approvals/{id}")(ctx, remaining, stdin, stdout, stderr)
		case "create":
			return approvalCreateCmd(ctx, remaining, stdout, stderr)
		case "approve":
			return approvalDecisionCmd(ctx, "approve", remaining, stdin, stdout, stderr)
		case "reject":
			return approvalDecisionCmd(ctx, "reject", remaining, stdin, stdout, stderr)
		}
	}
	if hasCommandHelpArg(args, approvalFlagTakesValue) {
		approvalUsage(stdout)
		return nil
	}
	return idGetCmd("approval", "/v1/control/approvals/{id}")(ctx, args, stdin, stdout, stderr)
}

func approvalListCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("approval list", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	status := fs.String("status", "", "filter by approval status (pending, approved, rejected)")
	cursor := fs.String("cursor", "", "exclusive cursor from the previous page")
	limit := fs.Int("limit", 0, "maximum number of approvals to return (>= 1; server enforces max_page_limit)")
	table := fs.Bool("table", false, "render approvals as a human-readable table instead of JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("approval list does not accept positional arguments: %v", fs.Args())
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	query, err := buildApprovalListQuery(fs, *status, *cursor, *limit)
	if err != nil {
		return err
	}
	path := "/v1/control/approvals"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}
	if !*table {
		return getPath(ctx, ep, path, stdout)
	}
	var page struct {
		Items      []domain.Approval `json:"items"`
		NextCursor string            `json:"next_cursor,omitempty"`
	}
	if err := getJSON(ctx, ep, path, &page); err != nil {
		return err
	}
	if err := writeApprovalsTable(stdout, page.Items); err != nil {
		return err
	}
	if page.NextCursor != "" {
		_, err = fmt.Fprintf(stderr, "next_cursor: %s\n", page.NextCursor)
		return err
	}
	return nil
}

func buildApprovalListQuery(fs *pflag.FlagSet, status, cursor string, limit int) (url.Values, error) {
	query := url.Values{}
	if fs.Changed("status") {
		s := domain.ApprovalStatus(strings.TrimSpace(status))
		if !s.Valid() {
			return nil, fmt.Errorf("invalid --status %q: want pending, approved, or rejected", status)
		}
		query.Set("status", string(s))
	}
	if fs.Changed("cursor") {
		v := strings.TrimSpace(cursor)
		if v == "" {
			return nil, fmt.Errorf("--cursor must not be empty")
		}
		query.Set("cursor", v)
	}
	if fs.Changed("limit") {
		if limit < 1 {
			return nil, fmt.Errorf("--limit must be a positive integer")
		}
		query.Set("limit", strconv.Itoa(limit))
	}
	return query, nil
}

func writeApprovalsTable(w io.Writer, items []domain.Approval) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "ID\tSTATUS\tACTION\tRESOURCE_ID\tREV\tREVIEWER\tCONSUMED"); err != nil {
		return err
	}
	for _, item := range items {
		rev := "-"
		if item.Revision > 0 {
			rev = fmt.Sprintf("rev-%d", item.Revision)
		}
		reviewer := "-"
		if item.Reviewer != nil && *item.Reviewer != "" {
			reviewer = *item.Reviewer
		}
		consumed := "no"
		if item.Consumption != nil {
			consumed = "yes"
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			item.ID, item.Status, item.Action, item.ResourceID, rev, reviewer, consumed); err != nil {
			return err
		}
	}
	return tw.Flush()
}

type approvalCreateRequest struct {
	rawurl         string
	action         domain.ApprovalAction
	resourceID     string
	idempotencyKey string
	generatedKey   bool
	dryRun         bool
}

func parseApprovalCreateRequest(args []string, stderr io.Writer) (approvalCreateRequest, error) {
	var zero approvalCreateRequest
	fs := pflag.NewFlagSet("approval create", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	action := fs.String("action", "", "guarded action (systems:delete, budgets:increase, deploy:prod, dlq:replay) (required)")
	resID := fs.String("resource-id", "", "target resource identifier (required)")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated with replay hint when omitted)")
	dryRun := fs.Bool("dry-run", false, "validate without persisting")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 0 {
		return zero, fmt.Errorf("approval create does not accept positional arguments: %v", fs.Args())
	}
	act := domain.ApprovalAction(strings.TrimSpace(*action))
	if !act.Valid() {
		return zero, fmt.Errorf("invalid --action %q: want systems:delete, budgets:increase, deploy:prod, or dlq:replay", *action)
	}
	trimmedResourceID := strings.TrimSpace(*resID)
	if trimmedResourceID == "" {
		return zero, fmt.Errorf("approval create requires --resource-id")
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := resolveIdempotencyKey("approval-create", trimmedResourceID, *dryRun, *idempotencyKey, explicitKey)
	if err != nil {
		return zero, err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	rawurl := ep + "/v1/control/approvals"
	if *dryRun {
		rawurl += "?dry_run=true"
	}
	return approvalCreateRequest{
		rawurl:         rawurl,
		action:         act,
		resourceID:     trimmedResourceID,
		idempotencyKey: key,
		generatedKey:   !explicitKey,
		dryRun:         *dryRun,
	}, nil
}

func approvalCreateCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	req, err := parseApprovalCreateRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	payload, err := json.Marshal(struct {
		Action     domain.ApprovalAction `json:"action"`
		ResourceID string                `json:"resource_id"`
		Status     domain.ApprovalStatus `json:"status"`
	}{
		Action:     req.action,
		ResourceID: req.resourceID,
		Status:     domain.ApprovalPending,
	})
	if err != nil {
		return fmt.Errorf("encode approval payload: %w", err)
	}
	hdr := http.Header{"Idempotency-Key": {req.idempotencyKey}}
	res, err := apiDo(ctx, http.MethodPost, req.rawurl, payload, hdr, req.dryRun)
	if err != nil {
		return withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey, req.dryRun)
	}
	body, err := readBody(res)
	if err != nil {
		return withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey, req.dryRun)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return withGeneratedKeyHint(responseError(http.MethodPost, "/v1/control/approvals", res, body), req.idempotencyKey, req.generatedKey, req.dryRun)
	}
	return withCommittedWriteKeyHint(writeBody(stdout, body), req.idempotencyKey, req.generatedKey, req.dryRun)
}

type approvalDecisionRequest struct {
	endpoint       string
	id             string
	getPath        string
	actionPath     string
	wantIfMatch    string
	idempotencyKey string
	generatedKey   bool
	yes            bool
	dryRun         bool
}

func parseApprovalDecisionRequest(verb string, args []string, stderr io.Writer) (approvalDecisionRequest, error) {
	var zero approvalDecisionRequest
	fs := pflag.NewFlagSet("approval "+verb, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	ifMatch := fs.String("if-match", "", "optional revision precondition to verify against fetched record, e.g. rev-1")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated with replay hint when omitted)")
	yes := fs.Bool("yes", false, "confirm approval decision non-interactively after printing gate preview")
	dryRun := fs.Bool("dry-run", false, "validate without persisting")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 1 {
		return zero, fmt.Errorf("approval %s requires exactly one approval id", verb)
	}
	id, err := resourceID(fs.Arg(0), "approval id")
	if err != nil {
		return zero, err
	}
	var wantETag string
	if fs.Changed("if-match") {
		wantETag, err = normalizeIfMatch(*ifMatch)
		if err != nil {
			return zero, err
		}
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := resolveIdempotencyKey("approval-"+verb, id, *dryRun, *idempotencyKey, explicitKey)
	if err != nil {
		return zero, err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	getPath := "/v1/control/approvals/" + id
	return approvalDecisionRequest{
		endpoint:       ep,
		id:             id,
		getPath:        getPath,
		actionPath:     getPath + "/" + verb,
		wantIfMatch:    wantETag,
		idempotencyKey: key,
		generatedKey:   !explicitKey,
		yes:            *yes,
		dryRun:         *dryRun,
	}, nil
}

func printApprovalGatePreview(w io.Writer, a domain.Approval) error {
	consumed := "no"
	if a.Consumption != nil {
		consumed = "yes"
	}
	_, err := fmt.Fprintf(w,
		"Approval gate preview:\n  id:          %s\n  action:      %s\n  resource_id: %s\n  status:      %s\n  revision:    rev-%d\n  consumed:    %s\n",
		a.ID, a.Action, a.ResourceID, a.Status, a.Revision, consumed,
	)
	return err
}

func confirmApprovalDecision(stdin io.Reader, stderr io.Writer, verb string, a domain.Approval) error {
	titleVerb := strings.ToUpper(verb[:1]) + verb[1:]
	if _, err := fmt.Fprintf(stderr, "%s approval %s (action=%s, resource_id=%s, rev-%d)? [y/N]: ", titleVerb, a.ID, a.Action, a.ResourceID, a.Revision); err != nil {
		return err
	}
	line, err := bufio.NewReader(stdin).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("read confirmation: %w", err)
	}
	answer := strings.ToLower(strings.TrimSpace(line))
	if answer != "y" && answer != "yes" {
		return fmt.Errorf("approval %s aborted by operator", verb)
	}
	return nil
}

func prepareApprovalDecision(ctx context.Context, req approvalDecisionRequest, verb string, stdin io.Reader, stderr io.Writer) (string, error) {
	var current domain.Approval
	if err := getJSON(ctx, req.endpoint, req.getPath, &current); err != nil {
		return "", err
	}
	if current.Revision < 1 {
		return "", fmt.Errorf("approval %s response is missing a positive revision (%d)", req.id, current.Revision)
	}
	etag := fmt.Sprintf(`"rev-%d"`, current.Revision)
	if !req.generatedKey && !req.dryRun {
		// Explicit --idempotency-key may be replaying a committed decision whose
		// response was lost; let the request reach the server with the caller's
		// --if-match precondition when provided.
		if req.wantIfMatch != "" {
			etag = req.wantIfMatch
		}
	} else {
		if req.wantIfMatch != "" && req.wantIfMatch != etag {
			return "", fmt.Errorf("approval revision mismatch: %s is %s, not %s", req.id, etag, req.wantIfMatch)
		}
		if current.Consumption != nil {
			return "", fmt.Errorf("approval %s has already been consumed", req.id)
		}
		if current.Status != domain.ApprovalPending {
			return "", fmt.Errorf("approval %s has status %q, want %q", req.id, current.Status, domain.ApprovalPending)
		}
	}
	if err := printApprovalGatePreview(stderr, current); err != nil {
		return "", err
	}
	if !req.yes && !req.dryRun {
		if err := confirmApprovalDecision(stdin, stderr, verb, current); err != nil {
			return "", err
		}
	}
	return etag, nil
}

func approvalDecisionHintKey(key, etag string) string {
	return key + " --if-match " + strings.Trim(etag, `"`)
}

func approvalDecisionCmd(ctx context.Context, verb string, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	req, err := parseApprovalDecisionRequest(verb, args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	etag, err := prepareApprovalDecision(ctx, req, verb, stdin, stderr)
	if err != nil {
		return err
	}
	rawurl := req.endpoint + req.actionPath
	if req.dryRun {
		rawurl += "?dry_run=true"
	}
	hdr := http.Header{
		"Idempotency-Key": {req.idempotencyKey},
		"If-Match":        {etag},
	}
	hintKey := approvalDecisionHintKey(req.idempotencyKey, etag)
	res, err := apiDo(ctx, http.MethodPost, rawurl, nil, hdr, req.dryRun)
	if err != nil {
		return withGeneratedKeyHint(err, hintKey, req.generatedKey, req.dryRun)
	}
	body, err := readBody(res)
	if err != nil {
		return withGeneratedKeyHint(err, hintKey, req.generatedKey, req.dryRun)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return withGeneratedKeyHint(responseError(http.MethodPost, req.actionPath, res, body), hintKey, req.generatedKey, req.dryRun)
	}
	return withCommittedWriteKeyHint(writeBody(stdout, body), hintKey, req.generatedKey, req.dryRun)
}
