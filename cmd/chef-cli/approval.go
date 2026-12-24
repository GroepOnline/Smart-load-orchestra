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
	case "--endpoint", "--cursor", "--status", "--action", "--resource-id", "--idempotency-key", "--if-match":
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

func approvalCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if action, remaining, ok := extractApprovalAction(args); ok {
		switch action {
		case "list":
			return approvalListCmd(ctx, remaining, stdout, stderr)
		case "get":
			return idGetCmd("approval get", "/v1/control/approvals/{id}")(ctx, remaining, stdin, stdout, stderr)
		case "create":
			return approvalCreateCmd(ctx, remaining, stdout, stderr)
		case "approve":
			return approvalDecisionCmd(ctx, "approve", domain.ApprovalApproved, remaining, stdin, stdout, stderr)
		case "reject":
			return approvalDecisionCmd(ctx, "reject", domain.ApprovalRejected, remaining, stdin, stdout, stderr)
		}
	}
	return idGetCmd("approval", "/v1/control/approvals/{id}")(ctx, args, stdin, stdout, stderr)
}

type approvalListRequest struct {
	endpoint string
	path     string
	status   domain.ApprovalStatus
	table    bool
}

type approvalListResponse struct {
	Items      []domain.Approval `json:"items"`
	NextCursor *string           `json:"next_cursor,omitempty"`
}

func parseApprovalListRequest(args []string, stderr io.Writer) (approvalListRequest, error) {
	var zero approvalListRequest
	fs := pflag.NewFlagSet("approval list", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	cursor := fs.String("cursor", "", "exclusive cursor from the previous page")
	status := fs.String("status", "", "filter returned approvals by status (pending, approved, rejected)")
	table := fs.Bool("table", false, "render approvals as a human-readable table")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 0 {
		return zero, fmt.Errorf("approval list does not accept positional arguments: %v", fs.Args())
	}
	var statusFilter domain.ApprovalStatus
	if fs.Changed("status") {
		statusFilter = domain.ApprovalStatus(strings.TrimSpace(*status))
		if !statusFilter.Valid() {
			return zero, fmt.Errorf("invalid --status %q: want pending, approved, or rejected", *status)
		}
	}
	path, err := approvalListPath(*cursor, fs.Changed("cursor"))
	if err != nil {
		return zero, err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	return approvalListRequest{
		endpoint: ep,
		path:     path,
		status:   statusFilter,
		table:    *table,
	}, nil
}

func approvalListCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	req, err := parseApprovalListRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	if req.status == "" && !req.table {
		return getPath(ctx, req.endpoint, req.path, stdout)
	}
	body, err := getJSONBody(ctx, req.endpoint, req.path)
	if err != nil {
		return err
	}
	var doc approvalListResponse
	if err := json.Unmarshal(body, &doc); err != nil {
		return fmt.Errorf("decode %s response: %w", req.path, err)
	}
	if req.status != "" {
		doc.Items = filterApprovalsByStatus(doc.Items, req.status)
	}
	if req.table {
		return writeApprovalsTable(stdout, doc.Items)
	}
	return writeJSONLine(stdout, doc)
}

func approvalListPath(cursor string, cursorSet bool) (string, error) {
	path := "/v1/control/approvals"
	if !cursorSet {
		return path, nil
	}
	trimmed := strings.TrimSpace(cursor)
	if trimmed == "" {
		return "", fmt.Errorf("--cursor must not be empty")
	}
	query := url.Values{}
	query.Set("cursor", trimmed)
	return path + "?" + query.Encode(), nil
}

func filterApprovalsByStatus(items []domain.Approval, status domain.ApprovalStatus) []domain.Approval {
	filtered := make([]domain.Approval, 0, len(items))
	for _, item := range items {
		if item.Status == status {
			filtered = append(filtered, item)
		}
	}
	return filtered
}

func writeApprovalsTable(w io.Writer, items []domain.Approval) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	if _, err := fmt.Fprintln(tw, "ID\tSTATUS\tACTION\tRESOURCE_ID\tREVISION\tCONSUMED"); err != nil {
		return err
	}
	for _, item := range items {
		rev := "-"
		if item.Revision > 0 {
			rev = fmt.Sprintf("rev-%d", item.Revision)
		}
		consumed := "no"
		if item.Consumption != nil {
			consumed = "yes"
		}
		if _, err := fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
			item.ID, item.Status, item.Action, item.ResourceID, rev, consumed,
		); err != nil {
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
	return withGeneratedKeyHint(writeBody(stdout, body), req.idempotencyKey, req.generatedKey, req.dryRun)
}

type approvalDecisionRequest struct {
	endpoint    string
	id          string
	path        string
	wantIfMatch string
	dryRun      bool
	yes         bool
}

func parseApprovalDecisionRequest(verb string, args []string, stderr io.Writer) (approvalDecisionRequest, error) {
	var zero approvalDecisionRequest
	fs := pflag.NewFlagSet("approval "+verb, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	ifMatch := fs.String("if-match", "", "optional revision precondition to verify against fetched record, e.g. rev-1")
	dryRun := fs.Bool("dry-run", false, "validate without persisting")
	yes := fs.Bool("yes", false, "skip interactive confirmation prompt")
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
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	return approvalDecisionRequest{
		endpoint:    ep,
		id:          id,
		path:        "/v1/control/approvals/" + id,
		wantIfMatch: wantETag,
		dryRun:      *dryRun,
		yes:         *yes,
	}, nil
}

func validateApprovalDecisionTarget(id string, current domain.Approval, wantIfMatch string) (string, error) {
	if current.Revision < 1 {
		return "", fmt.Errorf("approval %s response is missing a positive revision (%d)", id, current.Revision)
	}
	etag := fmt.Sprintf(`"rev-%d"`, current.Revision)
	if wantIfMatch != "" && wantIfMatch != etag {
		return "", fmt.Errorf("approval revision mismatch: %s is %s, not %s", id, etag, wantIfMatch)
	}
	if current.Consumption != nil {
		return "", fmt.Errorf("approval %s is already consumed", id)
	}
	if current.Status != domain.ApprovalPending {
		return "", fmt.Errorf("approval %s has status %q, want %q", id, current.Status, domain.ApprovalPending)
	}
	return etag, nil
}

func printApprovalSummary(w io.Writer, a domain.Approval) error {
	_, err := fmt.Fprintf(w,
		"Approval gate:\n  id:          %s\n  action:      %s\n  resource_id: %s\n  status:      %s\n  revision:    rev-%d\n",
		a.ID, a.Action, a.ResourceID, a.Status, a.Revision,
	)
	return err
}

func confirmApprovalDecision(stdin io.Reader, stderr io.Writer, verb string, a domain.Approval) error {
	if _, err := fmt.Fprintf(stderr, "Confirm approval %s for %s (%s on %s, rev-%d)? [y/N]: ", verb, a.ID, a.Action, a.ResourceID, a.Revision); err != nil {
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

func approvalDecisionCmd(ctx context.Context, verb string, targetStatus domain.ApprovalStatus, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	req, err := parseApprovalDecisionRequest(verb, args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	var current domain.Approval
	if err := getJSON(ctx, req.endpoint, req.path, &current); err != nil {
		return err
	}
	etag, err := validateApprovalDecisionTarget(req.id, current, req.wantIfMatch)
	if err != nil {
		return err
	}
	if err := printApprovalSummary(stderr, current); err != nil {
		return err
	}
	if !req.yes && !req.dryRun {
		if err := confirmApprovalDecision(stdin, stderr, verb, current); err != nil {
			return err
		}
	}
	current.Status = targetStatus
	payload, err := json.Marshal(current)
	if err != nil {
		return fmt.Errorf("encode approval payload: %w", err)
	}
	rawurl := req.endpoint + req.path
	if req.dryRun {
		rawurl += "?dry_run=true"
	}
	res, err := apiDo(ctx, http.MethodPut, rawurl, payload, http.Header{"If-Match": {etag}}, req.dryRun)
	if err != nil {
		return err
	}
	body, err := readBody(res)
	if err != nil {
		return err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return responseError(http.MethodPut, req.path, res, body)
	}
	return writeBody(stdout, body)
}
