package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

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
	case "--endpoint", "--cursor", "--action", "--resource-id", "--idempotency-key", "--if-match":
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
			return approvalDecisionCmd(ctx, "approve", domain.ApprovalApproved, remaining, stdout, stderr)
		case "reject":
			return approvalDecisionCmd(ctx, "reject", domain.ApprovalRejected, remaining, stdout, stderr)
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
	cursor := fs.String("cursor", "", "exclusive cursor from the previous page")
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
	return getPath(ctx, ep, approvalListPath(*cursor), stdout)
}

func approvalListPath(cursor string) string {
	path := "/v1/control/approvals"
	if trimmed := strings.TrimSpace(cursor); trimmed != "" {
		query := url.Values{}
		query.Set("cursor", trimmed)
		path += "?" + query.Encode()
	}
	return path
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
		return withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey)
	}
	body, err := readBody(res)
	if err != nil {
		return withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return withGeneratedKeyHint(responseError(http.MethodPost, "/v1/control/approvals", res, body), req.idempotencyKey, req.generatedKey)
	}
	return withGeneratedKeyHint(writeBody(stdout, body), req.idempotencyKey, req.generatedKey)
}

type approvalDecisionRequest struct {
	endpoint    string
	id          string
	path        string
	wantIfMatch string
	dryRun      bool
}

func parseApprovalDecisionRequest(verb string, args []string, stderr io.Writer) (approvalDecisionRequest, error) {
	var zero approvalDecisionRequest
	fs := pflag.NewFlagSet("approval "+verb, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	ifMatch := fs.String("if-match", "", "optional revision precondition to verify against fetched record, e.g. rev-1")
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
	}, nil
}

func approvalDecisionCmd(ctx context.Context, verb string, targetStatus domain.ApprovalStatus, args []string, stdout, stderr io.Writer) error {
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
	if current.Revision < 1 {
		return fmt.Errorf("approval %s response is missing a positive revision (%d)", req.id, current.Revision)
	}
	etag := fmt.Sprintf(`"rev-%d"`, current.Revision)
	if req.wantIfMatch != "" && req.wantIfMatch != etag {
		return fmt.Errorf("approval revision mismatch: %s is %s, not %s", req.id, etag, req.wantIfMatch)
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
