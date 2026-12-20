package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func isEnrollmentSubcommand(arg string) bool {
	switch arg {
	case "list", "approve", "reject":
		return true
	default:
		return false
	}
}

func enrollmentFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--status", "--cursor", "--limit",
		"--if-match", "--system-id", "--system-revision", "--idempotency-key":
		return true
	default:
		return false
	}
}

func extractEnrollmentAction(args []string) (string, []string, bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return "", nil, false
		}
		if strings.HasPrefix(arg, "-") {
			if !strings.Contains(arg, "=") && enrollmentFlagTakesValue(arg) && i+1 < len(args) {
				i++
			}
			continue
		}
		if isEnrollmentSubcommand(arg) {
			remaining := make([]string, 0, len(args)-1)
			remaining = append(remaining, args[:i]...)
			remaining = append(remaining, args[i+1:]...)
			return arg, remaining, true
		}
		return "", nil, false
	}
	return "", nil, false
}

func enrollmentCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if action, remaining, ok := extractEnrollmentAction(args); ok {
		if action == "list" {
			return enrollmentListCmd(ctx, remaining, stdout, stderr)
		}
		return enrollmentActionCmd(ctx, action, remaining, stdout, stderr)
	}
	return idGetCmd("enrollment", "/v1/node/enroll/{id}/status")(ctx, args, stdin, stdout, stderr)
}

func enrollmentListCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("enrollment list", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	status := fs.String("status", "", "filter by registration status (pending, approved, rejected)")
	cursor := fs.String("cursor", "", "exclusive cursor from the previous page")
	limit := fs.Int("limit", 0, "maximum number of registrations to return (>= 1; server enforces max_page_limit)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	query, err := buildEnrollmentListQuery(fs, *status, *cursor, *limit)
	if err != nil {
		return err
	}
	path := "/v1/control/registrations"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}
	return getPath(ctx, ep, path, stdout)
}

func buildEnrollmentListQuery(fs *pflag.FlagSet, status, cursor string, limit int) (url.Values, error) {
	query := url.Values{}
	if fs.Changed("status") {
		s := domain.RegistrationStatus(strings.TrimSpace(status))
		if !s.Valid() {
			return nil, fmt.Errorf("invalid --status %q", status)
		}
		query.Set("status", string(s))
	}
	if fs.Changed("cursor") {
		if v := strings.TrimSpace(cursor); v != "" {
			query.Set("cursor", v)
		}
	}
	if fs.Changed("limit") {
		if limit < 1 {
			return nil, fmt.Errorf("--limit must be at least 1")
		}
		query.Set("limit", strconv.Itoa(limit))
	}
	return query, nil
}

type enrollmentActionRequest struct {
	endpoint       string
	path           string
	idempotencyKey string
	generatedKey   bool
	ifMatch        string
	body           []byte
}

type enrollmentApprovalPayload struct {
	SystemID       string `json:"system_id"`
	SystemRevision int64  `json:"system_revision"`
}

func parseEnrollmentActionRequest(action string, args []string, stderr io.Writer) (enrollmentActionRequest, error) {
	var zero enrollmentActionRequest
	fs := pflag.NewFlagSet("enrollment "+action, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated with replay hint when omitted)")
	ifMatch := fs.String("if-match", "", "revision precondition, e.g. rev-1 (required)")
	var systemID *string
	var systemRevision *int64
	if action == "approve" {
		systemID = fs.String("system-id", "", "pending System ID to bind (required)")
		systemRevision = fs.Int64("system-revision", 0, "exact reviewed System revision (required, >= 1)")
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 1 {
		return zero, fmt.Errorf("enrollment %s requires exactly one registration id", action)
	}
	id, err := resourceID(fs.Arg(0), "registration id")
	if err != nil {
		return zero, err
	}
	etag, err := parseEnrollmentIfMatch(action, *ifMatch)
	if err != nil {
		return zero, err
	}
	body, err := parseEnrollmentActionBody(action, fs, systemID, systemRevision)
	if err != nil {
		return zero, err
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := resolveIdempotencyKey(action, id, false, *idempotencyKey, explicitKey)
	if err != nil {
		return zero, err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	return enrollmentActionRequest{
		endpoint:       ep,
		path:           "/v1/control/registrations/" + id + "/" + action,
		idempotencyKey: key,
		generatedKey:   !explicitKey,
		ifMatch:        etag,
		body:           body,
	}, nil
}

func parseEnrollmentIfMatch(action, raw string) (string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", fmt.Errorf("enrollment %s requires --if-match <rev>", action)
	}
	return normalizeIfMatch(raw)
}

func parseEnrollmentActionBody(action string, fs *pflag.FlagSet, systemID *string, systemRevision *int64) ([]byte, error) {
	if action != "approve" {
		return nil, nil
	}
	trimmedID := strings.TrimSpace(*systemID)
	if trimmedID == "" {
		return nil, fmt.Errorf("enrollment approve requires --system-id <sys_id>")
	}
	if !fs.Changed("system-revision") || *systemRevision < 1 {
		return nil, fmt.Errorf("enrollment approve requires --system-revision <rev> (>= 1)")
	}
	return json.Marshal(enrollmentApprovalPayload{
		SystemID:       trimmedID,
		SystemRevision: *systemRevision,
	})
}

func enrollmentActionCmd(ctx context.Context, action string, args []string, stdout, stderr io.Writer) error {
	req, err := parseEnrollmentActionRequest(action, args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	hdr := http.Header{
		"Idempotency-Key": {req.idempotencyKey},
		"If-Match":        {req.ifMatch},
	}
	res, err := apiDo(ctx, http.MethodPost, req.endpoint+req.path, req.body, hdr, false)
	if err != nil {
		return withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey)
	}
	body, err := readBody(res)
	if err != nil {
		return withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return withGeneratedKeyHint(responseError(http.MethodPost, req.path, res, body), req.idempotencyKey, req.generatedKey)
	}
	return withGeneratedKeyHint(writeBody(stdout, body), req.idempotencyKey, req.generatedKey)
}
