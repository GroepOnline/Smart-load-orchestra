package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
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

type bulkJobCLIFilter struct {
	State        *string `json:"state,omitempty"`
	TenantID     *string `json:"tenant_id,omitempty"`
	RepositoryID *int64  `json:"repository_id,omitempty"`
	PoolID       *string `json:"pool_id,omitempty"`
}

type bulkJobCLIRequest struct {
	JobIDs []string          `json:"job_ids,omitempty"`
	Filter *bulkJobCLIFilter `json:"filter,omitempty"`
	Cursor string            `json:"cursor,omitempty"`
	Limit  int               `json:"limit,omitempty"`
	Reason string            `json:"reason,omitempty"`
}

type jobActionFlags struct {
	endpoint             *string
	idempotencyKey       *string
	dryRun               *bool
	expectedDispatchMode *string
	ids                  *[]string
	state                *string
	tenantID             *string
	repositoryID         *int64
	poolID               *string
	cursor               *string
	limit                *int
	reason               *string
	yes                  *bool
}

func registerJobActionFlags(fs *pflag.FlagSet, action string) jobActionFlags {
	keyHelp := "replay-safe Idempotency-Key header (randomly generated with replay hint when omitted)"
	if action == "cancel" {
		keyHelp = "replay-safe Idempotency-Key header (derived deterministically from cancel parameters when omitted)"
	}
	flags := jobActionFlags{
		endpoint:       fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")"),
		idempotencyKey: fs.String("idempotency-key", "", keyHelp),
		dryRun:         fs.Bool("dry-run", false, "validate without persisting"),
		ids:            fs.StringSlice("ids", nil, "comma-separated or repeated job IDs for bulk "+action),
		state:          fs.String("state", "", "filter by job state (queued, dispatching, running, reconciling, succeeded, failed, cancelled)"),
		tenantID:       fs.String("tenant-id", "", "filter by tenant_id"),
		repositoryID:   fs.Int64("repository-id", 0, "filter by positive GitHub repository_id"),
		poolID:         fs.String("pool-id", "", "filter by pool_id"),
		cursor:         fs.String("cursor", "", "exclusive pagination cursor from a previous bulk report next_cursor"),
		limit:          fs.Int("limit", 0, "maximum number of jobs to process in one bulk batch (>= 1)"),
		reason:         fs.String("reason", "", "optional operator reason recorded with the bulk "+action+" request"),
		yes:            fs.Bool("yes", false, "confirm non-dry-run filter-based bulk "+action),
	}
	if action == "retry" {
		flags.expectedDispatchMode = fs.String("expected-dispatch-mode", "", "optional expected dispatch mode (shadow, canary, or live)")
	}
	return flags
}

func runJobAction(ctx context.Context, action string, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("job "+action, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	flags := registerJobActionFlags(fs, action)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	hasIDs := fs.Changed("ids")
	hasFilter := fs.Changed("state") || fs.Changed("tenant-id") || fs.Changed("repository-id") || fs.Changed("pool-id")
	hasBulkModifier := fs.Changed("cursor") || fs.Changed("limit") || fs.Changed("reason") || fs.Changed("yes")
	if !hasIDs && !hasFilter && !hasBulkModifier {
		return runSingleJobAction(ctx, action, fs, flags, stdout)
	}
	return runBulkJobAction(ctx, action, fs, flags, hasIDs, hasFilter, stdout)
}

func runSingleJobAction(ctx context.Context, action string, fs *pflag.FlagSet, flags jobActionFlags, stdout io.Writer) error {
	if fs.NArg() != 1 {
		return fmt.Errorf("job %s requires exactly one job id (or --ids / filter flags)", action)
	}
	id, err := resourceID(fs.Arg(0), "job id")
	if err != nil {
		return err
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := resolveIdempotencyKey(action, id, *flags.dryRun, *flags.idempotencyKey, explicitKey)
	if err != nil {
		return err
	}
	ep, err := resolveEndpoint(*flags.endpoint)
	if err != nil {
		return err
	}
	path := "/v1/control/jobs/" + id + "/" + action
	rawurl, err := buildJobActionURL(ep, path, *flags.dryRun, flags.expectedDispatchMode)
	if err != nil {
		return err
	}
	req := jobActionRequest{
		endpoint:       ep,
		path:           path,
		rawurl:         rawurl,
		idempotencyKey: key,
		generatedKey:   !explicitKey,
		dryRun:         *flags.dryRun,
	}
	return executeJobActionHTTP(ctx, req, nil, stdout)
}

func runBulkJobAction(ctx context.Context, action string, fs *pflag.FlagSet, flags jobActionFlags, hasIDs, hasFilter bool, stdout io.Writer) error {
	payload, err := buildBulkJobPayload(action, fs, flags, hasIDs, hasFilter)
	if err != nil {
		return err
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode bulk %s request: %w", action, err)
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := resolveBulkIdempotencyKey(action, bodyBytes, *flags.dryRun, *flags.idempotencyKey, explicitKey)
	if err != nil {
		return err
	}
	ep, err := resolveEndpoint(*flags.endpoint)
	if err != nil {
		return err
	}
	path := "/v1/control/jobs/bulk/" + action
	rawurl, err := buildJobActionURL(ep, path, *flags.dryRun, flags.expectedDispatchMode)
	if err != nil {
		return err
	}
	req := jobActionRequest{
		endpoint:       ep,
		path:           path,
		rawurl:         rawurl,
		idempotencyKey: key,
		generatedKey:   !explicitKey,
		dryRun:         *flags.dryRun,
	}
	return executeJobActionHTTP(ctx, req, bodyBytes, stdout)
}

func validateBulkJobSelectors(action string, fs *pflag.FlagSet, flags jobActionFlags, hasIDs, hasFilter bool) error {
	if fs.NArg() != 0 {
		return fmt.Errorf("job %s does not accept positional arguments together with bulk flags", action)
	}
	if hasIDs && hasFilter {
		return fmt.Errorf("job %s accepts either --ids or filter flags, not both", action)
	}
	if !hasIDs && !hasFilter {
		return fmt.Errorf("job %s bulk flags require --ids or at least one filter (--state, --tenant-id, --repository-id, --pool-id)", action)
	}
	if hasFilter && !*flags.dryRun && !*flags.yes {
		return fmt.Errorf("job %s with filter flags requires --yes (or preview with --dry-run)", action)
	}
	return nil
}

func applyBulkJobOptions(payload *bulkJobCLIRequest, fs *pflag.FlagSet, flags jobActionFlags) error {
	if fs.Changed("limit") {
		if *flags.limit < 1 {
			return fmt.Errorf("--limit must be at least 1")
		}
		payload.Limit = *flags.limit
	}
	if fs.Changed("reason") {
		reason := strings.TrimSpace(*flags.reason)
		if len(reason) > 512 {
			return fmt.Errorf("--reason must not exceed 512 characters")
		}
		payload.Reason = reason
	}
	return nil
}

func buildBulkJobPayload(action string, fs *pflag.FlagSet, flags jobActionFlags, hasIDs, hasFilter bool) (bulkJobCLIRequest, error) {
	var zero bulkJobCLIRequest
	if err := validateBulkJobSelectors(action, fs, flags, hasIDs, hasFilter); err != nil {
		return zero, err
	}
	var payload bulkJobCLIRequest
	if hasIDs {
		ids, err := parseBulkJobIDs(*flags.ids)
		if err != nil {
			return zero, err
		}
		if fs.Changed("cursor") && strings.TrimSpace(*flags.cursor) != "" {
			return zero, fmt.Errorf("--cursor is only supported with filter flags")
		}
		payload.JobIDs = ids
	} else {
		filter, err := parseBulkJobFilter(fs, flags)
		if err != nil {
			return zero, err
		}
		payload.Filter = &filter
		if fs.Changed("cursor") {
			payload.Cursor = strings.TrimSpace(*flags.cursor)
		}
	}
	if err := applyBulkJobOptions(&payload, fs, flags); err != nil {
		return zero, err
	}
	return payload, nil
}

func parseBulkJobIDs(rawIDs []string) ([]string, error) {
	if len(rawIDs) == 0 {
		return nil, fmt.Errorf("--ids must contain at least one job id")
	}
	ids := make([]string, 0, len(rawIDs))
	for _, raw := range rawIDs {
		trimmed := strings.TrimSpace(raw)
		if _, err := resourceID(trimmed, "job id"); err != nil {
			return nil, err
		}
		ids = append(ids, trimmed)
	}
	return ids, nil
}

func parseBulkJobFilter(fs *pflag.FlagSet, flags jobActionFlags) (bulkJobCLIFilter, error) {
	var filter bulkJobCLIFilter
	if fs.Changed("state") {
		s := domain.JobState(strings.TrimSpace(*flags.state))
		if !s.Valid() {
			return bulkJobCLIFilter{}, fmt.Errorf("invalid --state %q", *flags.state)
		}
		v := string(s)
		filter.State = &v
	}
	if fs.Changed("tenant-id") {
		v := strings.TrimSpace(*flags.tenantID)
		if v == "" {
			return bulkJobCLIFilter{}, fmt.Errorf("--tenant-id must not be empty")
		}
		filter.TenantID = &v
	}
	if fs.Changed("repository-id") {
		v := *flags.repositoryID
		if v < 1 || v > 9007199254740991 {
			return bulkJobCLIFilter{}, fmt.Errorf("--repository-id must be a positive integer")
		}
		filter.RepositoryID = &v
	}
	if fs.Changed("pool-id") {
		v := strings.TrimSpace(*flags.poolID)
		if v == "" {
			return bulkJobCLIFilter{}, fmt.Errorf("--pool-id must not be empty")
		}
		filter.PoolID = &v
	}
	return filter, nil
}

func resolveBulkIdempotencyKey(action string, body []byte, dryRun bool, raw string, explicit bool) (string, error) {
	if explicit {
		return resolveIdempotencyKey(action, "", dryRun, raw, true)
	}
	if action == "cancel" {
		h := sha256.New()
		_, _ = h.Write([]byte("bulk-cancel\x00"))
		_, _ = h.Write(body)
		_, _ = h.Write([]byte(fmt.Sprintf("\x00%t", dryRun)))
		return fmt.Sprintf("cli-bulk-cancel-%s", hex.EncodeToString(h.Sum(nil)[:16])), nil
	}
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate idempotency key: %w", err)
	}
	return fmt.Sprintf("cli-bulk-%s-%s", action, hex.EncodeToString(buf[:])), nil
}

func buildJobActionURL(endpoint, path string, dryRun bool, expectedDispatchMode *string) (string, error) {
	query := url.Values{}
	if dryRun {
		query.Set("dry_run", "true")
	}
	if expectedDispatchMode != nil && *expectedDispatchMode != "" {
		mode, err := validateExpectedDispatchMode(*expectedDispatchMode)
		if err != nil {
			return "", err
		}
		query.Set("expected_dispatch_mode", mode)
	}
	rawurl := endpoint + path
	if encoded := query.Encode(); encoded != "" {
		rawurl += "?" + encoded
	}
	return rawurl, nil
}

func executeJobActionHTTP(ctx context.Context, req jobActionRequest, payload []byte, stdout io.Writer) error {
	hdr := http.Header{"Idempotency-Key": {req.idempotencyKey}}
	if payload != nil {
		hdr.Set("Content-Type", "application/json")
	}
	res, err := apiDo(ctx, http.MethodPost, req.rawurl, payload, hdr, req.dryRun)
	if err != nil {
		if req.generatedKey {
			return fmt.Errorf("%w (retry safely with --idempotency-key %s)", err, req.idempotencyKey)
		}
		return err
	}
	body, err := readBody(res)
	if err != nil {
		if req.generatedKey {
			return fmt.Errorf("%w (retry safely with --idempotency-key %s)", err, req.idempotencyKey)
		}
		return err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return responseError(http.MethodPost, req.path, res, body)
	}
	return writeBody(stdout, body)
}
