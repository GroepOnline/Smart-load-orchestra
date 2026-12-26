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
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/spf13/pflag"
)

type cliBulkJobFilter struct {
	State        string `json:"state,omitempty"`
	TenantID     string `json:"tenant_id,omitempty"`
	RepositoryID int64  `json:"repository_id,omitempty"`
	PoolID       string `json:"pool_id,omitempty"`
}

type cliBulkJobRequest struct {
	JobIDs []string          `json:"job_ids,omitempty"`
	Filter *cliBulkJobFilter `json:"filter,omitempty"`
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
	retryFlags           retryJobOverrideFlags
}

func registerJobActionFlags(fs *pflag.FlagSet, action string) jobActionFlags {
	keyHelp := "replay-safe Idempotency-Key header (randomly generated with replay hint when omitted)"
	if action == "cancel" {
		keyHelp = "replay-safe Idempotency-Key header (derived deterministically from cancel parameters when omitted)"
	}
	f := jobActionFlags{
		endpoint:       fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")"),
		idempotencyKey: fs.String("idempotency-key", "", keyHelp),
		dryRun:         fs.Bool("dry-run", false, "validate and preview without persisting"),
		ids:            fs.StringSlice("ids", nil, "explicit job IDs for bulk "+action+" (comma-separated or repeatable)"),
		state:          fs.String("state", "", "bulk filter by job state (queued, dispatching, running, reconciling, succeeded, failed, cancelled)"),
		tenantID:       fs.String("tenant-id", "", "bulk filter by tenant_id"),
		repositoryID:   fs.Int64("repository-id", 0, "bulk filter by positive GitHub repository_id"),
		poolID:         fs.String("pool-id", "", "bulk filter by pool_id (or override pool_id for single-job retry)"),
		cursor:         fs.String("cursor", "", "optional exclusive pagination cursor for resuming a truncated bulk filter batch"),
		limit:          fs.Int("limit", 0, "maximum number of jobs to process in one bulk batch (>= 1)"),
		reason:         fs.String("reason", "", "optional operator reason recorded with the bulk report"),
		yes:            fs.Bool("yes", false, "confirm bulk "+action+" when using filter flags without --dry-run"),
	}
	if action == "retry" {
		f.expectedDispatchMode = fs.String("expected-dispatch-mode", "", "optional expected dispatch mode (shadow, canary, or live)")
		f.retryFlags = registerRetryJobOverrideFlags(fs, f.poolID)
	}
	return f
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
	if hasBulkJobFlags(action, fs) {
		return runBulkJobAction(ctx, action, fs, flags, stdout)
	}
	return runSingleJobAction(ctx, action, fs, flags, stdout)
}

func hasBulkJobFlags(action string, fs *pflag.FlagSet) bool {
	for _, name := range []string{"ids", "state", "tenant-id", "repository-id", "cursor", "limit", "reason", "yes"} {
		if fs.Changed(name) {
			return true
		}
	}
	if fs.Changed("pool-id") {
		if action == "retry" && fs.NArg() == 1 {
			return false
		}
		return true
	}
	return false
}

func runSingleJobAction(ctx context.Context, action string, fs *pflag.FlagSet, flags jobActionFlags, stdout io.Writer) error {
	if fs.NArg() != 1 {
		return fmt.Errorf("job %s requires exactly one job id", action)
	}
	id, err := resourceID(fs.Arg(0), "job id")
	if err != nil {
		return err
	}
	var reqBody []byte
	if action == "retry" {
		reqBody, err = buildRetryJobRequestBody(fs, flags.retryFlags)
		if err != nil {
			return err
		}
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
	return executeJobActionHTTP(ctx, jobActionRequest{
		endpoint:       ep,
		path:           path,
		rawurl:         rawurl,
		idempotencyKey: key,
		generatedKey:   !explicitKey,
		dryRun:         *flags.dryRun,
	}, reqBody, stdout)
}

func runBulkJobAction(ctx context.Context, action string, fs *pflag.FlagSet, flags jobActionFlags, stdout io.Writer) error {
	if fs.NArg() != 0 {
		return fmt.Errorf("job %s cannot combine positional job id with bulk flags", action)
	}
	if action == "retry" && hasRetryOverrideOnlyFlags(fs) {
		return fmt.Errorf("job retry override flags are only supported for single-job retry")
	}
	payload, err := buildBulkJobPayload(action, fs, flags)
	if err != nil {
		return err
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal bulk %s request: %w", action, err)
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
	return executeJobActionHTTP(ctx, jobActionRequest{
		endpoint:       ep,
		path:           path,
		rawurl:         rawurl,
		idempotencyKey: key,
		generatedKey:   !explicitKey,
		dryRun:         *flags.dryRun,
	}, bodyBytes, stdout)
}

func buildBulkJobPayload(action string, fs *pflag.FlagSet, flags jobActionFlags) (cliBulkJobRequest, error) {
	var zero cliBulkJobRequest
	hasIDs := fs.Changed("ids")
	hasFilter := hasBulkFilterFlags(fs)
	if err := validateBulkSelectorCombination(action, hasIDs, hasFilter, *flags.yes, *flags.dryRun); err != nil {
		return zero, err
	}
	req, err := buildBulkSelectorPayload(fs, flags, hasIDs)
	if err != nil {
		return zero, err
	}
	if err := applyBulkOptionalFields(fs, flags, &req); err != nil {
		return zero, err
	}
	return req, nil
}

func hasBulkFilterFlags(fs *pflag.FlagSet) bool {
	return fs.Changed("state") || fs.Changed("tenant-id") || fs.Changed("repository-id") || fs.Changed("pool-id")
}

func validateBulkSelectorCombination(action string, hasIDs, hasFilter, yes, dryRun bool) error {
	if hasIDs && hasFilter {
		return fmt.Errorf("job %s accepts either --ids or filter flags, not both", action)
	}
	if !hasIDs && !hasFilter {
		return fmt.Errorf("job %s requires a job id, --ids, or at least one filter flag (--state, --tenant-id, --repository-id, --pool-id)", action)
	}
	if hasFilter && !yes && !dryRun {
		return fmt.Errorf("job %s with filter flags requires --yes or --dry-run", action)
	}
	return nil
}

func buildBulkSelectorPayload(fs *pflag.FlagSet, flags jobActionFlags, hasIDs bool) (cliBulkJobRequest, error) {
	var req cliBulkJobRequest
	if hasIDs {
		if fs.Changed("cursor") && strings.TrimSpace(*flags.cursor) != "" {
			return req, fmt.Errorf("--cursor is only supported with filter flags")
		}
		ids, err := normalizeBulkJobIDs(*flags.ids)
		if err != nil {
			return req, err
		}
		req.JobIDs = ids
		return req, nil
	}
	filter, err := buildBulkJobFilter(fs, flags)
	if err != nil {
		return req, err
	}
	req.Filter = &filter
	if fs.Changed("cursor") {
		req.Cursor = strings.TrimSpace(*flags.cursor)
	}
	return req, nil
}

func applyBulkOptionalFields(fs *pflag.FlagSet, flags jobActionFlags, req *cliBulkJobRequest) error {
	if fs.Changed("limit") {
		if *flags.limit < 1 {
			return fmt.Errorf("--limit must be at least 1")
		}
		req.Limit = *flags.limit
	}
	if fs.Changed("reason") {
		reason := strings.TrimSpace(*flags.reason)
		if utf8.RuneCountInString(reason) > 512 {
			return fmt.Errorf("--reason must be at most 512 characters")
		}
		req.Reason = reason
	}
	return nil
}

func normalizeBulkJobIDs(rawIDs []string) ([]string, error) {
	seen := make(map[string]struct{}, len(rawIDs))
	ids := make([]string, 0, len(rawIDs))
	for _, raw := range rawIDs {
		id, err := resourceID(raw, "job id")
		if err != nil {
			return nil, err
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		return nil, fmt.Errorf("--ids must contain at least one job id")
	}
	sort.Strings(ids)
	return ids, nil
}

func buildBulkJobFilter(fs *pflag.FlagSet, flags jobActionFlags) (cliBulkJobFilter, error) {
	var filter cliBulkJobFilter
	if fs.Changed("state") {
		s := domain.JobState(strings.TrimSpace(*flags.state))
		if !s.Valid() {
			return filter, fmt.Errorf("invalid --state %q", *flags.state)
		}
		filter.State = string(s)
	}
	if fs.Changed("tenant-id") {
		v := strings.TrimSpace(*flags.tenantID)
		if v == "" {
			return filter, fmt.Errorf("--tenant-id must not be empty")
		}
		filter.TenantID = v
	}
	if fs.Changed("repository-id") {
		if *flags.repositoryID < 1 || *flags.repositoryID > 9007199254740991 {
			return filter, fmt.Errorf("--repository-id must be a positive integer")
		}
		filter.RepositoryID = *flags.repositoryID
	}
	if fs.Changed("pool-id") {
		v := strings.TrimSpace(*flags.poolID)
		if v == "" {
			return filter, fmt.Errorf("--pool-id must not be empty")
		}
		filter.PoolID = v
	}
	return filter, nil
}

func resolveBulkIdempotencyKey(action string, payload []byte, dryRun bool, raw string, explicit bool) (string, error) {
	if explicit {
		key := strings.TrimSpace(raw)
		if key == "" || len(key) > 256 || strings.ContainsAny(key, "\r\n") {
			return "", fmt.Errorf("invalid --idempotency-key %q", raw)
		}
		return key, nil
	}
	if action == "cancel" {
		h := sha256.New()
		_, _ = h.Write([]byte("bulk-cancel\x00"))
		_, _ = h.Write(payload)
		_, _ = fmt.Fprintf(h, "\x00%t", dryRun)
		return fmt.Sprintf("cli-bulk-cancel-%s", hex.EncodeToString(h.Sum(nil)[:16])), nil
	}
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate idempotency key: %w", err)
	}
	return fmt.Sprintf("cli-bulk-%s-%s", action, hex.EncodeToString(buf[:])), nil
}

func executeJobActionHTTP(ctx context.Context, req jobActionRequest, payload []byte, stdout io.Writer) error {
	hdr := http.Header{"Idempotency-Key": {req.idempotencyKey}}
	if len(payload) > 0 {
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
