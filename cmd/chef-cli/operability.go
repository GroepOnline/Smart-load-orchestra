package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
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

func resourceID(value, name string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" || strings.ContainsAny(value, "/?#") || strings.Contains(value, "..") {
		return "", fmt.Errorf("invalid %s %q", name, value)
	}
	return url.PathEscape(value), nil
}

func parseEndpointOnly(command string, args []string, stderr io.Writer) (string, error) {
	fs := pflag.NewFlagSet(command, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return "", errHelpShown
		}
		return "", err
	}
	if fs.NArg() != 0 {
		return "", fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	return resolveEndpoint(*endpoint)
}

func getPath(ctx context.Context, endpoint, path string, stdout io.Writer) error {
	res, err := apiDo(ctx, http.MethodGet, endpoint+path, nil, nil, false)
	if err != nil {
		return err
	}
	body, err := readBody(res)
	if err != nil {
		return err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return responseError(http.MethodGet, path, res, body)
	}
	return writeBody(stdout, body)
}

func fixedGetCmd(path string) commandFunc {
	return func(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
		endpoint, err := parseEndpointOnly(strings.TrimPrefix(path, "/"), args, stderr)
		if errors.Is(err, errHelpShown) {
			return nil
		}
		if err != nil {
			return err
		}
		return getPath(ctx, endpoint, path, stdout)
	}
}

func idGetCmd(name, template string) commandFunc {
	return func(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
		fs := pflag.NewFlagSet(name, pflag.ContinueOnError)
		fs.SetOutput(stderr)
		argName := "<id>"
		if name == "job" {
			argName = "<job-id>"
		}
		setFlagUsage(fs, usageSpec{
			UsageLines: []string{fmt.Sprintf("chef-cli %s %s [flags]", name, argName)},
		})
		endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
		if err := fs.Parse(args); err != nil {
			if errors.Is(err, pflag.ErrHelp) {
				return nil
			}
			return err
		}
		if fs.NArg() != 1 {
			return fmt.Errorf("%s requires exactly one id", name)
		}
		id, err := resourceID(fs.Arg(0), name+" id")
		if err != nil {
			return err
		}
		ep, err := resolveEndpoint(*endpoint)
		if err != nil {
			return err
		}
		return getPath(ctx, ep, strings.Replace(template, "{id}", id, 1), stdout)
	}
}

func extractJobAction(args []string) (string, []string, bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return "", nil, false
		}
		if strings.HasPrefix(arg, "-") {
			if !strings.Contains(arg, "=") && jobFlagTakesValue(arg) && i+1 < len(args) {
				i++
			}
			continue
		}
		switch arg {
		case "list", "submit", "watch", "cancel", "retry":
			remaining := make([]string, 0, len(args)-1)
			remaining = append(remaining, args[:i]...)
			remaining = append(remaining, args[i+1:]...)
			return arg, remaining, true
		}
		return "", nil, false
	}
	return "", nil, false
}

func jobFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--file", "--idempotency-key", "--expected-dispatch-mode",
		"--poll-interval", "--timeout",
		"--state", "--tenant-id", "--repository-id", "--pool-id", "--cursor", "--limit":
		return true
	default:
		return false
	}
}

func isJobHelpRequest(args []string) bool {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return false
		}
		if arg == "-h" || arg == "--help" {
			return true
		}
		if strings.HasPrefix(arg, "-") {
			if !strings.Contains(arg, "=") && jobFlagTakesValue(arg) && i+1 < len(args) {
				i++
			}
			continue
		}
		return arg == "help"
	}
	return false
}

func printJobUsage(w io.Writer) {
	fs := pflag.NewFlagSet("job", pflag.ContinueOnError)
	fs.SetOutput(w)
	fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	writeFlagUsage(fs, usageSpec{
		UsageLines: []string{
			"chef-cli job <job-id> [flags]",
			"chef-cli job list [flags]",
			"chef-cli job submit --file <path|-> [flags]",
			"chef-cli job watch <job-id> [flags]",
			"chef-cli job cancel <job-id> [flags]",
			"chef-cli job retry <job-id> [flags]",
		},
		Subcommands: []subcommandUsage{
			{Name: "list", Desc: "List jobs with optional state, tenant, repository, pool, and pagination filters"},
			{Name: "submit", Desc: "Submit a job admission document and optionally watch it"},
			{Name: "watch", Desc: "Wait for a job to reach a terminal state"},
			{Name: "cancel", Desc: "Cancel a job (supports --idempotency-key, --dry-run)"},
			{Name: "retry", Desc: "Retry a job (supports --idempotency-key, --dry-run, --expected-dispatch-mode)"},
		},
	})
}

func jobCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if action, remaining, ok := extractJobAction(args); ok {
		switch action {
		case "list":
			return jobListCmd(ctx, remaining, stdout, stderr)
		case "submit":
			return jobSubmitCmd(ctx, remaining, stdin, stdout, stderr)
		case "watch":
			return jobWatchCmd(ctx, remaining, stdout, stderr)
		default:
			return jobActionCmd(ctx, action, remaining, stdout, stderr)
		}
	}
	if isJobHelpRequest(args) {
		printJobUsage(stderr)
		return nil
	}
	return idGetCmd("job", "/v1/control/jobs/{id}")(ctx, args, stdin, stdout, stderr)
}

func jobListCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("job list", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	setFlagUsage(fs, usageSpec{
		UsageLines: []string{"chef-cli job list [flags]"},
	})
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	state := fs.String("state", "", "filter by job state (queued, dispatching, running, reconciling, succeeded, failed, cancelled)")
	tenantID := fs.String("tenant-id", "", "filter by tenant_id")
	repositoryID := fs.Int64("repository-id", 0, "filter by positive GitHub repository_id")
	poolID := fs.String("pool-id", "", "filter by pool_id")
	cursor := fs.String("cursor", "", "exclusive pagination cursor from the previous page")
	limit := fs.Int("limit", 0, "maximum number of jobs to return (>= 1; server enforces max_page_limit)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("job list does not accept positional arguments: %v", fs.Args())
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	query, err := buildJobListQuery(fs, *state, *tenantID, *repositoryID, *poolID, *cursor, *limit)
	if err != nil {
		return err
	}
	path := "/v1/control/jobs"
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}
	return getPath(ctx, ep, path, stdout)
}

func buildJobListQuery(fs *pflag.FlagSet, state, tenantID string, repositoryID int64, poolID, cursor string, limit int) (url.Values, error) {
	query := url.Values{}
	if fs.Changed("state") {
		s := domain.JobState(strings.TrimSpace(state))
		if !s.Valid() {
			return nil, fmt.Errorf("invalid --state %q", state)
		}
		query.Set("state", string(s))
	}
	if fs.Changed("tenant-id") {
		v := strings.TrimSpace(tenantID)
		if v == "" {
			return nil, fmt.Errorf("--tenant-id must not be empty")
		}
		query.Set("tenant_id", v)
	}
	if fs.Changed("repository-id") {
		if repositoryID < 1 || repositoryID > 9007199254740991 {
			return nil, fmt.Errorf("--repository-id must be a positive integer")
		}
		query.Set("repository_id", strconv.FormatInt(repositoryID, 10))
	}
	if fs.Changed("pool-id") {
		v := strings.TrimSpace(poolID)
		if v == "" {
			return nil, fmt.Errorf("--pool-id must not be empty")
		}
		query.Set("pool_id", v)
	}
	if fs.Changed("cursor") {
		v := strings.TrimSpace(cursor)
		if v != "" {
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

type jobActionRequest struct {
	endpoint       string
	path           string
	rawurl         string
	idempotencyKey string
	generatedKey   bool
	dryRun         bool
}

func parseJobActionRequest(action string, args []string, stderr io.Writer) (jobActionRequest, error) {
	var zero jobActionRequest
	fs := pflag.NewFlagSet("job "+action, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	setFlagUsage(fs, usageSpec{
		UsageLines: []string{fmt.Sprintf("chef-cli job %s <job-id> [flags]", action)},
	})
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	keyHelp := "replay-safe Idempotency-Key header (randomly generated with replay hint when omitted)"
	if action == "cancel" {
		keyHelp = "replay-safe Idempotency-Key header (derived deterministically from cancel parameters when omitted)"
	}
	idempotencyKey := fs.String("idempotency-key", "", keyHelp)
	dryRun := fs.Bool("dry-run", false, "validate without persisting")
	var expectedDispatchMode *string
	if action == "retry" {
		expectedDispatchMode = fs.String("expected-dispatch-mode", "", "optional expected dispatch mode (shadow, canary, or live)")
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 1 {
		return zero, fmt.Errorf("job %s requires exactly one job id", action)
	}
	id, err := resourceID(fs.Arg(0), "job id")
	if err != nil {
		return zero, err
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := resolveIdempotencyKey(action, id, *dryRun, *idempotencyKey, explicitKey)
	if err != nil {
		return zero, err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	path := "/v1/control/jobs/" + id + "/" + action
	rawurl, err := buildJobActionURL(ep, path, *dryRun, expectedDispatchMode)
	if err != nil {
		return zero, err
	}
	return jobActionRequest{
		endpoint:       ep,
		path:           path,
		rawurl:         rawurl,
		idempotencyKey: key,
		generatedKey:   !explicitKey,
		dryRun:         *dryRun,
	}, nil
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

func isRetryableHTTPStatus(statusCode int) bool {
	return statusCode == http.StatusTooManyRequests || (statusCode >= http.StatusInternalServerError && statusCode <= 599)
}

func jobActionCmd(ctx context.Context, action string, args []string, stdout, stderr io.Writer) error {
	req, err := parseJobActionRequest(action, args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	body, err := postJobAction(ctx, req, nil)
	if err != nil {
		return err
	}
	return writeBody(stdout, body)
}

func postJobAction(ctx context.Context, req jobActionRequest, payload []byte) ([]byte, error) {
	hdr := http.Header{"Idempotency-Key": {req.idempotencyKey}}
	res, err := apiDo(ctx, http.MethodPost, req.rawurl, payload, hdr, req.dryRun)
	if err != nil {
		return nil, withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey)
	}
	body, err := readBody(res)
	if err != nil {
		return nil, withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		err := responseError(http.MethodPost, req.path, res, body)
		if isRetryableHTTPStatus(res.StatusCode) {
			return nil, withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey)
		}
		return nil, err
	}
	return body, nil
}

func resolveIdempotencyKey(action, id string, dryRun bool, raw string, explicit bool) (string, error) {
	if explicit {
		key := strings.TrimSpace(raw)
		if key == "" || len(key) > 256 || strings.ContainsAny(key, "\r\n") {
			return "", fmt.Errorf("invalid --idempotency-key %q", raw)
		}
		return key, nil
	}
	if action == "cancel" {
		sum := sha256.Sum256([]byte(fmt.Sprintf("cancel\x00%s\x00%t", id, dryRun)))
		return fmt.Sprintf("cli-cancel-%s", hex.EncodeToString(sum[:16])), nil
	}
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate idempotency key: %w", err)
	}
	return fmt.Sprintf("cli-%s-%s", action, hex.EncodeToString(buf[:])), nil
}

func validateExpectedDispatchMode(raw string) (string, error) {
	mode := strings.TrimSpace(raw)
	switch mode {
	case "shadow", "canary", "live":
		return mode, nil
	default:
		return "", fmt.Errorf("invalid --expected-dispatch-mode %q: want shadow, canary, or live", raw)
	}
}
