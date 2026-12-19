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
	"os"
	"strconv"
	"strings"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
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
		if arg == "list" || arg == "cancel" || arg == "retry" {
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
	case "--endpoint", "--idempotency-key", "--expected-dispatch-mode",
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
			"chef-cli job cancel <job-id> [flags]",
			"chef-cli job retry <job-id> [flags]",
		},
		Subcommands: []subcommandUsage{
			{Name: "list", Desc: "List jobs with optional state, tenant, repository, pool, and pagination filters"},
			{Name: "cancel", Desc: "Cancel a job (supports --idempotency-key, --dry-run)"},
			{Name: "retry", Desc: "Retry a job (supports --idempotency-key, --dry-run, --expected-dispatch-mode)"},
		},
	})
}

func jobCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if action, remaining, ok := extractJobAction(args); ok {
		if action == "list" {
			return jobListCmd(ctx, remaining, stdout, stderr)
		}
		return jobActionCmd(ctx, action, remaining, stdout, stderr)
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
	hdr := http.Header{"Idempotency-Key": {req.idempotencyKey}}
	res, err := apiDo(ctx, http.MethodPost, req.rawurl, nil, hdr, req.dryRun)
	if err != nil {
		return withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey)
	}
	body, err := readBody(res)
	if err != nil {
		return withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		err := responseError(http.MethodPost, req.path, res, body)
		if isRetryableHTTPStatus(res.StatusCode) {
			return withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey)
		}
		return err
	}
	return writeBody(stdout, body)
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

func importConfigCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("import-config", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	file := fs.String("file", "", "ConfigBundle JSON path, or - for stdin (required)")
	ifMatch := fs.String("if-match", "", "revision precondition, e.g. rev-3")
	dryRun := fs.Bool("dry-run", false, "validate without persisting")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	if *file == "" {
		return fmt.Errorf("--file is required (use - for stdin)")
	}
	raw, err := readInput(*file, stdin)
	if err != nil {
		return fmt.Errorf("read %s: %w", *file, err)
	}
	if !json.Valid(raw) {
		return fmt.Errorf("%s is not valid JSON", *file)
	}
	etag, err := normalizeIfMatch(*ifMatch)
	if err != nil {
		return err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	hdr := http.Header{"If-Match": {etag}}
	rawurl := ep + "/v1/control/config/import"
	if *dryRun {
		rawurl += "?dry_run=true"
	}
	res, err := apiDo(ctx, http.MethodPut, rawurl, raw, hdr, *dryRun)
	if err != nil {
		return err
	}
	body, err := readBody(res)
	if err != nil {
		return err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return responseError(http.MethodPut, "/v1/control/config/import", res, body)
	}
	return writeBody(stdout, body)
}

func validateBootstrapCmd(_ context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("validate-bootstrap", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	setFlagUsage(fs, usageSpec{
		UsageLines: []string{"chef-cli validate-bootstrap <bootstrap-dir> [flags]"},
	})
	schemas := fs.String("schemas", "", "directory containing the 20 domain *.schema.json files (required)")
	asJSON := fs.Bool("json", false, "emit a machine-readable validation report")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("validate-bootstrap requires exactly one bootstrap directory, got %d", fs.NArg())
	}
	if *schemas == "" {
		return fmt.Errorf("--schemas is required")
	}
	dir := fs.Arg(0)
	records, err := loadOperatorBootstrap(dir, *schemas)
	report := map[string]any{
		"valid":         err == nil,
		"bootstrap_dir": dir,
		"schema_dir":    *schemas,
		"documents":     len(records),
	}
	if err != nil {
		report["error"] = err.Error()
	}
	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if encErr := enc.Encode(report); encErr != nil {
			return encErr
		}
	} else if err == nil {
		if _, werr := fmt.Fprintf(stdout, "valid: %d bootstrap documents in %s conform to %s\n", len(records), dir, *schemas); werr != nil {
			return werr
		}
	} else {
		if _, werr := fmt.Fprintf(stderr, "invalid: %s\n", err); werr != nil {
			return errors.Join(err, werr)
		}
	}
	return err
}

func loadOperatorBootstrap(dir, schemaDir string) ([]bootstrap.EntityRecord, error) {
	info, err := os.Stat(dir)
	if err != nil {
		return nil, fmt.Errorf("inspect bootstrap directory: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("bootstrap path %q is not a directory", dir)
	}
	validator, err := bootstrap.CompileSchemas(schemaDir)
	if err != nil {
		return nil, err
	}
	records, err := validator.LoadBootstrapDir(dir)
	if err != nil {
		return nil, err
	}
	if err := bootstrap.ValidateDeploymentContract(records); err != nil {
		return nil, err
	}
	return records, nil
}
