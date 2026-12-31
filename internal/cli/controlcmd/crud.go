package controlcmd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/spf13/pflag"

	controlsdk "github.com/GroepOnline/Smart-load-orchestra/pkg/sdk/control"
)

type resourceOps interface {
	List(ctx context.Context, client *controlsdk.Client, cursor *string) (*http.Response, error)
	Get(ctx context.Context, client *controlsdk.Client, id string) (*http.Response, error)
	Create(ctx context.Context, client *controlsdk.Client, key string, dryRun bool, body io.Reader) (*http.Response, error)
	Update(ctx context.Context, client *controlsdk.Client, id, ifMatch string, dryRun bool, body io.Reader) (*http.Response, error)
	Delete(ctx context.Context, client *controlsdk.Client, id, ifMatch string) (*http.Response, error)
}

type resourceUpdateOps interface {
	Get(ctx context.Context, client *controlsdk.Client, id string) (*http.Response, error)
	Update(ctx context.Context, client *controlsdk.Client, id, ifMatch string, dryRun bool, body io.Reader) (*http.Response, error)
}

type resourceCRUD struct {
	name     string
	docLabel string
	basePath string
	ops      resourceOps
	upd      resourceUpdateOps
}

func (c resourceCRUD) doGet(ctx context.Context, client *controlsdk.Client, id string) (*http.Response, error) {
	if c.ops != nil {
		return c.ops.Get(ctx, client, id)
	}
	return c.upd.Get(ctx, client, id)
}

func (c resourceCRUD) doUpdate(ctx context.Context, client *controlsdk.Client, id, ifMatch string, dryRun bool, body io.Reader) (*http.Response, error) {
	if c.ops != nil {
		return c.ops.Update(ctx, client, id, ifMatch, dryRun, body)
	}
	return c.upd.Update(ctx, client, id, ifMatch, dryRun, body)
}

func (r *Runner) runList(ctx context.Context, cfg resourceCRUD, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet(cfg.name+" list", pflag.ContinueOnError)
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
		return fmt.Errorf("%s list does not accept positional arguments: %v", cfg.name, fs.Args())
	}
	var cursorPtr *string
	if fs.Changed("cursor") {
		c := strings.TrimSpace(*cursor)
		if c == "" {
			return fmt.Errorf("--cursor must not be empty")
		}
		cursorPtr = &c
	}
	client, err := r.dialClient(*endpoint, false)
	if err != nil {
		return err
	}
	res, err := cfg.ops.List(ctx, client, cursorPtr)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	return r.handleResponse(http.MethodGet, cfg.basePath, res, stdout)
}

func (r *Runner) runGet(ctx context.Context, cfg resourceCRUD, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet(cfg.name+" get", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("%s get requires exactly one %s id", cfg.name, cfg.name)
	}
	id, err := resourceID(fs.Arg(0), cfg.name+" id")
	if err != nil {
		return err
	}
	client, err := r.dialClient(*endpoint, false)
	if err != nil {
		return err
	}
	res, err := cfg.ops.Get(ctx, client, id)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	return r.handleResponse(http.MethodGet, cfg.basePath+"/"+id, res, stdout)
}

func (r *Runner) runCreate(ctx context.Context, cfg resourceCRUD, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet(cfg.name+" create", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	filePath := fs.StringP("file", "f", "", "path to JSON "+cfg.docLabel+" document, or '-' for stdin (required)")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated when omitted)")
	dryRun := fs.Bool("dry-run", false, "validate without persisting")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("%s create does not accept positional arguments: %v", cfg.name, fs.Args())
	}
	if strings.TrimSpace(*filePath) == "" {
		return fmt.Errorf("%s create requires --file", cfg.name)
	}
	payload, err := readJSONPayload(*filePath, cfg.name, stdin)
	if err != nil {
		return err
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := resolveIdempotencyKey(cfg.name+"-create", *idempotencyKey, explicitKey)
	if err != nil {
		return err
	}
	client, err := r.dialClient(*endpoint, *dryRun)
	if err != nil {
		return err
	}
	return r.execIdempotentPost(cfg.basePath, key, !explicitKey, *dryRun, stdout, func() (*http.Response, error) {
		return cfg.ops.Create(ctx, client, key, *dryRun, bytes.NewReader(payload))
	})
}

func (r *Runner) runUpdate(ctx context.Context, cfg resourceCRUD, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet(cfg.name+" update", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	filePath := fs.StringP("file", "f", "", "path to JSON "+cfg.docLabel+" document, or '-' for stdin (required)")
	ifMatch := fs.String("if-match", "", "expected revision ETag (auto-fetched when omitted)")
	dryRun := fs.Bool("dry-run", false, "validate without persisting")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("%s update requires exactly one %s id", cfg.name, cfg.name)
	}
	id, err := resourceID(fs.Arg(0), cfg.name+" id")
	if err != nil {
		return err
	}
	if strings.TrimSpace(*filePath) == "" {
		return fmt.Errorf("%s update requires --file", cfg.name)
	}
	payload, err := readJSONPayload(*filePath, cfg.name, stdin)
	if err != nil {
		return err
	}
	client, err := r.dialClient(*endpoint, *dryRun)
	if err != nil {
		return err
	}
	etag, err := r.resolveResourceETag(ctx, cfg, client, id, *ifMatch, fs.Changed("if-match"))
	if err != nil {
		return err
	}
	res, err := cfg.doUpdate(ctx, client, id, etag, *dryRun, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	return r.handleResponse(http.MethodPut, cfg.basePath+"/"+id, res, stdout)
}

type deleteArgs struct {
	id         string
	endpoint   string
	ifMatch    string
	hasIfMatch bool
	dryRun     bool
	help       bool
}

func parseDeleteArgs(cfg resourceCRUD, args []string, stderr io.Writer) (deleteArgs, error) {
	fs := pflag.NewFlagSet(cfg.name+" delete", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	ifMatch := fs.String("if-match", "", "expected revision ETag (auto-fetched when omitted)")
	yes := fs.Bool("yes", false, "confirm deletion of the "+cfg.name)
	dryRun := fs.Bool("dry-run", false, "preview the target "+cfg.name+" without sending DELETE")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return deleteArgs{help: true}, nil
		}
		return deleteArgs{}, err
	}
	if fs.NArg() != 1 {
		return deleteArgs{}, fmt.Errorf("%s delete requires exactly one %s id", cfg.name, cfg.name)
	}
	id, err := resourceID(fs.Arg(0), cfg.name+" id")
	if err != nil {
		return deleteArgs{}, err
	}
	if !*yes && !*dryRun {
		return deleteArgs{}, fmt.Errorf("%s delete requires --yes or --dry-run", cfg.name)
	}
	return deleteArgs{
		id:         id,
		endpoint:   *endpoint,
		ifMatch:    *ifMatch,
		hasIfMatch: fs.Changed("if-match"),
		dryRun:     *dryRun,
	}, nil
}

func (r *Runner) runDelete(ctx context.Context, cfg resourceCRUD, args []string, stdout, stderr io.Writer) error {
	parsed, err := parseDeleteArgs(cfg, args, stderr)
	if err != nil || parsed.help {
		return err
	}
	client, err := r.dialClient(parsed.endpoint, parsed.dryRun)
	if err != nil {
		return err
	}
	if parsed.dryRun {
		return r.previewResourceDelete(ctx, cfg, client, parsed.id, parsed.ifMatch, parsed.hasIfMatch, stdout)
	}
	etag, err := r.resolveResourceETag(ctx, cfg, client, parsed.id, parsed.ifMatch, parsed.hasIfMatch)
	if err != nil {
		return err
	}
	res, err := cfg.ops.Delete(ctx, client, parsed.id, etag)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	body, err := r.readResponseBody(res)
	if err != nil {
		return err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return r.responseError(http.MethodDelete, cfg.basePath+"/"+parsed.id, res, body)
	}
	if len(body) == 0 {
		_, err = fmt.Fprintf(stdout, "deleted %s\n", parsed.id)
		return err
	}
	return writeBody(stdout, body)
}

func (r *Runner) dialClient(endpoint string, dryRun bool) (*controlsdk.Client, error) {
	ep, err := r.resolveEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	return r.newClient(ep, dryRun)
}

func (r *Runner) resolveResourceETag(ctx context.Context, cfg resourceCRUD, client *controlsdk.Client, id, rawIfMatch string, hasIfMatch bool) (string, error) {
	if hasIfMatch {
		return normalizeIfMatch(rawIfMatch)
	}
	res, err := cfg.doGet(ctx, client, id)
	if err != nil {
		return "", err
	}
	defer func() { _ = res.Body.Close() }()
	body, err := r.readResponseBody(res)
	if err != nil {
		return "", err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return "", r.responseError(http.MethodGet, cfg.basePath+"/"+id, res, body)
	}
	return extractETagFromResponse(res, body, cfg.name, id)
}

func (r *Runner) previewResourceDelete(ctx context.Context, cfg resourceCRUD, client *controlsdk.Client, id, rawIfMatch string, hasIfMatch bool, stdout io.Writer) error {
	var wantETag string
	if hasIfMatch {
		var err error
		wantETag, err = normalizeIfMatch(rawIfMatch)
		if err != nil {
			return err
		}
	}
	etag, err := r.resolveResourceETag(ctx, cfg, client, id, "", false)
	if err != nil {
		return err
	}
	if wantETag != "" && wantETag != etag {
		return fmt.Errorf("%s %s revision mismatch: current etag is %s, not %s", cfg.name, id, etag, wantETag)
	}
	_, err = fmt.Fprintf(stdout, "dry-run: would delete %s %s (etag %s)\n", cfg.name, id, etag)
	return err
}

func (r *Runner) handleResponse(method, path string, res *http.Response, stdout io.Writer) error {
	body, err := r.readResponseBody(res)
	if err != nil {
		return err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return r.responseError(method, path, res, body)
	}
	return writeBody(stdout, body)
}

func dryRunPtr(dryRun bool) *bool {
	if !dryRun {
		return nil
	}
	v := true
	return &v
}

func (r *Runner) execIdempotentPost(path, key string, generatedKey, dryRun bool, stdout io.Writer, send func() (*http.Response, error)) error {
	res, err := send()
	if err != nil {
		return withGeneratedKeyHint(err, key, generatedKey, dryRun)
	}
	defer func() { _ = res.Body.Close() }()
	body, err := r.readResponseBody(res)
	if err != nil {
		return withGeneratedKeyHint(err, key, generatedKey, dryRun)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return withGeneratedKeyHint(r.responseError(http.MethodPost, path, res, body), key, generatedKey, dryRun)
	}
	return withCommittedWriteKeyHint(writeBody(stdout, body), key, generatedKey, dryRun)
}
