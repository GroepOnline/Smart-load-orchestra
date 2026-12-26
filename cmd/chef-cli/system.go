package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/spf13/pflag"
)

func isSystemSubcommand(arg string) bool {
	switch arg {
	case "list", "pause", "resume", "drain", "approve", "reject", "test":
		return true
	default:
		return false
	}
}

func systemFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--cursor", "--idempotency-key", "--if-match":
		return true
	default:
		return false
	}
}

func systemActionRequiresIfMatch(action string) bool {
	return action == "approve" || action == "reject"
}

func extractSystemAction(args []string) (string, []string, bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return "", nil, false
		}
		if strings.HasPrefix(arg, "-") {
			if !strings.Contains(arg, "=") && systemFlagTakesValue(arg) && i+1 < len(args) {
				i++
			}
			continue
		}
		if isSystemSubcommand(arg) {
			remaining := make([]string, 0, len(args)-1)
			remaining = append(remaining, args[:i]...)
			remaining = append(remaining, args[i+1:]...)
			return arg, remaining, true
		}
		return "", nil, false
	}
	return "", nil, false
}

func systemUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli system <systemId> [--endpoint <url>]
  chef-cli system list [--cursor <cursor>] [--endpoint <url>]
  chef-cli system pause <systemId> [--idempotency-key <key>] [--endpoint <url>]
  chef-cli system resume <systemId> [--idempotency-key <key>] [--endpoint <url>]
  chef-cli system drain <systemId> [--idempotency-key <key>] [--endpoint <url>]
  chef-cli system test <systemId> [--idempotency-key <key>] [--endpoint <url>]
  chef-cli system approve <systemId> --if-match <rev> [--idempotency-key <key>] [--endpoint <url>]
  chef-cli system reject <systemId> --if-match <rev> [--idempotency-key <key>] [--endpoint <url>]
`)
}

func systemCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		systemUsage(stderr)
		return fmt.Errorf("system requires a subcommand or system id")
	}
	if action, remaining, ok := extractSystemAction(args); ok {
		if action == "list" {
			return systemListCmd(ctx, remaining, stdout, stderr)
		}
		return systemActionCmd(ctx, action, remaining, stdout, stderr)
	}
	if hasCommandHelpArg(args, systemFlagTakesValue) {
		systemUsage(stdout)
		return nil
	}
	return idGetCmd("system", "/v1/control/systems/{id}")(ctx, args, stdin, stdout, stderr)
}

func systemListCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("system list", pflag.ContinueOnError)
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
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	path := "/v1/control/systems"
	if *cursor != "" {
		query := url.Values{}
		query.Set("cursor", *cursor)
		path += "?" + query.Encode()
	}
	return getPath(ctx, ep, path, stdout)
}

type systemActionRequest struct {
	endpoint       string
	path           string
	idempotencyKey string
	generatedKey   bool
	ifMatch        string
}

func parseSystemActionRequest(action string, args []string, stderr io.Writer) (systemActionRequest, error) {
	var zero systemActionRequest
	fs := pflag.NewFlagSet("system "+action, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated with replay hint when omitted)")
	var ifMatch *string
	if systemActionRequiresIfMatch(action) {
		ifMatch = fs.String("if-match", "", "revision precondition, e.g. rev-3 (required)")
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 1 {
		return zero, fmt.Errorf("system %s requires exactly one system id", action)
	}
	id, err := resourceID(fs.Arg(0), "system id")
	if err != nil {
		return zero, err
	}
	etag, err := parseSystemActionIfMatch(action, ifMatch)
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
	return systemActionRequest{
		endpoint:       ep,
		path:           "/v1/control/systems/" + id + "/" + action,
		idempotencyKey: key,
		generatedKey:   !explicitKey,
		ifMatch:        etag,
	}, nil
}

func parseSystemActionIfMatch(action string, ifMatch *string) (string, error) {
	if ifMatch == nil {
		return "", nil
	}
	if strings.TrimSpace(*ifMatch) == "" {
		return "", fmt.Errorf("system %s requires --if-match <rev>", action)
	}
	return normalizeIfMatch(*ifMatch)
}

func isRetryableHTTPStatus(statusCode int) bool {
	return (statusCode >= http.StatusInternalServerError && statusCode < 600 &&
		statusCode != http.StatusNotImplemented &&
		statusCode != http.StatusHTTPVersionNotSupported) ||
		statusCode == http.StatusRequestTimeout ||
		statusCode == http.StatusTooManyRequests
}

func withGeneratedKeyHint(err error, key string, generated, dryRun bool) error {
	if err == nil || !generated || dryRun {
		return err
	}
	var statusErr *httpStatusError
	if errors.As(err, &statusErr) {
		if isRetryableHTTPStatus(statusErr.statusCode) {
			return fmt.Errorf("%w (retry safely with --idempotency-key %s)", err, key)
		}
		return err
	}
	return fmt.Errorf("%w (retry safely with --idempotency-key %s)", err, key)
}

func withCommittedWriteKeyHint(err error, key string, generated, dryRun bool) error {
	if err == nil || !generated || dryRun {
		return err
	}
	return fmt.Errorf("%w (retry safely with --idempotency-key %s)", err, key)
}

func systemActionCmd(ctx context.Context, action string, args []string, stdout, stderr io.Writer) error {
	req, err := parseSystemActionRequest(action, args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	hdr := http.Header{"Idempotency-Key": {req.idempotencyKey}}
	if req.ifMatch != "" {
		hdr.Set("If-Match", req.ifMatch)
	}
	res, err := apiDo(ctx, http.MethodPost, req.endpoint+req.path, nil, hdr, false)
	if err != nil {
		return withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey, false)
	}
	body, err := readBody(res)
	if err != nil {
		return withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey, false)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return withGeneratedKeyHint(responseError(http.MethodPost, req.path, res, body), req.idempotencyKey, req.generatedKey, false)
	}
	return withCommittedWriteKeyHint(writeBody(stdout, body), req.idempotencyKey, req.generatedKey, false)
}
