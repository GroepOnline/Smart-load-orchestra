package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/spf13/pflag"
)

func webhookFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--idempotency-key":
		return true
	default:
		return false
	}
}

func extractWebhookAction(args []string) (string, []string, bool) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return "", nil, false
		}
		if strings.HasPrefix(arg, "-") {
			if !strings.Contains(arg, "=") && webhookFlagTakesValue(arg) && i+1 < len(args) {
				i++
			}
			continue
		}
		remaining := make([]string, 0, len(args)-1)
		remaining = append(remaining, args[:i]...)
		remaining = append(remaining, args[i+1:]...)
		return arg, remaining, true
	}
	return "", nil, false
}

func webhookUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli webhook test <id> [--endpoint URL] [--idempotency-key KEY]
`)
}

func hasLeadingHelpFlag(args []string) bool {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			return false
		}
		if arg == "-h" || arg == "--help" {
			return true
		}
		if strings.HasPrefix(arg, "-") {
			if !strings.Contains(arg, "=") && webhookFlagTakesValue(arg) && i+1 < len(args) {
				i++
			}
			continue
		}
		return arg == "help"
	}
	return false
}

func webhookCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		webhookUsage(stderr)
		return fmt.Errorf("webhook requires a subcommand (test)")
	}
	if hasLeadingHelpFlag(args) {
		webhookUsage(stdout)
		return nil
	}
	action, remaining, ok := extractWebhookAction(args)
	if !ok {
		webhookUsage(stderr)
		return fmt.Errorf("webhook requires a subcommand (test)")
	}
	if action != "test" {
		webhookUsage(stderr)
		return fmt.Errorf("unknown webhook subcommand %q (supported: test)", action)
	}
	return webhookTestCmd(ctx, remaining, stdout, stderr)
}

type webhookTestRequest struct {
	endpoint       string
	path           string
	idempotencyKey string
	generatedKey   bool
}

func parseWebhookTestRequest(args []string, stderr io.Writer) (webhookTestRequest, error) {
	var zero webhookTestRequest
	fs := pflag.NewFlagSet("webhook test", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	idempotencyKey := fs.String("idempotency-key", "", "replay-safe Idempotency-Key header (randomly generated with replay hint when omitted)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return zero, errHelpShown
		}
		return zero, err
	}
	if fs.NArg() != 1 {
		return zero, fmt.Errorf("webhook test requires exactly one webhook id")
	}
	id, err := resourceID(fs.Arg(0), "webhook id")
	if err != nil {
		return zero, err
	}
	explicitKey := fs.Changed("idempotency-key")
	key, err := resolveIdempotencyKey("webhook-test", id, false, *idempotencyKey, explicitKey)
	if err != nil {
		return zero, err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return zero, err
	}
	return webhookTestRequest{
		endpoint:       ep,
		path:           "/v1/control/webhooks/out/" + id + "/test",
		idempotencyKey: key,
		generatedKey:   !explicitKey,
	}, nil
}

func webhookTestCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	req, err := parseWebhookTestRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	hdr := http.Header{"Idempotency-Key": {req.idempotencyKey}}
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
