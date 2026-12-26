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
	"strings"

	"github.com/spf13/pflag"
)

type jobActionRequest struct {
	endpoint       string
	path           string
	rawurl         string
	idempotencyKey string
	generatedKey   bool
	dryRun         bool
	body           []byte
}

func parseJobActionRequest(action string, args []string, stderr io.Writer) (jobActionRequest, error) {
	var zero jobActionRequest
	fs := pflag.NewFlagSet("job "+action, pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	keyHelp := "replay-safe Idempotency-Key header (randomly generated with replay hint when omitted)"
	if action == "cancel" {
		keyHelp = "replay-safe Idempotency-Key header (derived deterministically from cancel parameters when omitted)"
	}
	idempotencyKey := fs.String("idempotency-key", "", keyHelp)
	dryRun := fs.Bool("dry-run", false, "validate without persisting")
	var expectedDispatchMode *string
	var retryFlags retryJobOverrideFlags
	if action == "retry" {
		expectedDispatchMode = fs.String("expected-dispatch-mode", "", "optional expected dispatch mode (shadow, canary, or live)")
		retryFlags = registerRetryJobOverrideFlags(fs)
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
	var reqBody []byte
	if action == "retry" {
		reqBody, err = buildRetryJobRequestBody(fs, retryFlags)
		if err != nil {
			return zero, err
		}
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
		body:           reqBody,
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

func jobActionCmd(ctx context.Context, action string, args []string, stdout, stderr io.Writer) error {
	req, err := parseJobActionRequest(action, args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	hdr := http.Header{"Idempotency-Key": {req.idempotencyKey}}
	res, err := apiDo(ctx, http.MethodPost, req.rawurl, req.body, hdr, req.dryRun)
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
