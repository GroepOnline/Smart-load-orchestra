package cliapp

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
)

type jobActionRequest struct {
	action         string
	bulk           bool
	endpoint       string
	path           string
	rawurl         string
	idempotencyKey string
	generatedKey   bool
	dryRun         bool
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
	return runJobAction(ctx, action, args, stdout, stderr)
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

func jobBatchCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("job batch", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	file := fs.StringP("file", "f", "", "path to JobBatchRequest JSON file ('-' for stdin)")
	idemKey := fs.String("idempotency-key", "", "Idempotency-Key header value (default: generated)")
	expectedMode := fs.String("expected-dispatch-mode", "", "optional rollout-mode guard (shadow|canary|live)")
	dryRun := fs.Bool("dry-run", false, "validate and expand without persisting jobs")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("job batch takes no positional arguments, got %v", fs.Args())
	}
	if *file == "" {
		return fmt.Errorf("job batch requires --file <path|->")
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	key, err := resolveIdempotencyKey("batch", "", *dryRun, *idemKey, fs.Changed("idempotency-key"))
	if err != nil {
		return err
	}
	generatedKey := !fs.Changed("idempotency-key")
	payload, err := loadJobBatchPayload(*file, stdin)
	if err != nil {
		return err
	}
	var modePtr *string
	if fs.Changed("expected-dispatch-mode") {
		modePtr = expectedMode
	}
	rawurl, err := buildJobActionURL(ep, "/v1/control/jobs/batch", *dryRun, modePtr)
	if err != nil {
		return err
	}
	hdr := make(http.Header)
	hdr.Set("Content-Type", "application/json")
	hdr.Set("Idempotency-Key", key)
	res, err := apiDo(ctx, http.MethodPost, rawurl, payload, hdr, *dryRun)
	if err != nil {
		return withGeneratedKeyHint(err, key, generatedKey, *dryRun)
	}
	body, err := readBody(res)
	_ = res.Body.Close()
	if err != nil {
		return withGeneratedKeyHint(err, key, generatedKey, *dryRun)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return withGeneratedKeyHint(responseError(http.MethodPost, "/v1/control/jobs/batch", res, body), key, generatedKey, *dryRun)
	}
	return withCommittedWriteKeyHint(writeBody(stdout, body), key, generatedKey, *dryRun)
}

func loadJobBatchPayload(filePath string, stdin io.Reader) ([]byte, error) {
	raw, err := readInput(filePath, stdin)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", filePath, err)
	}
	var doc struct {
		Items []json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("parse %s: %w", filePath, err)
	}
	if len(doc.Items) == 0 {
		return nil, fmt.Errorf("parse %s: job batch payload requires a non-empty items array", filePath)
	}
	return raw, nil
}
