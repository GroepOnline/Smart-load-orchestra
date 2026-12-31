package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/spf13/pflag"
)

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
