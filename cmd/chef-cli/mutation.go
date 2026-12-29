package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
)

type mutatingRequest struct {
	method         string
	rawURL         string
	apiPath        string
	payload        []byte
	headers        http.Header
	idempotencyKey string
	generatedKey   bool
	dryRun         bool
}

func doMutatingRequest(ctx context.Context, req mutatingRequest, stdout io.Writer) error {
	res, err := apiDo(ctx, req.method, req.rawURL, req.payload, req.headers, req.dryRun)
	if err != nil {
		return withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey, req.dryRun)
	}
	body, err := readBody(res)
	if err != nil {
		if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
			return withGeneratedKeyHint(responseError(req.method, req.apiPath, res, body), req.idempotencyKey, req.generatedKey, req.dryRun)
		}
		return withGeneratedKeyHint(err, req.idempotencyKey, req.generatedKey, req.dryRun)
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return withGeneratedKeyHint(responseError(req.method, req.apiPath, res, body), req.idempotencyKey, req.generatedKey, req.dryRun)
	}
	return withCommittedWriteKeyHint(writeBody(stdout, body), req.idempotencyKey, req.generatedKey, req.dryRun)
}

func readBoundedJSONInput(label, path string, stdin io.Reader) ([]byte, error) {
	var r io.Reader
	if path == "-" {
		if stdin == nil {
			stdin = strings.NewReader("")
		}
		r = stdin
	} else {
		f, err := os.Open(path)
		if err != nil {
			return nil, fmt.Errorf("read %s %s: %w", label, path, err)
		}
		defer func() { _ = f.Close() }()
		r = f
	}
	raw, err := io.ReadAll(io.LimitReader(r, maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read %s %s: %w", label, path, err)
	}
	if len(raw) > maxResponseBytes {
		return nil, fmt.Errorf("%s %s exceeds maximum size of %d bytes", label, path, maxResponseBytes)
	}
	if !json.Valid(raw) {
		return nil, fmt.Errorf("%s %s is not valid JSON", label, path)
	}
	return raw, nil
}
