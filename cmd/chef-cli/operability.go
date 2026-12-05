package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/spf13/pflag"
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
