package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
)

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
