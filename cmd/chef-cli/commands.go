package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"runtime/debug"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/spf13/pflag"
)

type versionInfo struct {
	Component     string `json:"component"`
	Version       string `json:"version"`
	GoVersion     string `json:"go_version,omitempty"`
	Module        string `json:"module,omitempty"`
	ModuleVersion string `json:"module_version,omitempty"`
	VCSRevision   string `json:"vcs_revision,omitempty"`
	VCSTime       string `json:"vcs_time,omitempty"`
	VCSModified   string `json:"vcs_modified,omitempty"`
}

func collectVersionInfo() versionInfo {
	info := versionInfo{
		Component: componentName,
		Version:   cliVersion(),
	}
	if build, ok := debug.ReadBuildInfo(); ok {
		info.GoVersion = build.GoVersion
		info.Module = build.Main.Path
		info.ModuleVersion = build.Main.Version
		for _, setting := range build.Settings {
			switch setting.Key {
			case "vcs.revision":
				info.VCSRevision = setting.Value
			case "vcs.time":
				info.VCSTime = setting.Value
			case "vcs.modified":
				info.VCSModified = setting.Value
			}
		}
	}
	return info
}

func versionCmd(_ context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("version", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	asJSON := fs.Bool("json", false, "emit version information as JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	info := collectVersionInfo()
	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(info)
	}
	for _, line := range []string{
		"component: " + info.Component,
		"version: " + info.Version,
		"go_version: " + info.GoVersion,
		"module: " + info.Module,
		"module_version: " + info.ModuleVersion,
		"vcs_revision: " + info.VCSRevision,
		"vcs_time: " + info.VCSTime,
		"vcs_modified: " + info.VCSModified,
	} {
		if strings.HasSuffix(line, ": ") {
			continue
		}
		if _, err := fmt.Fprintln(stdout, line); err != nil {
			return err
		}
	}
	return nil
}

func whoamiCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("whoami", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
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
	res, err := apiDo(ctx, http.MethodGet, ep+whoamiPath, nil, nil)
	if err != nil {
		return err
	}
	body, err := readBody(res)
	if err != nil {
		return err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return responseError(http.MethodGet, whoamiPath, res, body)
	}
	return writeBody(stdout, body)
}

var ifMatchRevision = regexp.MustCompile(`^[0-9]+$`)

// normalizeIfMatch accepts rev-<n>, "rev-<n>" or a bare revision number and
// returns the strong ETag form required by the control contract: "rev-<n>".
func normalizeIfMatch(value string) (string, error) {
	v := strings.Trim(strings.TrimSpace(value), `"`)
	v = strings.TrimPrefix(v, "rev-")
	if !ifMatchRevision.MatchString(v) {
		return "", fmt.Errorf("invalid --if-match %q: want rev-<n>", value)
	}
	return `"rev-` + v + `"`, nil
}

// cleanResourcePath validates an apply target: an API path under /v1/ with
// no query, fragment or traversal segments.
func cleanResourcePath(path string) (string, error) {
	if !strings.HasPrefix(path, "/v1/") {
		return "", fmt.Errorf("resource path %q must start with /v1/", path)
	}
	if strings.ContainsAny(path, "?#") || strings.Contains(path, "..") {
		return "", fmt.Errorf("resource path %q must not contain query, fragment or '..'", path)
	}
	return path, nil
}

func applyCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("apply", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	file := fs.String("file", "", "JSON document path, or - for stdin (required)")
	createOnly := fs.Bool("create-only", false, "send If-None-Match: * (create only when absent)")
	ifMatch := fs.String("if-match", "", "revision precondition, e.g. rev-3")
	dryRun := fs.Bool("dry-run", false, "send dry_run=true to validate without persisting")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("apply requires exactly one resource path, got %d", fs.NArg())
	}
	path, err := cleanResourcePath(fs.Arg(0))
	if err != nil {
		return err
	}
	if *file == "" {
		return fmt.Errorf("--file is required (use - for stdin)")
	}
	hdr := http.Header{}
	switch {
	case *createOnly && *ifMatch != "":
		return fmt.Errorf("choose only one of --create-only or --if-match")
	case *createOnly:
		hdr.Set("If-None-Match", "*")
	case *ifMatch != "":
		etag, err := normalizeIfMatch(*ifMatch)
		if err != nil {
			return err
		}
		hdr.Set("If-Match", etag)
	default:
		return fmt.Errorf("one precondition is required: --create-only or --if-match <rev>")
	}
	raw, err := readInput(*file, stdin)
	if err != nil {
		return fmt.Errorf("read %s: %w", *file, err)
	}
	if !json.Valid(raw) {
		return fmt.Errorf("%s is not valid JSON", *file)
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	rawurl := ep + path
	if *dryRun {
		rawurl += "?dry_run=true"
	}
	res, err := apiDo(ctx, http.MethodPut, rawurl, raw, hdr)
	if err != nil {
		return err
	}
	body, err := readBody(res)
	if err != nil {
		return err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return responseError(http.MethodPut, path, res, body)
	}
	return writeBody(stdout, body)
}

func validateCmd(_ context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("validate", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	schema := fs.String("schema", "", "JSON Schema file (Draft 2020-12, required)")
	asJSON := fs.Bool("json", false, "emit a machine-readable validation report")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("validate requires exactly one instance file, got %d", fs.NArg())
	}
	if *schema == "" {
		return fmt.Errorf("--schema is required")
	}
	instancePath := fs.Arg(0)
	raw, err := readInput(instancePath, stdin)
	if err != nil {
		return fmt.Errorf("read %s: %w", instancePath, err)
	}
	var instance any
	if err := json.Unmarshal(raw, &instance); err != nil {
		return fmt.Errorf("%s is not valid JSON: %w", instancePath, err)
	}
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	sch, err := compiler.Compile(*schema)
	if err != nil {
		return fmt.Errorf("compile schema %s: %w", *schema, err)
	}
	verr := sch.Validate(instance)
	report := map[string]any{
		"valid":    verr == nil,
		"instance": instancePath,
		"schema":   *schema,
	}
	if verr != nil {
		var validationErr *jsonschema.ValidationError
		if errors.As(verr, &validationErr) {
			report["errors"] = validationErr.BasicOutput().Errors
		} else {
			report["errors"] = []string{verr.Error()}
		}
	}
	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(report); err != nil {
			return err
		}
	} else if verr == nil {
		if _, err := fmt.Fprintf(stdout, "valid: %s conforms to %s\n", instancePath, *schema); err != nil {
			return err
		}
	} else {
		if _, err := fmt.Fprintf(stdout, "invalid: %s does not conform to %s\n%s\n", instancePath, *schema, verr.Error()); err != nil {
			return err
		}
	}
	if verr != nil {
		return fmt.Errorf("validation failed: %s does not conform to %s", instancePath, *schema)
	}
	return nil
}
