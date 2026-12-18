package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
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
	res, err := apiDo(ctx, http.MethodGet, ep+whoamiPath, nil, nil, false)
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

// dryRunPUTPaths mirrors the PUT operations declaring dry_run in control-v1.yaml.
var dryRunPUTPaths = regexp.MustCompile(`^/v1/control/(policy|config/import|` +
	`(pools|systems|profiles|cache-stores|secret-refs|rules|jobs|sources|budgets|quotas|exclusive-leases|approvals|webhooks/out)/[A-Za-z0-9_-]+)$`)

func supportsDryRunPUT(path string) bool {
	// Literal routes shadow the lease/rule templates; none supports a dry-run PUT.
	switch path {
	case "/v1/control/rules/order", "/v1/control/rules/evaluate", "/v1/control/exclusive-leases/acquire":
		return false
	default:
		return dryRunPUTPaths.MatchString(path)
	}
}

func applyCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	req, err := parseApplyRequest(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	raw, err := readInput(req.file, stdin)
	if err != nil {
		return fmt.Errorf("read %s: %w", req.file, err)
	}
	if !json.Valid(raw) {
		return fmt.Errorf("%s is not valid JSON", req.file)
	}
	rawurl, err := applyURL(req.endpoint, req.path, req.dryRun)
	if err != nil {
		return err
	}
	res, err := apiDo(ctx, http.MethodPut, rawurl, raw, req.hdr, req.dryRun)
	if err != nil {
		return err
	}
	body, err := readBody(res)
	if err != nil {
		return err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return responseError(http.MethodPut, req.path, res, body)
	}
	return writeBody(stdout, body)
}

// errHelpShown reports that a flag set already printed its help text.
var errHelpShown = errors.New("help shown")

// applyInvocation is a validated apply invocation.
type applyInvocation struct {
	path     string
	file     string
	endpoint string
	hdr      http.Header
	dryRun   bool
}

// parseApplyRequest parses flags and enforces the apply preconditions.
func parseApplyRequest(args []string, stderr io.Writer) (applyInvocation, error) {
	fs := pflag.NewFlagSet("apply", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	setFlagUsage(fs, usageSpec{
		UsageLines: []string{"chef-cli apply <resource-path> [flags]"},
	})
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	file := fs.String("file", "", "JSON document path, or - for stdin (required)")
	createOnly := fs.Bool("create-only", false, "send If-None-Match: * (create only when absent)")
	ifMatch := fs.String("if-match", "", "revision precondition, e.g. rev-3")
	dryRun := fs.Bool("dry-run", false, "validate a supported control PUT without persisting")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return applyInvocation{}, errHelpShown
		}
		return applyInvocation{}, err
	}
	if fs.NArg() != 1 {
		return applyInvocation{}, fmt.Errorf("apply requires exactly one resource path, got %d", fs.NArg())
	}
	path, err := cleanResourcePath(fs.Arg(0))
	if err != nil {
		return applyInvocation{}, err
	}
	if *dryRun && !supportsDryRunPUT(path) {
		return applyInvocation{}, fmt.Errorf("dry-run is not supported for this PUT path")
	}
	if *dryRun && (*createOnly || *ifMatch == "") {
		return applyInvocation{}, fmt.Errorf("dry-run PUT requires --if-match, not --create-only")
	}
	if *file == "" {
		return applyInvocation{}, fmt.Errorf("--file is required (use - for stdin)")
	}
	hdr, err := preconditionHeader(*createOnly, *ifMatch)
	if err != nil {
		return applyInvocation{}, err
	}
	return applyInvocation{path: path, file: *file, endpoint: *endpoint, hdr: hdr, dryRun: *dryRun}, nil
}

// preconditionHeader maps the create-only/if-match flags onto exactly one
// conditional header.
func preconditionHeader(createOnly bool, ifMatch string) (http.Header, error) {
	hdr := http.Header{}
	switch {
	case createOnly && ifMatch != "":
		return nil, fmt.Errorf("choose only one of --create-only or --if-match")
	case createOnly:
		hdr.Set("If-None-Match", "*")
	case ifMatch != "":
		etag, err := normalizeIfMatch(ifMatch)
		if err != nil {
			return nil, err
		}
		hdr.Set("If-Match", etag)
	default:
		return nil, fmt.Errorf("one precondition is required: --create-only or --if-match <rev>")
	}
	return hdr, nil
}

// applyURL resolves the endpoint and joins it with the resource path.
func applyURL(endpointFlag, path string, dryRun bool) (string, error) {
	endpoint, err := resolveEndpoint(endpointFlag)
	if err != nil {
		return "", err
	}
	if !dryRun {
		return endpoint + path, nil
	}
	base, err := url.Parse(endpoint)
	if err != nil || base.Path != "" || base.RawQuery != "" || base.ForceQuery || strings.Contains(endpoint, "#") {
		return "", fmt.Errorf("dry-run requires a control endpoint without a path, query, or fragment")
	}
	return endpoint + path + "?dry_run=true", nil
}

func validateCmd(_ context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("validate", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	setFlagUsage(fs, usageSpec{
		UsageLines: []string{"chef-cli validate <instance-file> [flags]"},
	})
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
	if err := writeValidationReport(stdout, report, *asJSON, verr, instancePath, *schema); err != nil {
		return err
	}
	if verr != nil {
		return fmt.Errorf("validation failed: %s does not conform to %s", instancePath, *schema)
	}
	return nil
}

// writeValidationReport renders the report as JSON or human text.
func writeValidationReport(w io.Writer, report map[string]any, asJSON bool, verr error, instancePath, schema string) error {
	if asJSON {
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(report)
	}
	if verr == nil {
		_, err := fmt.Fprintf(w, "valid: %s conforms to %s\n", instancePath, schema)
		return err
	}
	_, err := fmt.Fprintf(w, "invalid: %s does not conform to %s\n%s\n", instancePath, schema, verr.Error())
	return err
}
