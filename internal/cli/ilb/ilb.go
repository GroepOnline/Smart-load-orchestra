// Package ilb implements the `chef-cli ilb` subcommand family for inspecting
// and managing Intelligent Load Balancer rollout policies.
package ilb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/spf13/pflag"
)

const (
	envControlEndpoint = "CHEF_CONTROL_ENDPOINT"

	// PolicyStatusPath is the GET route for cluster-wide ILB rollout status.
	PolicyStatusPath = "/v1/control/policy/ilb"
	// PolicyShadowPath is the PUT route for staging a shadow ILB policy.
	PolicyShadowPath = "/v1/control/policy/ilb/shadow"
	// PolicyCanaryPath is the PUT route for configuring weighted canary traffic.
	PolicyCanaryPath = "/v1/control/policy/ilb/canary"
	// PolicyGuardrailsPath is the PUT route for updating SLO watchdog guardrails.
	PolicyGuardrailsPath = "/v1/control/policy/ilb/guardrails"
	// PolicyPromotePath is the POST route for promoting a staged shadow policy.
	PolicyPromotePath = "/v1/control/policy/ilb/promote"
	// PolicyRollbackPath is the POST route for rolling back the active ILB policy.
	PolicyRollbackPath = "/v1/control/policy/ilb/rollback"
	// PolicyAutoresearchPath is the POST route for running an on-demand ILB autoresearch pass.
	PolicyAutoresearchPath = "/v1/control/policy/ilb/autoresearch"
)

// ResolveEndpointFunc resolves the control-plane base URL from flag or environment.
type ResolveEndpointFunc func(flagVal string) (string, error)

// APIDoFunc dispatches an authenticated control-plane HTTP request.
type APIDoFunc func(ctx context.Context, method, rawurl string, body []byte, headers http.Header, dryRun bool) (*http.Response, error)

type runner struct {
	resolveEndpoint ResolveEndpointFunc
	apiDo           APIDoFunc
}

// Command returns a chef-cli command handler for `chef-cli ilb <subcommand>`.
func Command(resolveEndpoint ResolveEndpointFunc, apiDo APIDoFunc) func(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	r := runner{resolveEndpoint: resolveEndpoint, apiDo: apiDo}
	return r.run
}

func isILBSubcommand(arg string) bool {
	switch arg {
	case "status", "shadow", "canary", "guardrails", "promote", "rollback", "autoresearch":
		return true
	default:
		return false
	}
}

func ilbFlagTakesValue(flag string) bool {
	switch flag {
	case "--endpoint", "--file", "--if-match", "--min-observations", "--min-window-sec",
		"--weight", "--max-error-rate-pct", "--max-failover-rate-pct", "--max-errors",
		"--max-psi-breaches", "--min-samples", "--soak-window-sec":
		return true
	default:
		return false
	}
}

func ilbUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  chef-cli ilb status [--table|--json] [--endpoint <url>]
  chef-cli ilb shadow --file <path|-> [--min-observations <n>] [--min-window-sec <n>] [--if-match <rev>] [--dry-run] [--yes] [--table|--json] [--endpoint <url>]
  chef-cli ilb canary --weight <0..100> [--file <guardrails.json|->] [--if-match <rev>] [--dry-run] [--yes] [--table|--json] [--endpoint <url>]
  chef-cli ilb guardrails [--file <path|->] [--enabled] [--max-error-rate-pct <pct>] [--max-failover-rate-pct <pct>] [--max-errors <n>] [--max-psi-breaches <n>] [--min-samples <n>] [--soak-window-sec <n>] [--if-match <rev>] [--dry-run] [--yes] [--table|--json] [--endpoint <url>]
  chef-cli ilb promote [--min-observations <n>] [--min-window-sec <n>] [--if-match <rev>] [--dry-run] [--yes] [--table|--json] [--endpoint <url>]
  chef-cli ilb rollback [--if-match <rev>] [--dry-run] [--yes] [--table|--json] [--endpoint <url>]
  chef-cli ilb autoresearch [--if-match <rev>] [--dry-run] [--yes] [--table|--json] [--endpoint <url>]
`)
}

func (r runner) run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		ilbUsage(stderr)
		return fmt.Errorf("ilb requires a subcommand: status, shadow, canary, guardrails, promote, rollback, or autoresearch")
	}
	if action, remaining, ok := extractCommandAction(args, ilbFlagTakesValue, isILBSubcommand); ok {
		switch action {
		case "status":
			return r.statusCmd(ctx, remaining, stdout, stderr)
		case "shadow":
			return r.shadowCmd(ctx, remaining, stdin, stdout, stderr)
		case "canary":
			return r.canaryCmd(ctx, remaining, stdin, stdout, stderr)
		case "guardrails":
			return r.guardrailsCmd(ctx, remaining, stdin, stdout, stderr)
		case "promote":
			return r.promoteCmd(ctx, remaining, stdin, stdout, stderr)
		case "rollback":
			return r.rollbackCmd(ctx, remaining, stdin, stdout, stderr)
		case "autoresearch":
			return r.autoresearchCmd(ctx, remaining, stdin, stdout, stderr)
		}
	}
	if hasCommandHelpArg(args, ilbFlagTakesValue) {
		ilbUsage(stdout)
		return nil
	}
	ilbUsage(stderr)
	return fmt.Errorf("unknown ilb subcommand %q", args[0])
}

type ilbCommonFlags struct {
	endpoint *string
	ifMatch  *string
	dryRun   *bool
	yes      *bool
	asJSON   *bool
	asTable  *bool
}

func registerILBCommonFlags(fs *pflag.FlagSet, mutate bool) ilbCommonFlags {
	f := ilbCommonFlags{
		endpoint: fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")"),
		asJSON:   fs.Bool("json", false, "emit ILB policy status as JSON"),
		asTable:  fs.Bool("table", false, "render ILB policy status as a human-readable table"),
	}
	if mutate {
		f.ifMatch = fs.String("if-match", "", "strong revision precondition (e.g. rev-3); auto-fetched when omitted")
		f.dryRun = fs.Bool("dry-run", false, "validate without persisting")
		f.yes = fs.Bool("yes", false, "confirm rollout mutation non-interactively")
	}
	return f
}

func validateILBOutputMode(asJSON, asTable bool) error {
	if asJSON && asTable {
		return fmt.Errorf("--json and --table cannot be used together")
	}
	return nil
}

func confirmMutation(stdin io.Reader, stderr io.Writer, action, etag string, yes, dryRun, stdinConsumed bool) error {
	if yes || dryRun {
		return nil
	}
	if stdinConsumed {
		return fmt.Errorf("ilb %s with --file - requires --yes or --dry-run", action)
	}
	return confirmILBAction(stdin, stderr, action, etag)
}

func (r runner) statusCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("ilb status", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	common := registerILBCommonFlags(fs, false)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("ilb status does not accept positional arguments: %v", fs.Args())
	}
	if err := validateILBOutputMode(*common.asJSON, *common.asTable); err != nil {
		return err
	}
	ep, err := r.resolveEndpoint(*common.endpoint)
	if err != nil {
		return err
	}
	_, _, body, err := r.fetchCurrentStatus(ctx, ep)
	if err != nil {
		return err
	}
	return writeILBOutput(stdout, body, *common.asTable)
}

func (r runner) shadowCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("ilb shadow", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	common := registerILBCommonFlags(fs, true)
	file := fs.String("file", "", "ILB policy JSON file path, or - for stdin (required)")
	minObs := fs.Int64("min-observations", 0, "minimum shadow observations required before promotion")
	minWin := fs.Int64("min-window-sec", 0, "minimum shadow observation window in seconds")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("ilb shadow does not accept positional arguments: %v", fs.Args())
	}
	if err := validateILBOutputMode(*common.asJSON, *common.asTable); err != nil {
		return err
	}
	if strings.TrimSpace(*file) == "" {
		return fmt.Errorf("ilb shadow requires --file")
	}
	raw, err := readInput(*file, stdin)
	if err != nil {
		return fmt.Errorf("read %s: %w", *file, err)
	}
	req, err := decodeILBShadowRequest(raw, fs, *minObs, *minWin)
	if err != nil {
		return err
	}
	ep, err := r.resolveEndpoint(*common.endpoint)
	if err != nil {
		return err
	}
	etag, err := r.resolveIfMatch(ctx, ep, *common.ifMatch, fs.Changed("if-match"))
	if err != nil {
		return err
	}
	if err := confirmMutation(stdin, stderr, "shadow", etag, *common.yes, *common.dryRun, *file == "-"); err != nil {
		return err
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return err
	}
	body, err := r.doMutation(ctx, ep, http.MethodPut, PolicyShadowPath, payload, etag, *common.dryRun)
	if err != nil {
		return err
	}
	return writeILBOutput(stdout, body, *common.asTable)
}

func (r runner) canaryCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("ilb canary", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	common := registerILBCommonFlags(fs, true)
	weight := fs.Int("weight", -1, "canary traffic percentage 0..100 (required)")
	file := fs.String("file", "", "optional JSON file with slo_guardrails (or - for stdin)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("ilb canary does not accept positional arguments: %v", fs.Args())
	}
	if err := validateILBOutputMode(*common.asJSON, *common.asTable); err != nil {
		return err
	}
	if !fs.Changed("weight") || *weight < 0 || *weight > 100 {
		return fmt.Errorf("ilb canary requires --weight between 0 and 100")
	}
	req := ConfigureCanaryRequest{CanaryWeightPct: *weight}
	stdinConsumed := false
	if fs.Changed("file") {
		stdinConsumed = *file == "-"
		guardrails, err := readGuardrailsFile(*file, stdin)
		if err != nil {
			return err
		}
		req.SLOGuardrails = &guardrails
	}
	ep, err := r.resolveEndpoint(*common.endpoint)
	if err != nil {
		return err
	}
	etag, err := r.resolveIfMatch(ctx, ep, *common.ifMatch, fs.Changed("if-match"))
	if err != nil {
		return err
	}
	if err := confirmMutation(stdin, stderr, "canary", etag, *common.yes, *common.dryRun, stdinConsumed); err != nil {
		return err
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return err
	}
	body, err := r.doMutation(ctx, ep, http.MethodPut, PolicyCanaryPath, payload, etag, *common.dryRun)
	if err != nil {
		return err
	}
	return writeILBOutput(stdout, body, *common.asTable)
}

func (r runner) guardrailsCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("ilb guardrails", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	common := registerILBCommonFlags(fs, true)
	file := fs.String("file", "", "optional JSON file with ILB SLO guardrails (or - for stdin)")
	enabled := fs.Bool("enabled", false, "enable or disable the SLO watchdog")
	maxErrRate := fs.Float64("max-error-rate-pct", 0, "maximum error rate percentage (0..100)")
	maxFailRate := fs.Float64("max-failover-rate-pct", 0, "maximum failover rate percentage (0..100)")
	maxErrors := fs.Int64("max-errors", 0, "maximum absolute errors before auto-rollback")
	maxPSI := fs.Int64("max-psi-breaches", 0, "maximum PSI breaches before auto-rollback")
	minSamples := fs.Int64("min-samples", 0, "minimum observations before rate thresholds fire")
	soakSec := fs.Int64("soak-window-sec", 0, "post-promotion soak window in seconds")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("ilb guardrails does not accept positional arguments: %v", fs.Args())
	}
	if err := validateILBOutputMode(*common.asJSON, *common.asTable); err != nil {
		return err
	}
	ep, err := r.resolveEndpoint(*common.endpoint)
	if err != nil {
		return err
	}
	var g SLOGuardrails
	var fetchedETag string
	stdinConsumed := false
	if fs.Changed("file") {
		stdinConsumed = *file == "-"
		g, err = readGuardrailsFile(*file, stdin)
		if err != nil {
			return err
		}
	} else {
		// Merge flag-only updates with stored guardrails so omitted flags do not
		// reset existing thresholds or disable the SLO watchdog.
		current, currentETag, _, fetchErr := r.fetchCurrentStatus(ctx, ep)
		if fetchErr != nil {
			return fmt.Errorf("fetch current ILB guardrails: %w", fetchErr)
		}
		g = current.SLOGuardrails
		fetchedETag = currentETag
	}
	applyGuardrailFlags(fs, &g, *enabled, *maxErrRate, *maxFailRate, *maxErrors, *maxPSI, *minSamples, *soakSec)
	var etag string
	if fs.Changed("if-match") {
		etag, err = normalizeIfMatch(*common.ifMatch)
	} else if fetchedETag != "" {
		etag, err = normalizeIfMatch(fetchedETag)
	} else {
		etag, err = r.resolveIfMatch(ctx, ep, "", false)
	}
	if err != nil {
		return err
	}
	if err := confirmMutation(stdin, stderr, "guardrails", etag, *common.yes, *common.dryRun, stdinConsumed); err != nil {
		return err
	}
	payload, err := json.Marshal(UpdateSLOGuardrailsRequest{SLOGuardrails: g})
	if err != nil {
		return err
	}
	body, err := r.doMutation(ctx, ep, http.MethodPut, PolicyGuardrailsPath, payload, etag, *common.dryRun)
	if err != nil {
		return err
	}
	return writeILBOutput(stdout, body, *common.asTable)
}

func (r runner) promoteCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("ilb promote", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	common := registerILBCommonFlags(fs, true)
	minObs := fs.Int64("min-observations", 0, "optional stricter minimum observation gate")
	minWin := fs.Int64("min-window-sec", 0, "optional stricter minimum observation window in seconds")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("ilb promote does not accept positional arguments: %v", fs.Args())
	}
	if err := validateILBOutputMode(*common.asJSON, *common.asTable); err != nil {
		return err
	}
	ep, err := r.resolveEndpoint(*common.endpoint)
	if err != nil {
		return err
	}
	etag, err := r.resolveIfMatch(ctx, ep, *common.ifMatch, fs.Changed("if-match"))
	if err != nil {
		return err
	}
	if err := confirmMutation(stdin, stderr, "promote", etag, *common.yes, *common.dryRun, false); err != nil {
		return err
	}
	payload, err := encodeILBPromotePayload(fs, *minObs, *minWin)
	if err != nil {
		return err
	}
	body, err := r.doMutation(ctx, ep, http.MethodPost, PolicyPromotePath, payload, etag, *common.dryRun)
	if err != nil {
		return err
	}
	return writeILBOutput(stdout, body, *common.asTable)
}

func (r runner) rollbackCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("ilb rollback", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	common := registerILBCommonFlags(fs, true)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("ilb rollback does not accept positional arguments: %v", fs.Args())
	}
	if err := validateILBOutputMode(*common.asJSON, *common.asTable); err != nil {
		return err
	}
	ep, err := r.resolveEndpoint(*common.endpoint)
	if err != nil {
		return err
	}
	etag, err := r.resolveIfMatch(ctx, ep, *common.ifMatch, fs.Changed("if-match"))
	if err != nil {
		return err
	}
	if err := confirmMutation(stdin, stderr, "rollback", etag, *common.yes, *common.dryRun, false); err != nil {
		return err
	}
	body, err := r.doMutation(ctx, ep, http.MethodPost, PolicyRollbackPath, nil, etag, *common.dryRun)
	if err != nil {
		return err
	}
	return writeILBOutput(stdout, body, *common.asTable)
}
