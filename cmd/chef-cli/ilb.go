package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/spf13/pflag"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
)

const (
	ilbPolicyStatusPath     = "/v1/control/policy/ilb"
	ilbPolicyShadowPath     = "/v1/control/policy/ilb/shadow"
	ilbPolicyCanaryPath     = "/v1/control/policy/ilb/canary"
	ilbPolicyGuardrailsPath = "/v1/control/policy/ilb/guardrails"
	ilbPolicyPromotePath    = "/v1/control/policy/ilb/promote"
	ilbPolicyRollbackPath   = "/v1/control/policy/ilb/rollback"
)

func isILBSubcommand(arg string) bool {
	switch arg {
	case "status", "shadow", "canary", "guardrails", "promote", "rollback":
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
`)
}

func ilbCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		ilbUsage(stderr)
		return fmt.Errorf("ilb requires a subcommand: status, shadow, canary, guardrails, promote, or rollback")
	}
	if action, remaining, ok := extractCommandAction(args, ilbFlagTakesValue, isILBSubcommand); ok {
		switch action {
		case "status":
			return ilbStatusCmd(ctx, remaining, stdout, stderr)
		case "shadow":
			return ilbShadowCmd(ctx, remaining, stdin, stdout, stderr)
		case "canary":
			return ilbCanaryCmd(ctx, remaining, stdin, stdout, stderr)
		case "guardrails":
			return ilbGuardrailsCmd(ctx, remaining, stdin, stdout, stderr)
		case "promote":
			return ilbPromoteCmd(ctx, remaining, stdin, stdout, stderr)
		case "rollback":
			return ilbRollbackCmd(ctx, remaining, stdin, stdout, stderr)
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

func ilbStatusCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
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
	ep, err := resolveEndpoint(*common.endpoint)
	if err != nil {
		return err
	}
	_, _, body, err := fetchCurrentILBStatus(ctx, ep)
	if err != nil {
		return err
	}
	return writeILBOutput(stdout, body, *common.asTable)
}

func ilbShadowCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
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
	ep, err := resolveEndpoint(*common.endpoint)
	if err != nil {
		return err
	}
	etag, err := resolveILBIfMatch(ctx, ep, *common.ifMatch, fs.Changed("if-match"))
	if err != nil {
		return err
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return err
	}
	body, err := doILBMutation(ctx, ep, http.MethodPut, ilbPolicyShadowPath, payload, etag, *common.dryRun)
	if err != nil {
		return err
	}
	return writeILBOutput(stdout, body, *common.asTable)
}

func ilbCanaryCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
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
	req := controlsvc.ConfigureILBCanaryRequest{CanaryWeightPct: *weight}
	if fs.Changed("file") {
		guardrails, err := readGuardrailsFile(*file, stdin)
		if err != nil {
			return err
		}
		req.SLOGuardrails = &guardrails
	}
	ep, err := resolveEndpoint(*common.endpoint)
	if err != nil {
		return err
	}
	etag, err := resolveILBIfMatch(ctx, ep, *common.ifMatch, fs.Changed("if-match"))
	if err != nil {
		return err
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return err
	}
	body, err := doILBMutation(ctx, ep, http.MethodPut, ilbPolicyCanaryPath, payload, etag, *common.dryRun)
	if err != nil {
		return err
	}
	return writeILBOutput(stdout, body, *common.asTable)
}

func ilbGuardrailsCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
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
	var g controlsvc.ILBSLOGuardrails
	if fs.Changed("file") {
		var err error
		g, err = readGuardrailsFile(*file, stdin)
		if err != nil {
			return err
		}
	}
	applyGuardrailFlags(fs, &g, *enabled, *maxErrRate, *maxFailRate, *maxErrors, *maxPSI, *minSamples, *soakSec)
	ep, err := resolveEndpoint(*common.endpoint)
	if err != nil {
		return err
	}
	etag, err := resolveILBIfMatch(ctx, ep, *common.ifMatch, fs.Changed("if-match"))
	if err != nil {
		return err
	}
	payload, err := json.Marshal(controlsvc.UpdateILBSLOGuardrailsRequest{SLOGuardrails: g})
	if err != nil {
		return err
	}
	body, err := doILBMutation(ctx, ep, http.MethodPut, ilbPolicyGuardrailsPath, payload, etag, *common.dryRun)
	if err != nil {
		return err
	}
	return writeILBOutput(stdout, body, *common.asTable)
}

func ilbPromoteCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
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
	ep, err := resolveEndpoint(*common.endpoint)
	if err != nil {
		return err
	}
	etag, err := resolveILBIfMatch(ctx, ep, *common.ifMatch, fs.Changed("if-match"))
	if err != nil {
		return err
	}
	if !*common.yes && !*common.dryRun {
		if err := confirmILBAction(stdin, stderr, "promote", etag); err != nil {
			return err
		}
	}
	payload, err := encodeILBPromotePayload(fs, *minObs, *minWin)
	if err != nil {
		return err
	}
	body, err := doILBMutation(ctx, ep, http.MethodPost, ilbPolicyPromotePath, payload, etag, *common.dryRun)
	if err != nil {
		return err
	}
	return writeILBOutput(stdout, body, *common.asTable)
}

func ilbRollbackCmd(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) error {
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
	ep, err := resolveEndpoint(*common.endpoint)
	if err != nil {
		return err
	}
	etag, err := resolveILBIfMatch(ctx, ep, *common.ifMatch, fs.Changed("if-match"))
	if err != nil {
		return err
	}
	if !*common.yes && !*common.dryRun {
		if err := confirmILBAction(stdin, stderr, "rollback", etag); err != nil {
			return err
		}
	}
	body, err := doILBMutation(ctx, ep, http.MethodPost, ilbPolicyRollbackPath, nil, etag, *common.dryRun)
	if err != nil {
		return err
	}
	return writeILBOutput(stdout, body, *common.asTable)
}
