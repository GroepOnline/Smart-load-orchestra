package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/tailscaledrift"
)

const (
	envTailscaleAuthOrigin = "AUTH_TAILSCALE_GITOPS_ORIGIN"
	envChefAuthOrigin      = "CHEF_AUTH_ORIGIN"
)

type tailscaleDriftOptions struct {
	authOrigin     string
	tokenEnv       string
	target         string
	desiredPolicy  string
	planPath       string
	expiryWarnDays int
	retiredHosts   string
	timeout        time.Duration
	failOnDrift    bool
}

func parseTailscaleDriftFlags(args []string, stderr io.Writer) (tailscaleDriftOptions, error) {
	flags := flag.NewFlagSet("chef-cli tailscale-drift", flag.ContinueOnError)
	flags.SetOutput(stderr)
	var opts tailscaleDriftOptions
	flags.StringVar(&opts.authOrigin, "auth-origin", defaultTailscaleAuthOrigin(), "chefgroep-auth origin URL (env: AUTH_TAILSCALE_GITOPS_ORIGIN or CHEF_AUTH_ORIGIN)")
	flags.StringVar(&opts.tokenEnv, "token-env", envAuthToken, "environment variable holding the scoped tailscale:read bearer token")
	flags.StringVar(&opts.target, "target", "", "optional chefgroep-auth Tailscale target identifier")
	flags.StringVar(&opts.desiredPolicy, "desired-policy", "", "optional path to desired.hujson for exact-byte policy drift check")
	flags.StringVar(&opts.planPath, "plan", "", "optional path to tailscale-plan-v1 plan.json for ETag drift check")
	flags.IntVar(&opts.expiryWarnDays, "expiry-warn-days", 60, "days before key expiry to escalate server findings to critical")
	flags.StringVar(&opts.retiredHosts, "retired-hosts", "", "optional comma-separated list of additional retired hostnames")
	flags.DurationVar(&opts.timeout, "timeout", defaultAPITimeout, "HTTP request timeout for chefgroep-auth API calls")
	flags.BoolVar(&opts.failOnDrift, "fail-on-drift", false, "exit non-zero when one or more drift findings are detected")
	if err := flags.Parse(args); err != nil {
		return opts, err
	}
	if flags.NArg() != 0 {
		return opts, fmt.Errorf("unexpected positional arguments: %s", strings.Join(flags.Args(), " "))
	}
	if opts.expiryWarnDays <= 0 {
		return opts, errors.New("--expiry-warn-days must be positive")
	}
	if opts.timeout <= 0 {
		return opts, errors.New("--timeout must be positive")
	}
	return opts, nil
}

func defaultTailscaleAuthOrigin() string {
	if v := strings.TrimSpace(os.Getenv(envTailscaleAuthOrigin)); v != "" {
		return v
	}
	return strings.TrimSpace(os.Getenv(envChefAuthOrigin))
}

func tailscaleDriftCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	opts, err := parseTailscaleDriftFlags(args, stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	token := strings.TrimSpace(os.Getenv(opts.tokenEnv))
	if token == "" {
		return fmt.Errorf("tailscale-drift requires a scoped bearer token in %s", opts.tokenEnv)
	}
	client, err := tailscaledrift.NewClient(tailscaledrift.ClientConfig{
		Origin:    opts.authOrigin,
		Token:     token,
		Target:    opts.target,
		Component: "cli",
		Version:   cliVersion(),
		Timeout:   opts.timeout,
	})
	if err != nil {
		return err
	}

	evalOpts, err := loadTailscaleDriftReference(opts)
	if err != nil {
		return err
	}
	devices, err := client.Devices(ctx)
	if err != nil {
		return err
	}
	policy, err := client.Policy(ctx)
	if err != nil {
		return err
	}

	report := tailscaledrift.Evaluate(devices, &policy, evalOpts)
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return fmt.Errorf("write tailscale drift report: %w", err)
	}
	if _, err := fmt.Fprintf(
		stderr,
		"chef-cli tailscale-drift: devices=%d online=%d updates=%d key_expiry=%d duplicates=%d retired=%d policy_drift=%t findings=%d\n",
		report.Summary.TotalDevices,
		report.Summary.OnlineDevices,
		report.Summary.UpdateAvailableOnline,
		report.Summary.KeyExpiryEnabledServers,
		report.Summary.DuplicateHostnameGroups,
		report.Summary.RetiredNodes,
		report.Summary.PolicyByteDrift || report.Summary.PolicyETagDrift || report.Policy.RetiredReferences > 0,
		report.Summary.TotalFindings,
	); err != nil {
		return err
	}
	if opts.failOnDrift && report.Summary.TotalFindings > 0 {
		return fmt.Errorf("detected %d tailscale drift finding(s)", report.Summary.TotalFindings)
	}
	return nil
}

func loadTailscaleDriftReference(opts tailscaleDriftOptions) (tailscaledrift.EvaluateOptions, error) {
	evalOpts := tailscaledrift.EvaluateOptions{
		Now:            time.Now().UTC(),
		Origin:         strings.TrimRight(strings.TrimSpace(opts.authOrigin), "/"),
		Target:         strings.TrimSpace(opts.target),
		ExpiryWarnDays: opts.expiryWarnDays,
		RetiredHosts:   splitLabels(opts.retiredHosts),
	}
	if path := strings.TrimSpace(opts.desiredPolicy); path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return evalOpts, fmt.Errorf("read desired policy %s: %w", path, err)
		}
		evalOpts.DesiredPolicy = raw
		evalOpts.HasDesiredPolicy = true
	}
	if path := strings.TrimSpace(opts.planPath); path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return evalOpts, fmt.Errorf("read plan %s: %w", path, err)
		}
		var plan tailscaledrift.Plan
		if err := json.Unmarshal(raw, &plan); err != nil {
			return evalOpts, fmt.Errorf("decode plan %s: %w", path, err)
		}
		evalOpts.Plan = &plan
	}
	return evalOpts, nil
}
