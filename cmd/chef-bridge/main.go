// Command chef-bridge is the headless GitHub canary bridge (SPEC v2.4,
// milestone M4c). It evaluates webhook job deliveries against a Class-C
// canary selector policy and dry-run dispatches the selected slice to a
// configured control endpoint. All routing policy arrives as data; the
// binary itself holds no repository names, runner labels, endpoints or
// thresholds.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime/debug"
)

// Release builds inject these via -ldflags "-X main.version=..."; the
// commit and build date fall back to Go build info when available.
var (
	version   = "dev"
	commit    = "unknown"
	buildDate = "unknown"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 1
	}
	commands := map[string]func() int{
		"version":                   func() int { return cmdVersion(args[1:], stdout, stderr) },
		"validate-canary":           func() int { return cmdValidateCanary(args[1:], stdout, stderr) },
		"route-check":               func() int { return cmdRouteCheck(args[1:], stdin, stdout, stderr) },
		"dispatch-dryrun":           func() int { return cmdDispatchDryRun(args[1:], stdin, stdout, stderr) },
		"dispatch-admission":        func() int { return cmdDispatchAdmission(args[1:], stdin, stdout, stderr) },
		"dispatch-discovery":        func() int { return cmdDiscovery(args[0], args[1:], stdin, stdout, stderr) },
		"dispatch-source-queue":     func() int { return cmdDispatchSourceQueue(args[1:], stdin, stdout, stderr) },
		"poll-discovery":            func() int { return cmdDiscovery(args[0], args[1:], stdin, stdout, stderr) },
		"serve-webhook":             func() int { return cmdServeWebhook(args[1:], stdout, stderr) },
		"publish-local-evidence":    func() int { return cmdPublishLocalEvidence(args[1:], stdout, stderr) },
		"project-parity-evidence":   func() int { return cmdProjectParityEvidence(args[1:], stdout, stderr) },
		"audit-workload-catalog":    func() int { return cmdAuditWorkloadCatalog(args[1:], stdout, stderr) },
		"audit-discovery-cohort":    func() int { return cmdAuditDiscoveryCohort(args[1:], stdin, stdout, stderr) },
		"repeat-shadow-measurement": func() int { return cmdControlledRepeatMeasurement(args[1:], stdout, stderr) },
		"parity-report":             func() int { return cmdParityReport(args[1:], stdout, stderr) },
		"help":                      func() int { usage(stdout); return 0 },
		"-h":                        func() int { usage(stdout); return 0 },
		"--help":                    func() int { usage(stdout); return 0 },
	}
	if command, ok := commands[args[0]]; ok {
		return command()
	}
	warn(stderr, "chef-bridge: unknown command %q\n", args[0])
	usage(stderr)
	return 1
}

func cmdDiscovery(command string, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if command == "poll-discovery" {
		return cmdPollDiscovery(args, stdout, stderr)
	}
	return cmdDispatchDiscovery(args, stdin, stdout, stderr)
}

func usage(w io.Writer) {
	warn(w, `chef-bridge — headless GitHub canary bridge

Usage:
  chef-bridge version [--json]
  chef-bridge validate-canary --policy <path>
  chef-bridge route-check --policy <path> (--payload <path|-> | --repo <name> --labels <csv> --delivery-id <id> --head-sha <sha> --current-head-sha <sha> [--workflow <name> --job <name>])
  chef-bridge dispatch-dryrun --policy <path> (--payload <path|-> | --repo <name> --labels <csv> --delivery-id <id> --head-sha <sha> --current-head-sha <sha> [--workflow <name> --job <name>]) (--endpoint <url> | CHEF_CONTROL_ENDPOINT)
  chef-bridge dispatch-admission --policy <path> --payload <path|-> (--endpoint <url> | CHEF_CONTROL_ENDPOINT)
  chef-bridge dispatch-discovery --policy <path> --discovery <path|-> --github-api-url <url> --github-token-file <path> --route-inventory <path> --classifier-command <path> (--endpoint <url> | CHEF_CONTROL_ENDPOINT)
  chef-bridge dispatch-source-queue --policy <path> --queue <path|-> --github-api-url <url> --github-token-file <path> --route-inventory <path> --classifier-command <path> (--endpoint <url> | CHEF_CONTROL_ENDPOINT)
  chef-bridge poll-discovery --policy <path> --discovery-command <path> --github-api-url <url> --github-token-file <path> --route-inventory <path> --classifier-command <path> --interval <dur> --discovery-timeout <dur> --max-consecutive-failures <n> [--control-timeout <dur>] [--max-cycles <n>] (--endpoint <url> | CHEF_CONTROL_ENDPOINT)
  chef-bridge serve-webhook --policy <path> --listen <addr> --path <path> --webhook-secret-file <path> --read-timeout <dur> --write-timeout <dur> --idle-timeout <dur> --control-timeout <dur> --shutdown-timeout <dur> (--endpoint <url> | CHEF_CONTROL_ENDPOINT) [--direct-trigger --github-api-url <url> --github-token-file <path> --route-inventory <path> --classifier-command <path>]
  chef-bridge publish-local-evidence --control-url <url> --telemetry-url <url> --github-token-file <path> --cursor-file <path> --lease-key <key> --lease-holder-id <id> --lease-ttl <dur> --lease-renew-interval <dur> [--github-api-url <url>] [--max-events <n>] [--http-timeout <dur>]
  chef-bridge project-parity-evidence --control-url <url> --telemetry-url <url> --cohort <json> --output <jsonl> [--max-events <n>] [--stability-min-runs <n>] --window-start <rfc3339> --window-end <rfc3339> [--http-timeout <dur>]
  chef-bridge audit-workload-catalog --catalog <json> --github-api-url <url> --github-token-file <path> [--fit <bucket>] [--output <json>] [--http-timeout <dur>]
  chef-bridge audit-discovery-cohort --discovery <path|-> --github-api-url <url> --github-token-file <path> --classifier-command <path> [--output <json>] [--http-timeout <dur>]
  chef-bridge repeat-shadow-measurement --control-url <url> --job-id <job> --measurement-id <id> --repeats <n> [--http-timeout <dur>]
  chef-bridge parity-report --incumbent <jsonl> --orchestrator <jsonl> --max-duration-increase-percent <n> --max-cost-increase-percent <n> --orchestrator-release <id>
`)
}

func newFlagSet(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

// parseFlags returns -1 when parsing succeeded so callers can write
// `if code := parseFlags(fs, args); code >= 0 { return code }`. Flag parse
// failures and -h already printed their text; ErrHelp maps to exit 0.
func parseFlags(fs *flag.FlagSet, args []string) int {
	err := fs.Parse(args)
	switch {
	case err == nil:
		return -1
	case errors.Is(err, flag.ErrHelp):
		return 0
	default:
		return 1
	}
}

// versionInfo is the build identity reported by `version`.
type versionInfo struct {
	Component string `json:"component"`
	Version   string `json:"version"`
	Commit    string `json:"commit"`
	BuildDate string `json:"build_date"`
}

func buildInfo() versionInfo {
	info := versionInfo{
		Component: "chef-bridge",
		Version:   version,
		Commit:    commit,
		BuildDate: buildDate,
	}
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range bi.Settings {
			switch setting.Key {
			case "vcs.revision":
				if info.Commit == "unknown" {
					info.Commit = setting.Value
				}
			case "vcs.time":
				if info.BuildDate == "unknown" {
					info.BuildDate = setting.Value
				}
			}
		}
	}
	return info
}

func printJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func cmdVersion(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("version", stderr)
	asJSON := fs.Bool("json", false, "print version information as JSON")
	if code := parseFlags(fs, args); code >= 0 {
		return code
	}
	if fs.NArg() != 0 {
		warn(stderr, "chef-bridge version: unexpected arguments: %v\n", fs.Args())
		return 1
	}
	info := buildInfo()
	if *asJSON {
		if err := printJSON(stdout, info); err != nil {
			warn(stderr, "chef-bridge version: %v\n", err)
			return 1
		}
		return 0
	}
	warn(stdout, "chef-bridge %s commit=%s built=%s\n",
		info.Version, info.Commit, info.BuildDate)
	return 0
}

func cmdValidateCanary(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("validate-canary", stderr)
	policyPath := fs.String("policy", "", "path to the Class-C canary selector policy JSON (required)")
	if code := parseFlags(fs, args); code >= 0 {
		return code
	}
	if fs.NArg() != 0 {
		warn(stderr, "chef-bridge validate-canary: unexpected arguments: %v\n", fs.Args())
		return 1
	}
	if *policyPath == "" {
		warn(stderr, "chef-bridge validate-canary: --policy is required"+"\n")
		return 1
	}
	policy, err := loadCanaryPolicy(*policyPath)
	if err != nil {
		warn(stderr, "chef-bridge validate-canary: %v\n", err)
		return 1
	}
	warn(stdout, "valid canary policy %s: dispatch_mode=%s canary_percent=%d selectors=%d\n",
		*policyPath, policy.DispatchMode, policy.CanaryPercent, len(policy.Selectors))
	return 0
}

type routeCheckResult struct {
	Repo       string `json:"repo"`
	DeliveryID string `json:"delivery_id"`
	Mode       string `json:"mode"`
	Selector   string `json:"selector"`
	Bucket     int    `json:"bucket"`
	Selected   bool   `json:"selected"`
	Reason     string `json:"reason"`
}

func cmdRouteCheck(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := newFlagSet("route-check", stderr)
	policyPath := fs.String("policy", "", "path to the Class-C canary selector policy JSON (required)")
	payloadPath := fs.String("payload", "", "path to webhook job JSON payload ('-' reads stdin)")
	repo := fs.String("repo", "", "repository full name (overrides payload)")
	labels := fs.String("labels", "", "comma-separated label names (overrides payload)")
	deliveryID := fs.String("delivery-id", "", "webhook delivery id (overrides payload)")
	headSHA := fs.String("head-sha", "", "commit SHA the webhook job ran for (overrides payload)")
	currentHeadSHA := fs.String("current-head-sha", "", "current branch head SHA used for stale-commit admission (overrides payload)")
	workflow := fs.String("workflow", "", "workflow display name (overrides payload)")
	jobName := fs.String("job", "", "workflow job display name (overrides payload)")
	if code := parseFlags(fs, args); code >= 0 {
		return code
	}
	if fs.NArg() != 0 {
		warn(stderr, "chef-bridge route-check: unexpected arguments: %v\n", fs.Args())
		return 1
	}
	if *policyPath == "" {
		warn(stderr, "chef-bridge route-check: --policy is required"+"\n")
		return 1
	}
	policy, err := loadCanaryPolicy(*policyPath)
	if err != nil {
		warn(stderr, "chef-bridge route-check: %v\n", err)
		return 1
	}
	job, err := resolveJob(fs, *payloadPath, repo, labels, deliveryID, headSHA, currentHeadSHA, workflow, jobName, stdin)
	if err != nil {
		warn(stderr, "chef-bridge route-check: %v\n", err)
		return 1
	}
	decision := policy.decide(job)
	result := routeCheckResult{
		Repo:       job.Repo,
		DeliveryID: job.DeliveryID,
		Mode:       decision.Mode,
		Selector:   decision.Selector,
		Bucket:     decision.Bucket,
		Selected:   decision.Selected,
		Reason:     decision.Reason,
	}
	if err := printJSON(stdout, result); err != nil {
		warn(stderr, "chef-bridge route-check: %v\n", err)
		return 1
	}
	return 0
}

// warn writes diagnostics to w. A failed write must not change the exit path.
func warn(w io.Writer, format string, a ...any) {
	_, _ = fmt.Fprintf(w, format, a...)
}
