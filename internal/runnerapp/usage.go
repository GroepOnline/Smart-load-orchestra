package runnerapp

import (
	"flag"
	"fmt"
	"io"
	"strings"
)

type flagGroup struct {
	title string
	names []string
}

func runnerFlagGroups() []flagGroup {
	return append(runnerCoreFlagGroups(), runnerWorkloadFlagGroups()...)
}

func runnerCoreFlagGroups() []flagGroup {
	return []flagGroup{
		{
			title: "Actions",
			names: []string{
				"version", "check-psi", "validate-timers", "enroll",
				"run-attempt", "run-next", "daemon",
			},
		},
		{
			title: "Control plane and authentication",
			names: []string{
				"node-endpoints", "system-id", "token-file",
				"oauth-token-url", "oauth-client-id", "oauth-client-secret-file",
				"oauth-private-key-file", "oauth-private-key-id", "oauth-dpop-key-file",
				"oauth-auth-method", "oauth-resource", "oauth-scope",
			},
		},
		{
			title: "Timers policy (Class-C)",
			names: []string{
				"timers-file", "timers-json", "heartbeat-interval-ms",
				"accept-ttl-ms", "running-lease-ttl-ms", "reaper-interval-ms",
				"failover-budget-ms", "self-fence-margin-ms", "output-drain-timeout-ms",
				"offline-log-buffer-bytes", "node-max-response-bytes",
			},
		},
		{
			title: "Host capacity",
			names: []string{"cpu-millis", "memory-bytes", "disk-bytes", "available-slots"},
		},
	}
}

func runnerWorkloadFlagGroups() []flagGroup {
	return []flagGroup{
		{
			title: "Job derivation",
			names: []string{
				"derive-job-command", "workspace-root", "git-base-url",
				"git-mirror-root", "git-ca-file", "repo-materialize-timeout-ms",
				"toolchain-probe-timeout-ms", "exec-env-allow",
			},
		},
		{
			title: "Sandbox and local cache",
			names: []string{
				"sandbox-isolation", "sandbox-cgroup-root", "sandbox-pids-max",
				"sandbox-network-isolated", "sandbox-toolchain-roots",
				"local-cache-root", "local-cache-quota-bytes",
				"moby-socket", "moby-trusted-root-file", "moby-attestation-dir",
				"moby-seccomp-profile", "moby-expected-issuer", "moby-expected-repo",
				"moby-expected-signer-workflow", "moby-pause-image", "moby-probe-image", "moby-max-cached-images",
				"secret-delivery", "secret-tmpfs-root",
			},
		},
		{
			title: "Artifacts",
			names: []string{
				"artifact-dir", "artifact-max-files", "artifact-max-file-bytes",
				"artifact-max-bytes", "artifact-upload-timeout-ms",
			},
		},
		{
			title: "Enrollment (--enroll)",
			names: []string{
				"capabilities", "idempotency-key", "wait",
				"poll-interval", "wait-timeout", "request-timeout",
				"write-env-file",
			},
		},
		{
			title: "Diagnostics (--check-psi)",
			names: []string{"psi-root"},
		},
	}
}

func newRunnerUsage(fs *flag.FlagSet, w io.Writer) func() {
	return func() {
		renderRunnerUsage(fs, w)
	}
}

func renderRunnerUsage(fs *flag.FlagSet, w io.Writer) {
	report(w, "Usage of chef-runner:\n")
	report(w, "  chef-runner <action-flag> [flags] [-- command [args...]]\n\n")

	seen := make(map[string]bool)
	for _, group := range runnerFlagGroups() {
		renderFlagGroup(fs, w, group.title, group.names, seen)
	}

	var extras []string
	fs.VisitAll(func(f *flag.Flag) {
		if !seen[f.Name] {
			extras = append(extras, f.Name)
		}
	})
	if len(extras) > 0 {
		renderFlagGroup(fs, w, "Other flags", extras, seen)
	}

	renderRunnerExamples(w)
}

func renderFlagGroup(fs *flag.FlagSet, w io.Writer, title string, names []string, seen map[string]bool) {
	var flags []*flag.Flag
	for _, name := range names {
		if f := fs.Lookup(name); f != nil {
			flags = append(flags, f)
			seen[name] = true
		}
	}
	if len(flags) == 0 {
		return
	}
	report(w, "%s:\n", title)
	for _, f := range flags {
		renderFlagLine(w, f)
	}
	report(w, "\n")
}

func renderFlagLine(w io.Writer, f *flag.Flag) {
	typeName, usage := flag.UnquoteUsage(f)
	header := fmt.Sprintf("  --%s", f.Name)
	if typeName != "" {
		header += " " + typeName
	}
	usage = strings.ReplaceAll(usage, "\n", "\n    \t")
	if len(header) <= 4 {
		report(w, "%s\t%s\n", header, usage)
		return
	}
	report(w, "%s\n    \t%s\n", header, usage)
}

func renderRunnerExamples(w io.Writer) {
	report(w, `Examples:
  # 1. Enroll a runner host on Plane 2 with OAuth 2.1 + DPoP, auto-probed host
  #    capacity, and env-file bootstrap after approval
  CHEF_AUTH_TOKEN_URL=https://auth.example.internal/oauth/token \
  CHEF_AUTH_CLIENT_ID=chef-runner-host-1 \
  CHEF_AUTH_METHOD=private_key_jwt \
  CHEF_AUTH_PRIVATE_KEY_FILE=/etc/chef-runner/client-assertion.pem \
  CHEF_AUTH_DPOP_KEY_FILE=/etc/chef-runner/dpop-signing.pem \
  chef-runner --enroll \
    --node-endpoints https://node.example.internal:8080 \
    --capabilities linux,moby-rootless \
    --request-timeout 10s \
    --node-max-response-bytes 65536 \
    --wait --poll-interval 2s --wait-timeout 10m \
    --write-env-file /etc/chef-runner/chef-runner.env

  # 2. Validate a Class-C timers policy file
  chef-runner --validate-timers --timers-file configs/bootstrap/platform-policy.json

  # 3. Run the daemon in canonical job-derivation mode reading CHEF_RUNNER_*
  #    and CHEF_AUTH_* from /etc/chef-runner/chef-runner.env (systemd ExecStart)
  chef-runner --daemon --derive-job-command
`)
}
