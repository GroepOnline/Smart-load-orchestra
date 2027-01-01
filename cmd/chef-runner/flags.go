package main

import (
	"flag"
	"io"
)

type oauthFlags struct {
	tokenURL, clientID, clientSecretFile, privateKeyFile *string
	privateKeyID, dpopKeyFile, authMethod, resource      *string
	scope                                                *string
}

func registerOAuthFlags(fs *flag.FlagSet) oauthFlags {
	return oauthFlags{
		tokenURL:         fs.String("oauth-token-url", "", "OAuth 2.0 POST /oauth/token endpoint (env: CHEF_AUTH_TOKEN_URL)"),
		clientID:         fs.String("oauth-client-id", "", "OAuth client ID (env: CHEF_AUTH_CLIENT_ID)"),
		clientSecretFile: fs.String("oauth-client-secret-file", "", "OAuth client secret file for client_credentials (env: CHEF_AUTH_CLIENT_SECRET_FILE)"),
		privateKeyFile:   fs.String("oauth-private-key-file", "", "PEM signing key file for private_key_jwt (env: CHEF_AUTH_PRIVATE_KEY_FILE)"),
		privateKeyID:     fs.String("oauth-private-key-id", "", "optional JWS kid for private_key_jwt (env: CHEF_AUTH_PRIVATE_KEY_ID)"),
		dpopKeyFile:      fs.String("oauth-dpop-key-file", "", "PEM signing key file for RFC 9449 DPoP proof binding (env: CHEF_AUTH_DPOP_KEY_FILE)"),
		authMethod:       fs.String("oauth-auth-method", "", "OAuth token auth method: private_key_jwt or client_credentials (env: CHEF_AUTH_METHOD)"),
		resource:         fs.String("oauth-resource", "", "optional OAuth RFC 8707 resource parameter (env: CHEF_AUTH_RESOURCE)"),
		scope:            fs.String("oauth-scope", "", "optional OAuth scope parameter (env: CHEF_AUTH_SCOPE)"),
	}
}

type sandboxFlags struct {
	isolation, cgroupRoot, toolchainRoots, localCacheRoot *string
	pidsMax, localCacheQuotaBytes                         *int64
	networkIsolated                                       *bool
	mobySocket, mobyTrustedRootFile, mobyAttestationDir   *string
	mobySeccompProfile, mobyExpectedIssuer                *string
	mobyExpectedRepo, mobyExpectedWorkflow                *string
	mobyMaxCachedImages                                   *int
	secretDelivery, secretTmpfsRoot                       *string
}

func registerSandboxFlags(fs *flag.FlagSet) sandboxFlags {
	return sandboxFlags{
		isolation:            fs.String("sandbox-isolation", "", "comma-separated enabled sandbox isolation classes, e.g. linux-sandbox,moby-rootless (env: CHEF_RUNNER_SANDBOX_ISOLATION)"),
		cgroupRoot:           fs.String("sandbox-cgroup-root", "", "optional delegated cgroup v2 root directory for per-attempt resource limits (env: CHEF_RUNNER_SANDBOX_CGROUP_ROOT)"),
		pidsMax:              fs.Int64("sandbox-pids-max", 0, "optional default cgroup v2 pids.max per attempt (env: CHEF_RUNNER_SANDBOX_PIDS_MAX)"),
		networkIsolated:      fs.Bool("sandbox-network-isolated", false, "isolate sandboxed attempts in a fresh Linux network namespace (env: CHEF_RUNNER_SANDBOX_NETWORK_ISOLATED)"),
		toolchainRoots:       fs.String("sandbox-toolchain-roots", "", "comma-separated absolute read-only toolchain roots bind-mounted into the sandbox (env: CHEF_RUNNER_SANDBOX_TOOLCHAIN_ROOTS)"),
		localCacheRoot:       fs.String("local-cache-root", "", "optional absolute root for trust-tiered local build/module caches (env: CHEF_RUNNER_LOCAL_CACHE_ROOT)"),
		localCacheQuotaBytes: fs.Int64("local-cache-quota-bytes", 0, "optional per-tier disk quota in bytes for trust-tiered local caches (env: CHEF_RUNNER_LOCAL_CACHE_QUOTA_BYTES)"),
		mobySocket:           fs.String("moby-socket", "", "rootless Moby/Docker Unix socket path, never /var/run/docker.sock (env: CHEF_RUNNER_MOBY_SOCKET)"),
		mobyTrustedRootFile:  fs.String("moby-trusted-root-file", "", "Sigstore trusted_root.json file for offline image attestation verification (env: CHEF_RUNNER_MOBY_TRUSTED_ROOT_FILE)"),
		mobyAttestationDir:   fs.String("moby-attestation-dir", "", "directory containing offline Sigstore attestation bundles indexed by sha256 digest (env: CHEF_RUNNER_MOBY_ATTESTATION_DIR)"),
		mobySeccompProfile:   fs.String("moby-seccomp-profile", "", "optional restrictive seccomp JSON profile file for Moby rootless containers (env: CHEF_RUNNER_MOBY_SECCOMP_PROFILE)"),
		mobyExpectedIssuer:   fs.String("moby-expected-issuer", "", "expected Fulcio OIDC issuer for offline Sigstore image verification (env: CHEF_RUNNER_MOBY_EXPECTED_ISSUER)"),
		mobyExpectedRepo:     fs.String("moby-expected-repo", "", "expected source repository owner/repo for offline Sigstore image verification (env: CHEF_RUNNER_MOBY_EXPECTED_REPO)"),
		mobyExpectedWorkflow: fs.String("moby-expected-signer-workflow", "", "optional expected signer workflow ref for offline Sigstore image verification (env: CHEF_RUNNER_MOBY_EXPECTED_SIGNER_WORKFLOW)"),
		mobyMaxCachedImages:  fs.Int("moby-max-cached-images", 0, "max cached image digests reported per heartbeat, capped at 64 (env: CHEF_RUNNER_MOBY_MAX_CACHED_IMAGES)"),
		secretDelivery:       fs.String("secret-delivery", "", "runtime secret delivery mode: file (default) or env (env: CHEF_RUNNER_SECRET_DELIVERY)"),
		secretTmpfsRoot:      fs.String("secret-tmpfs-root", "", "optional absolute root directory for per-attempt tmpfs secret files (env: CHEF_RUNNER_SECRET_TMPFS_ROOT)"),
	}
}

type runnerWorkspaceFlags struct {
	workspaceRoot, gitBaseURL, gitMirrorRoot, gitCAFile *string
	execEnvAllow                                        *string
	repoMaterializeMS, toolchainProbeMS                 *int64
}

func registerRunnerWorkspaceFlags(fs *flag.FlagSet) runnerWorkspaceFlags {
	return runnerWorkspaceFlags{
		workspaceRoot:     fs.String("workspace-root", "", "absolute root for fresh per-attempt execution workspaces (env: CHEF_RUNNER_WORKSPACE_ROOT)"),
		gitBaseURL:        fs.String("git-base-url", "", "git remote base URL or absolute mirror root used to resolve owner/repo (env: CHEF_RUNNER_GIT_BASE_URL)"),
		gitMirrorRoot:     fs.String("git-mirror-root", "", "optional absolute root for host-local bare git mirrors (env: CHEF_RUNNER_GIT_MIRROR_ROOT)"),
		gitCAFile:         fs.String("git-ca-file", "", "optional absolute CA bundle file for an https git remote (env: CHEF_RUNNER_GIT_CA_FILE)"),
		repoMaterializeMS: fs.Int64("repo-materialize-timeout-ms", 0, "exact repository materialization timeout in milliseconds (env: CHEF_RUNNER_REPO_MATERIALIZE_TIMEOUT_MS)"),
		toolchainProbeMS:  fs.Int64("toolchain-probe-timeout-ms", 0, "exact toolchain version probe timeout in milliseconds (env: CHEF_RUNNER_TOOLCHAIN_PROBE_TIMEOUT_MS)"),
		execEnvAllow:      fs.String("exec-env-allow", "", "comma-separated environment variable allowlist for artifact/cache-free execution (env: CHEF_RUNNER_EXEC_ENV_ALLOW)"),
	}
}

type runnerTimerFlags struct {
	timersJSON, timersFile                        *string
	hbMS, acceptMS, runningMS                     *int64
	reaperMS, failoverMS, marginMS, outputDrainMS *int64
	bufferBytes, nodeResponseBytes                *int64
}

func registerRunnerTimerFlags(fs *flag.FlagSet) runnerTimerFlags {
	return runnerTimerFlags{
		timersJSON:        fs.String("timers-json", "", "Class-C timer policy as a JSON object (env: CHEF_RUNNER_TIMERS_JSON)"),
		timersFile:        fs.String("timers-file", "", "Class-C timer policy JSON file, '-' for stdin (env: CHEF_RUNNER_TIMERS_FILE)"),
		hbMS:              fs.Int64("heartbeat-interval-ms", 0, "heartbeat_interval_ms (env: CHEF_RUNNER_HEARTBEAT_INTERVAL_MS)"),
		acceptMS:          fs.Int64("accept-ttl-ms", 0, "accept_ttl_ms (env: CHEF_RUNNER_ACCEPT_TTL_MS)"),
		runningMS:         fs.Int64("running-lease-ttl-ms", 0, "running_lease_ttl_ms (env: CHEF_RUNNER_RUNNING_LEASE_TTL_MS)"),
		reaperMS:          fs.Int64("reaper-interval-ms", 0, "reaper_interval_ms (env: CHEF_RUNNER_REAPER_INTERVAL_MS)"),
		failoverMS:        fs.Int64("failover-budget-ms", 0, "failover_budget_ms (env: CHEF_RUNNER_FAILOVER_BUDGET_MS)"),
		marginMS:          fs.Int64("self-fence-margin-ms", 0, "self_fence_margin_ms (env: CHEF_RUNNER_SELF_FENCE_MARGIN_MS)"),
		outputDrainMS:     fs.Int64("output-drain-timeout-ms", 0, "output_drain_timeout_ms (env: CHEF_RUNNER_OUTPUT_DRAIN_TIMEOUT_MS)"),
		bufferBytes:       fs.Int64("offline-log-buffer-bytes", 0, "offline_log_buffer_bytes (env: CHEF_RUNNER_OFFLINE_LOG_BUFFER_BYTES)"),
		nodeResponseBytes: fs.Int64("node-max-response-bytes", 0, "node_max_response_bytes (env: CHEF_RUNNER_NODE_MAX_RESPONSE_BYTES)"),
	}
}

type runnerCapacityFlags struct {
	cpuMillis, memoryBytes, diskBytes, availableSlots *int64
}

func registerRunnerCapacityFlags(fs *flag.FlagSet) runnerCapacityFlags {
	return runnerCapacityFlags{
		cpuMillis:      fs.Int64("cpu-millis", 0, "runner CPU capacity in millicores; auto-probed during --enroll when omitted (env: CHEF_RUNNER_CPU_MILLIS)"),
		memoryBytes:    fs.Int64("memory-bytes", 0, "runner memory capacity in bytes; auto-probed during --enroll when omitted (env: CHEF_RUNNER_MEMORY_BYTES)"),
		diskBytes:      fs.Int64("disk-bytes", 0, "runner disk capacity in bytes; auto-probed during --enroll when omitted (env: CHEF_RUNNER_DISK_BYTES)"),
		availableSlots: fs.Int64("available-slots", 0, "currently available execution slots (env: CHEF_RUNNER_AVAILABLE_SLOTS)"),
	}
}

type runnerFlags struct {
	showVersion, checkPSI, validateTimers, runNext, daemonMode, deriveJobCommand *bool
	enroll                                                                       enrollFlags
	artifacts                                                                    artifactFlags
	oauth                                                                        oauthFlags
	sandbox                                                                      sandboxFlags
	runAttempt, psiRoot                                                          *string
	nodeEndpoints, systemID, tokenFile                                           *string
	runnerWorkspaceFlags
	runnerTimerFlags
	runnerCapacityFlags
}

func (f runnerFlags) oauthInput() oauthCLIInput {
	return oauthCLIInput{
		tokenURL:         *f.oauth.tokenURL,
		clientID:         *f.oauth.clientID,
		clientSecretFile: *f.oauth.clientSecretFile,
		privateKeyFile:   *f.oauth.privateKeyFile,
		privateKeyID:     *f.oauth.privateKeyID,
		dpopKeyFile:      *f.oauth.dpopKeyFile,
		authMethod:       *f.oauth.authMethod,
		resource:         *f.oauth.resource,
		scope:            *f.oauth.scope,
	}
}

func (f runnerFlags) derivationInput() derivationCLIInput {
	return derivationCLIInput{
		enabled:                *f.deriveJobCommand,
		workspaceRoot:          *f.workspaceRoot,
		gitBaseURL:             *f.gitBaseURL,
		gitMirrorRoot:          *f.gitMirrorRoot,
		gitCAFile:              *f.gitCAFile,
		repoMaterializeMS:      *f.repoMaterializeMS,
		toolchainProbeMS:       *f.toolchainProbeMS,
		execEnvAllow:           *f.execEnvAllow,
		sandboxIsolation:       *f.sandbox.isolation,
		cgroupRoot:             *f.sandbox.cgroupRoot,
		sandboxPidsMax:         *f.sandbox.pidsMax,
		sandboxNetworkIsolated: *f.sandbox.networkIsolated,
		sandboxToolchainRoots:  *f.sandbox.toolchainRoots,
		localCacheRoot:         *f.sandbox.localCacheRoot,
		localCacheQuotaBytes:   *f.sandbox.localCacheQuotaBytes,
		mobySocket:             *f.sandbox.mobySocket,
		mobyTrustedRootFile:    *f.sandbox.mobyTrustedRootFile,
		mobyAttestationDir:     *f.sandbox.mobyAttestationDir,
		mobySeccompFile:        *f.sandbox.mobySeccompProfile,
		mobyExpectedIssuer:     *f.sandbox.mobyExpectedIssuer,
		mobyExpectedRepo:       *f.sandbox.mobyExpectedRepo,
		mobyExpectedWorkflow:   *f.sandbox.mobyExpectedWorkflow,
		mobyMaxCachedImages:    *f.sandbox.mobyMaxCachedImages,
		secretDelivery:         *f.sandbox.secretDelivery,
		secretTmpfsRoot:        *f.sandbox.secretTmpfsRoot,
	}
}

func newRunnerFlagSet(stderr io.Writer) (*flag.FlagSet, runnerFlags) {
	fs := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
	fs.SetOutput(stderr)

	flags := runnerFlags{
		showVersion:          fs.Bool("version", false, "print version and exit"),
		checkPSI:             fs.Bool("check-psi", false, "read Linux PSI pressure stats and exit"),
		validateTimers:       fs.Bool("validate-timers", false, "validate Class-C timer policy and exit"),
		runAttempt:           fs.String("run-attempt", "", "execute one explicitly assigned attempt and exit"),
		runNext:              fs.Bool("run-next", false, "discover the next offered attempt through the node channel, execute it and exit"),
		daemonMode:           fs.Bool("daemon", false, "run continuously, sending idle heartbeats and executing offered attempts until signaled"),
		enroll:               registerEnrollFlags(fs),
		artifacts:            registerArtifactFlags(fs),
		oauth:                registerOAuthFlags(fs),
		sandbox:              registerSandboxFlags(fs),
		deriveJobCommand:     fs.Bool("derive-job-command", false, "derive the exact command and repository checkout from canonical job impact (env: CHEF_RUNNER_DERIVE_JOB_COMMAND)"),
		runnerWorkspaceFlags: registerRunnerWorkspaceFlags(fs),
		psiRoot:              fs.String("psi-root", "", "pressure file root, default /proc/pressure (env: CHEF_RUNNER_PSI_ROOT)"),
		runnerTimerFlags:     registerRunnerTimerFlags(fs),
		nodeEndpoints:        fs.String("node-endpoints", "", "ordered comma-separated control endpoints (env: CHEF_RUNNER_NODE_ENDPOINTS)"),
		systemID:             fs.String("system-id", "", "bound System identifier (env: CHEF_RUNNER_SYSTEM_ID)"),
		tokenFile:            fs.String("token-file", "", "file containing the static node bearer JWT fallback when OAuth is unset (env: CHEF_RUNNER_TOKEN_FILE)"),
		runnerCapacityFlags:  registerRunnerCapacityFlags(fs),
	}

	fs.Usage = newRunnerUsage(fs, stderr)
	return fs, flags
}
