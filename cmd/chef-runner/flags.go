package main

import (
	"flag"
	"io"
)

type oauthFlags struct {
	tokenURL         *string
	clientID         *string
	clientSecretFile *string
	privateKeyFile   *string
	privateKeyID     *string
	dpopKeyFile      *string
	authMethod       *string
	resource         *string
	scope            *string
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
	isolation, cgroupRoot, toolchainRoots, localCacheRoot   *string
	pidsMax, localCacheQuotaBytes                           *int64
	networkIsolated                                         *bool
	mobySocket, mobyTrustedRootFile, mobyAttestationDir     *string
	mobySeccompProfile, mobyExpectedIssuer                  *string
	mobyExpectedRepo, mobyExpectedWorkflow                  *string
	mobyMaxCachedImages                                     *int
}

func registerSandboxFlags(fs *flag.FlagSet) sandboxFlags {
	return sandboxFlags{
		isolation:            fs.String("sandbox-isolation", "", "comma-separated enabled sandbox isolation classes (e.g. linux-sandbox,moby-rootless)"),
		cgroupRoot:           fs.String("sandbox-cgroup-root", "", "optional delegated cgroup v2 root directory for per-attempt resource limits"),
		pidsMax:              fs.Int64("sandbox-pids-max", 0, "optional default cgroup v2 pids.max per attempt"),
		networkIsolated:      fs.Bool("sandbox-network-isolated", false, "isolate sandboxed attempts in a fresh Linux network namespace"),
		toolchainRoots:       fs.String("sandbox-toolchain-roots", "", "comma-separated absolute read-only toolchain roots bind-mounted into the sandbox"),
		localCacheRoot:       fs.String("local-cache-root", "", "optional absolute root for trust-tiered local build/module caches"),
		localCacheQuotaBytes: fs.Int64("local-cache-quota-bytes", 0, "optional per-tier disk quota in bytes for trust-tiered local caches"),
		mobySocket:           fs.String("moby-socket", "", "rootless Moby/Docker Unix socket path (never /var/run/docker.sock)"),
		mobyTrustedRootFile:  fs.String("moby-trusted-root-file", "", "Sigstore trusted_root.json file for offline image attestation verification"),
		mobyAttestationDir:   fs.String("moby-attestation-dir", "", "directory containing offline Sigstore attestation bundles indexed by sha256 digest"),
		mobySeccompProfile:   fs.String("moby-seccomp-profile", "", "optional restrictive seccomp JSON profile file for Moby rootless containers"),
		mobyExpectedIssuer:   fs.String("moby-expected-issuer", "", "expected Fulcio OIDC issuer for offline Sigstore image verification"),
		mobyExpectedRepo:     fs.String("moby-expected-repo", "", "expected source repository (owner/repo) for offline Sigstore image verification"),
		mobyExpectedWorkflow: fs.String("moby-expected-signer-workflow", "", "optional expected signer workflow ref for offline Sigstore image verification"),
		mobyMaxCachedImages:  fs.Int("moby-max-cached-images", 0, "max cached image digests reported per heartbeat (capped at 64)"),
	}
}

type runnerFlags struct {
	showVersion       *bool
	checkPSI          *bool
	validateTimers    *bool
	runAttempt        *string
	runNext           *bool
	daemonMode        *bool
	enroll            enrollFlags
	artifacts         artifactFlags
	oauth             oauthFlags
	sandbox           sandboxFlags
	deriveJobCommand  *bool
	workspaceRoot     *string
	gitBaseURL        *string
	gitMirrorRoot     *string
	gitCAFile         *string
	repoMaterializeMS *int64
	toolchainProbeMS  *int64
	execEnvAllow      *string
	psiRoot           *string
	timersJSON             *string
	timersFile             *string
	hbMS                   *int64
	acceptMS               *int64
	runningMS              *int64
	reaperMS               *int64
	failoverMS             *int64
	marginMS               *int64
	outputDrainMS          *int64
	bufferBytes            *int64
	nodeResponseBytes      *int64
	nodeEndpoints          *string
	systemID               *string
	tokenFile              *string
	cpuMillis              *int64
	memoryBytes            *int64
	diskBytes              *int64
	availableSlots         *int64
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
	}
}

func newRunnerFlagSet(stderr io.Writer) (*flag.FlagSet, runnerFlags) {
	fs := flag.NewFlagSet("chef-runner", flag.ContinueOnError)
	fs.SetOutput(stderr)

	flags := runnerFlags{
		showVersion:            fs.Bool("version", false, "print version and exit"),
		checkPSI:               fs.Bool("check-psi", false, "read Linux PSI pressure stats and exit"),
		validateTimers:         fs.Bool("validate-timers", false, "validate Class-C timer policy and exit"),
		runAttempt:             fs.String("run-attempt", "", "execute one explicitly assigned attempt and exit"),
		runNext:                fs.Bool("run-next", false, "discover the next offered attempt through the node channel, execute it and exit"),
		daemonMode:             fs.Bool("daemon", false, "run continuously, sending idle heartbeats and executing offered attempts until signaled"),
		enroll:                 registerEnrollFlags(fs),
		artifacts:              registerArtifactFlags(fs),
		oauth:                  registerOAuthFlags(fs),
		sandbox:                registerSandboxFlags(fs),
		deriveJobCommand:       fs.Bool("derive-job-command", false, "derive the exact command and repository checkout from canonical job impact"),
		workspaceRoot:          fs.String("workspace-root", "", "absolute root for fresh per-attempt execution workspaces"),
		gitBaseURL:             fs.String("git-base-url", "", "git remote base URL or absolute mirror root used to resolve owner/repo"),
		gitMirrorRoot:          fs.String("git-mirror-root", "", "optional absolute root for host-local bare git mirrors"),
		gitCAFile:              fs.String("git-ca-file", "", "optional absolute CA bundle file for an https git remote"),
		repoMaterializeMS:      fs.Int64("repo-materialize-timeout-ms", 0, "exact repository materialization timeout in milliseconds"),
		toolchainProbeMS:       fs.Int64("toolchain-probe-timeout-ms", 0, "exact toolchain version probe timeout in milliseconds"),
		execEnvAllow:           fs.String("exec-env-allow", "", "comma-separated environment variable allowlist for artifact/cache-free execution"),
		psiRoot:                fs.String("psi-root", "", "pressure file root (default /proc/pressure)"),
		timersJSON:             fs.String("timers-json", "", "Class-C timer policy as a JSON object"),
		timersFile:             fs.String("timers-file", "", "Class-C timer policy JSON file ('-' for stdin)"),
		hbMS:                   fs.Int64("heartbeat-interval-ms", 0, "heartbeat_interval_ms"),
		acceptMS:               fs.Int64("accept-ttl-ms", 0, "accept_ttl_ms"),
		runningMS:              fs.Int64("running-lease-ttl-ms", 0, "running_lease_ttl_ms"),
		reaperMS:               fs.Int64("reaper-interval-ms", 0, "reaper_interval_ms"),
		failoverMS:             fs.Int64("failover-budget-ms", 0, "failover_budget_ms"),
		marginMS:               fs.Int64("self-fence-margin-ms", 0, "self_fence_margin_ms"),
		outputDrainMS:          fs.Int64("output-drain-timeout-ms", 0, "output_drain_timeout_ms"),
		bufferBytes:            fs.Int64("offline-log-buffer-bytes", 0, "offline_log_buffer_bytes"),
		nodeResponseBytes:      fs.Int64("node-max-response-bytes", 0, "node_max_response_bytes"),
		nodeEndpoints:          fs.String("node-endpoints", "", "ordered comma-separated control endpoints"),
		systemID:               fs.String("system-id", "", "bound System identifier"),
		tokenFile:              fs.String("token-file", "", "file containing the static node bearer JWT (fallback when OAuth is unset)"),
		cpuMillis:              fs.Int64("cpu-millis", 0, "runner CPU capacity in millicores"),
		memoryBytes:            fs.Int64("memory-bytes", 0, "runner memory capacity in bytes"),
		diskBytes:              fs.Int64("disk-bytes", 0, "runner disk capacity in bytes"),
		availableSlots:         fs.Int64("available-slots", 0, "currently available execution slots"),
	}

	fs.Usage = newRunnerUsage(fs, stderr)
	return fs, flags
}
