package runnerapp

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

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

type oauthCLIInput struct {
	tokenURL         string
	clientID         string
	clientSecretFile string
	privateKeyFile   string
	privateKeyID     string
	dpopKeyFile      string
	authMethod       string
	resource         string
	scope            string
}

type enrollFlags struct {
	enabled        *bool
	capabilities   *string
	idempotencyKey *string
	wait           *bool
	pollInterval   *time.Duration
	waitTimeout    *time.Duration
	requestTimeout *time.Duration
	writeEnvFile   *string
}

func registerEnrollFlags(fs *flag.FlagSet) enrollFlags {
	return enrollFlags{
		enabled:        fs.Bool("enroll", false, "enroll this runner host on Plane 2 and print the registration JSON"),
		capabilities:   fs.String("capabilities", "", "comma-separated runner capabilities advertised during --enroll (env: CHEF_RUNNER_CAPABILITIES)"),
		idempotencyKey: fs.String("idempotency-key", "", "optional replay-safe Idempotency-Key for --enroll, generated and printed to stderr when omitted (env: CHEF_RUNNER_IDEMPOTENCY_KEY)"),
		wait:           fs.Bool("wait", false, "with --enroll, poll enrollment status until approved or rejected (env: CHEF_RUNNER_WAIT)"),
		pollInterval:   fs.Duration("poll-interval", 0, "polling interval for --enroll --wait, required with --wait (env: CHEF_RUNNER_POLL_INTERVAL)"),
		waitTimeout:    fs.Duration("wait-timeout", 0, "maximum wait duration for --enroll --wait, required with --wait (env: CHEF_RUNNER_WAIT_TIMEOUT)"),
		requestTimeout: fs.Duration("request-timeout", 0, "explicit per-request timeout for --enroll Plane 2 HTTP calls (env: CHEF_RUNNER_REQUEST_TIMEOUT)"),
		writeEnvFile:   fs.String("write-env-file", "", "with --enroll --wait, write a mode 0640 runner env file populated with endpoints, capacity, and bound system_id after approval (env: CHEF_RUNNER_WRITE_ENV_FILE)"),
	}
}

type enrollCLIInput struct {
	endpoints        []string
	tokenFile        string
	oauth            oauthCLIInput
	capabilities     []string
	capacity         runtime.Capacity
	maxResponseBytes int64
	requestTimeout   time.Duration
	idempotencyKey   string
	explicitKey      bool
	wait             bool
	pollInterval     time.Duration
	waitTimeout      time.Duration
	writeEnvFile     string
	envFileSpec      runtime.EnrollEnvFileSpec
}

func validateEnrollOnlyFlags(fs *flag.FlagSet, enrollMode bool) error {
	if enrollMode {
		return nil
	}
	var badFlag string
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "capabilities", "idempotency-key", "wait", "poll-interval", "wait-timeout", "request-timeout", "write-env-file":
			if badFlag == "" {
				badFlag = "--" + f.Name
			}
		}
	})
	if badFlag != "" {
		return fmt.Errorf("%s requires --enroll", badFlag)
	}
	return nil
}

func loadEnrollCLIInput(envState runtime.RunnerEnvState, flags runnerFlags, oauth oauthCLIInput) (enrollCLIInput, error) {
	ef := flags.enroll
	in := enrollCLIInput{
		endpoints:        endpointsFromCSV(*flags.node.endpoints),
		tokenFile:        *flags.node.tokenFile,
		oauth:            oauth,
		capabilities:     csvValues(*ef.capabilities),
		capacity:         runtime.Capacity{CPUMillis: *flags.capacity.cpuMillis, MemoryBytes: *flags.capacity.memoryBytes, DiskBytes: *flags.capacity.diskBytes},
		maxResponseBytes: *flags.timers.nodeResponseBytes,
		requestTimeout:   *ef.requestTimeout,
		idempotencyKey:   *ef.idempotencyKey,
		explicitKey:      envState.IsProvided("idempotency-key"),
		wait:             *ef.wait,
		pollInterval:     *ef.pollInterval,
		waitTimeout:      *ef.waitTimeout,
		writeEnvFile:     *ef.writeEnvFile,
		envFileSpec: (runtime.EnrollEnvFileSpec{
			AvailableSlots: *flags.capacity.availableSlots, TimersFile: *flags.timers.timersFile, TokenFile: *flags.node.tokenFile,
			OAuthTokenURL: oauth.tokenURL, OAuthClientID: oauth.clientID, OAuthMethod: oauth.authMethod,
			OAuthPrivateKey: oauth.privateKeyFile, OAuthPrivateKeyID: oauth.privateKeyID, OAuthDPoPKey: oauth.dpopKeyFile,
			OAuthSecretFile: oauth.clientSecretFile, OAuthResource: oauth.resource, OAuthScope: oauth.scope,
			WorkspaceRoot: *flags.derivation.workspaceRoot, GitBaseURL: *flags.derivation.gitBaseURL,
			RepoMaterializeMS: *flags.derivation.repoMaterializeMS, ToolchainProbeMS: *flags.derivation.toolchainProbeMS, ExecEnvAllow: *flags.derivation.execEnvAllow,
		}).WithEnvOAuthFallback(),
	}
	if strings.TrimSpace(in.envFileSpec.OAuthTokenURL) == "" && strings.TrimSpace(in.envFileSpec.TokenFile) == "" {
		in.envFileSpec.AuthToken = strings.TrimSpace(os.Getenv(auth.EnvAuthToken))
	}
	if err := runtime.FillProbedCapacity(&in.capacity, envState.IsProvided("cpu-millis"), envState.IsProvided("memory-bytes"), envState.IsProvided("disk-bytes"), in.envFileSpec.WorkspaceRoot); err != nil {
		return enrollCLIInput{}, err
	}
	if err := validateEnrollCLIInput(in); err != nil {
		return enrollCLIInput{}, err
	}
	return in, nil
}

func validateEnrollCLIInput(in enrollCLIInput) error {
	hasOAuthURL := strings.TrimSpace(in.oauth.tokenURL) != "" || strings.TrimSpace(os.Getenv(auth.EnvAuthTokenURL)) != ""
	hasEnvToken := strings.TrimSpace(os.Getenv(auth.EnvAuthToken)) != ""
	if len(in.endpoints) == 0 || (in.tokenFile == "" && !hasOAuthURL && !hasEnvToken) {
		return fmt.Errorf("--node-endpoints and one of --token-file, %s, or --oauth-token-url/%s are required", auth.EnvAuthToken, auth.EnvAuthTokenURL)
	}
	if len(in.capabilities) == 0 {
		return errors.New("--capabilities requires at least one capability")
	}
	if in.capacity.CPUMillis < 1 || in.capacity.MemoryBytes < 1 {
		return errors.New("--cpu-millis and --memory-bytes must be positive")
	}
	if in.capacity.DiskBytes < 0 {
		return errors.New("--disk-bytes must be non-negative")
	}
	if in.requestTimeout <= 0 {
		return errors.New("--request-timeout must be positive")
	}
	if in.maxResponseBytes < 1 {
		return errors.New("--node-max-response-bytes must be >= 1")
	}
	if in.explicitKey && strings.TrimSpace(in.idempotencyKey) == "" {
		return errors.New("--idempotency-key must not be empty")
	}
	if err := runtime.ValidateEnvFilePath(in.writeEnvFile); err != nil {
		return err
	}
	return validateEnrollWaitFlags(in)
}

func validateEnrollWaitFlags(in enrollCLIInput) error {
	if !in.wait {
		if in.pollInterval != 0 || in.waitTimeout != 0 {
			return errors.New("--poll-interval and --wait-timeout require --wait")
		}
		if in.writeEnvFile != "" {
			return errors.New("--write-env-file requires --wait")
		}
		return nil
	}
	if in.pollInterval <= 0 || in.waitTimeout <= 0 {
		return errors.New("--wait requires positive --poll-interval and --wait-timeout")
	}
	return nil
}

func buildEnrollTokenSource(in enrollCLIInput) (auth.TokenSource, error) {
	return auth.NewTokenSourceFromEnv(auth.TokenSourceEnvOptions{
		TokenURL: in.oauth.tokenURL, ClientID: in.oauth.clientID, ClientSecretFile: in.oauth.clientSecretFile,
		PrivateKeyFile: in.oauth.privateKeyFile, PrivateKeyID: in.oauth.privateKeyID, DPoPKeyFile: in.oauth.dpopKeyFile,
		AuthMethod: in.oauth.authMethod, Resource: in.oauth.resource, Scope: in.oauth.scope,
		StaticTokenFile: in.tokenFile, RequireToken: true, Component: "runner", Version: version, Timeout: in.requestTimeout,
	})
}

func runEnrollAction(envState runtime.RunnerEnvState, stdout, stderr io.Writer, flags runnerFlags, oauth oauthCLIInput) int {
	in, err := loadEnrollCLIInput(envState, flags, oauth)
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		return 2
	}
	tokens, err := buildEnrollTokenSource(in)
	if err != nil {
		report(stderr, "chef-runner: token source: %v\n", err)
		return 2
	}
	client, err := runtime.NewEnrollmentClient(runtime.EnrollmentClientConfig{
		Endpoints: in.endpoints, TokenSource: tokens, Version: version,
		MaxResponseBytes: in.maxResponseBytes, RequestTimeout: in.requestTimeout,
	})
	if err != nil {
		report(stderr, "chef-runner: enrollment client: %v\n", err)
		return 2
	}
	key, err := resolveEnrollIdempotencyKey(in, stderr)
	if err != nil {
		report(stderr, "chef-runner: idempotency key: %v\n", err)
		return 1
	}
	reg, err := client.Enroll(context.Background(), runtime.EnrollmentRequest{
		Capabilities: in.capabilities,
		Resources:    in.capacity,
	}, key)
	if err != nil {
		report(stderr, "chef-runner: enroll: %v\n", err)
		return 1
	}
	if !in.wait {
		return encodeRegistration(stdout, stderr, reg, 0)
	}
	return waitForEnrollmentDecision(context.Background(), client, in, reg, stdout, stderr)
}

func resolveEnrollIdempotencyKey(in enrollCLIInput, stderr io.Writer) (string, error) {
	if in.explicitKey {
		return in.idempotencyKey, nil
	}
	key, err := runtime.NewEnrollmentIdempotencyKey()
	if err != nil {
		return "", err
	}
	report(stderr, "chef-runner: enrollment idempotency-key: %s\n", key)
	return key, nil
}

func waitForEnrollmentDecision(ctx context.Context, client *runtime.EnrollmentClient, in enrollCLIInput, initial runtime.Registration,
	stdout, stderr io.Writer) int {
	if code, done := finalizeEnrollmentStatus(in, initial, stdout, stderr); done {
		return code
	}
	waitCtx, cancel := context.WithTimeout(ctx, in.waitTimeout)
	defer cancel()

	ticker := time.NewTicker(in.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-waitCtx.Done():
			report(stderr, "chef-runner: enroll wait timed out waiting for approval of %s: %v\n", initial.ID, waitCtx.Err())
			return 1
		case <-ticker.C:
			current, err := client.GetEnrollment(waitCtx, initial.ID)
			if err != nil {
				if errors.Is(waitCtx.Err(), context.DeadlineExceeded) {
					report(stderr, "chef-runner: enroll wait timed out waiting for approval of %s: %v\n", initial.ID, waitCtx.Err())
					return 1
				}
				report(stderr, "chef-runner: poll enrollment %s: %v\n", initial.ID, err)
				return 1
			}
			if code, done := finalizeEnrollmentStatus(in, current, stdout, stderr); done {
				return code
			}
		}
	}
}

func finalizeEnrollmentStatus(in enrollCLIInput, reg runtime.Registration, stdout, stderr io.Writer) (int, bool) {
	switch domain.RegistrationStatus(reg.Status) {
	case domain.RegistrationApproved:
		if reg.SystemID == nil || strings.TrimSpace(*reg.SystemID) == "" {
			report(stderr, "chef-runner: enrollment %s approved without bound system_id\n", reg.ID)
			return 1, true
		}
		if in.writeEnvFile != "" {
			spec := in.envFileSpec
			spec.Endpoints, spec.SystemID, spec.Capacity = in.endpoints, strings.TrimSpace(*reg.SystemID), in.capacity
			if err := runtime.WriteEnrollEnvFile(in.writeEnvFile, spec); err != nil {
				report(stderr, "chef-runner: write env file: %v\n", err)
				return 1, true
			}
			report(stderr, "chef-runner: wrote runner env file: %s (mode 0640)\n", in.writeEnvFile)
		}
		return encodeRegistration(stdout, stderr, reg, 0), true
	case domain.RegistrationRejected:
		report(stderr, "chef-runner: enrollment %s rejected\n", reg.ID)
		return encodeRegistration(stdout, stderr, reg, 1), true
	default:
		return 0, false
	}
}

func encodeRegistration(stdout, stderr io.Writer, reg runtime.Registration, exitCode int) int {
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(reg); err != nil {
		report(stderr, "chef-runner: encode registration: %v\n", err)
		return 1
	}
	return exitCode
}
