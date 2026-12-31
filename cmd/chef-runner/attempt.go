package main

import (
	"cmp"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

type runnerClock struct{}

func (runnerClock) Now() time.Time { return clock.NowUTC() }

type derivationCLIInput struct {
	enabled                              bool
	workspaceRoot, gitBaseURL, gitCAFile string
	gitMirrorRoot                        string
	execEnvAllow                         string
	repoMaterializeMS                    int64
	toolchainProbeMS                     int64
	sandboxIsolation                     string
	cgroupRoot                           string
	sandboxPidsMax                       int64
	sandboxNetworkIsolated               bool
	sandboxToolchainRoots                string
	localCacheRoot                       string
	localCacheQuotaBytes                 int64
}

type attemptCLIInput struct {
	policy                                            runtime.RuntimePolicy
	attemptID, endpointsRaw, systemID, tokenFile      string
	psiRoot                                           string
	oauth                                             oauthCLIInput
	cpuMillis, memoryBytes, diskBytes, availableSlots int64
	command                                           []string
	derivation                                        derivationCLIInput
	artifacts                                         artifactCLIInput
}

func endpointsFromCSV(raw string) []string {
	endpoints := make([]string, 0)
	for endpoint := range strings.SplitSeq(raw, ",") {
		endpoint = strings.TrimSpace(endpoint)
		if endpoint != "" {
			endpoints = append(endpoints, endpoint)
		}
	}
	return endpoints
}

func runnerTokenRequestTimeout(policy runtime.RuntimePolicy) time.Duration {
	hb := time.Duration(policy.HeartbeatIntervalMs) * time.Millisecond
	lease := time.Duration(policy.RunningLeaseTTLMs) * time.Millisecond
	if hb > 0 && (lease <= 0 || hb < lease) {
		return hb
	}
	if lease > 1 {
		return lease / 2
	}
	return 0
}

func buildRunnerTokenSource(in attemptCLIInput) (auth.TokenSource, error) {
	return auth.NewTokenSourceFromEnv(auth.TokenSourceEnvOptions{
		TokenURL:         in.oauth.tokenURL,
		ClientID:         in.oauth.clientID,
		ClientSecretFile: in.oauth.clientSecretFile,
		PrivateKeyFile:   in.oauth.privateKeyFile,
		PrivateKeyID:     in.oauth.privateKeyID,
		DPoPKeyFile:      in.oauth.dpopKeyFile,
		AuthMethod:       in.oauth.authMethod,
		Resource:         in.oauth.resource,
		Scope:            in.oauth.scope,
		StaticTokenFile:  in.tokenFile,
		RequireToken:     true,
		Component:        "runner",
		Version:          version,
		Timeout:          runnerTokenRequestTimeout(in.policy),
	})
}

func buildNodeClient(in attemptCLIInput, tokens auth.TokenSource) (*runtime.NodeClient, error) {
	endpoints := endpointsFromCSV(in.endpointsRaw)
	client, err := runtime.NewNodeClient(runtime.NodeClientConfig{
		Endpoints:              endpoints,
		SystemID:               in.systemID,
		TokenSource:            tokens,
		Version:                version,
		MaxResponseBytes:       in.policy.NodeMaxResponseBytes,
		MaxArtifactUploadBytes: in.artifacts.config().MaxFileBytes,
		RequestTimeout:         nodeClientRequestTimeout(in.policy, len(endpoints)),
	})
	if err != nil {
		return nil, fmt.Errorf("node client: %w", err)
	}
	return client, nil
}

func buildRunnerConfig(client *runtime.NodeClient, in attemptCLIInput) (runtime.RunnerConfig, error) {
	runnerConfig := runtime.RunnerConfig{
		Policy:         in.policy,
		Capacity:       runtime.Capacity{CPUMillis: in.cpuMillis, MemoryBytes: in.memoryBytes, DiskBytes: in.diskBytes},
		AvailableSlots: in.availableSlots,
		Command:        in.command,
		Artifacts:      in.artifacts.config(),
		PSI:            runtime.NewPSIReader(in.psiRoot),
		Clock:          runnerClock{},
	}
	if in.derivation.enabled {
		prepare, err := jobImpactPrepareFromAttemptCLI(client, in)
		if err != nil {
			return runtime.RunnerConfig{}, err
		}
		runnerConfig.Command = nil
		runnerConfig.Prepare = prepare
	}
	return runnerConfig, nil
}
func buildAttemptRunner(in attemptCLIInput, tokens auth.TokenSource) (*runtime.AttemptRunner, *runtime.NodeClient, error) {
	client, err := buildNodeClient(in, tokens)
	if err != nil {
		return nil, nil, err
	}
	fence, err := runtime.NewSelfFence(in.policy, runnerClock{}, func(runtime.FenceEvent) {})
	if err != nil {
		return nil, nil, fmt.Errorf("self fence: %w", err)
	}
	logbuf, err := runtime.NewLogBuffer(in.policy.OfflineLogBufferBytes)
	if err != nil {
		return nil, nil, fmt.Errorf("log buffer: %w", err)
	}
	runnerConfig, err := buildRunnerConfig(client, in)
	if err != nil {
		return nil, nil, err
	}
	runner, err := runtime.NewAttemptRunner(client, runnerConfig, fence, logbuf)
	if err != nil {
		return nil, nil, fmt.Errorf("runner config: %w", err)
	}
	return runner, client, nil
}

func buildDaemon(in attemptCLIInput, tokens auth.TokenSource, stdout, stderr io.Writer) (*runtime.Daemon, error) {
	client, err := buildNodeClient(in, tokens)
	if err != nil {
		return nil, err
	}
	runnerConfig, err := buildRunnerConfig(client, in)
	if err != nil {
		return nil, err
	}
	daemon, err := runtime.NewDaemon(client, runtime.DaemonConfig{
		Runner: runnerConfig,
		Clock:  runnerClock{},
		Stdout: stdout,
		Stderr: stderr,
	})
	if err != nil {
		return nil, fmt.Errorf("daemon config: %w", err)
	}
	return daemon, nil
}

func runAttemptAction(fs *flag.FlagSet, stdin io.Reader, stdout, stderr io.Writer,
	attemptID, endpointsRaw, systemID, tokenFile, psiRoot string, oauth oauthCLIInput,
	cpuMillis, memoryBytes, diskBytes, availableSlots int64,
	timersJSON, timersFile string,
	hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes int64, discover bool,
	derivation derivationCLIInput, artifacts artifactCLIInput, command []string) int {
	in, err := loadAttemptCLIInput(fs, stdin, attemptID, endpointsRaw, systemID, tokenFile, oauth,
		cpuMillis, memoryBytes, diskBytes, availableSlots, timersJSON, timersFile,
		hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes, derivation, artifacts, command)
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		return 2
	}
	in.psiRoot = psiRoot
	tokens, err := buildRunnerTokenSource(in)
	if err != nil {
		report(stderr, "chef-runner: token source: %v\n", err)
		return 2
	}
	runner, client, err := buildAttemptRunner(in, tokens)
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		return 2
	}
	obs, err := observability.NewRuntimeFromEnv("runner", version, "", stderr)
	if err != nil {
		report(stderr, "chef-runner: observability: %v\n", err)
		return 2
	}
	defer func() { _ = obs.Shutdown(context.Background()) }()
	ctx, stop := oneShotSignalContext(context.Background())
	defer stop()
	var code int
	err = obs.RunTracedWorker(ctx, "runner_attempt", "runner.attempt", func(wCtx context.Context) error {
		if discover {
			conn, err := client.OpenOfferChannel(wCtx)
			if err != nil {
				return fmt.Errorf("discover attempt: %w", err)
			}
			attemptID, err = runtime.WaitOffer(wCtx, conn)
			if err = cmp.Or(err, wCtx.Err()); err != nil {
				_ = conn.CloseNow()
				return fmt.Errorf("discover attempt: %w", err)
			}
			runtime.CloseWebSocketBounded(wCtx, conn, "attempt discovered")
			if wCtx.Err() != nil {
				return fmt.Errorf("discover attempt: %w", wCtx.Err())
			}
		}
		observability.AddBreadcrumb(wCtx, "runner", "attempt execution started", map[string]any{"attempt_id": attemptID})
		var runErr error
		code, runErr = runner.Run(wCtx, attemptID)
		return runErr
	})
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		if discover && attemptID == "" {
			return 1
		}
	}
	result := struct {
		AttemptID string `json:"attempt_id"`
		ExitCode  int    `json:"exit_code"`
		OK        bool   `json:"ok"`
	}{AttemptID: attemptID, ExitCode: code, OK: err == nil && code == 0}
	if encErr := json.NewEncoder(stdout).Encode(result); encErr != nil {
		report(stderr, "chef-runner: encode result: %v\n", encErr)
		return 1
	}
	if err != nil {
		return 1
	}
	return code
}

func daemonSignalContexts(parent context.Context) (intakeCtx, attemptCtx context.Context, stop func()) {
	intakeCtx, cancelIntake := context.WithCancel(parent)
	attemptCtx, cancelAttempt := context.WithCancel(parent)
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer signal.Stop(sigCh)
		select {
		case <-parent.Done():
			cancelIntake()
			cancelAttempt()
			return
		case <-attemptCtx.Done():
			cancelIntake()
			return
		case <-sigCh:
			cancelIntake()
		}
		select {
		case <-parent.Done():
			cancelAttempt()
		case <-attemptCtx.Done():
		case <-sigCh:
			cancelAttempt()
		}
	}()
	return intakeCtx, attemptCtx, func() {
		signal.Stop(sigCh)
		cancelIntake()
		cancelAttempt()
		<-done
	}
}

func runDaemonAction(fs *flag.FlagSet, stdin io.Reader, stdout, stderr io.Writer,
	endpointsRaw, systemID, tokenFile, psiRoot string, oauth oauthCLIInput,
	cpuMillis, memoryBytes, diskBytes, availableSlots int64,
	timersJSON, timersFile string,
	hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes int64,
	derivation derivationCLIInput, artifacts artifactCLIInput, command []string) int {

	in, err := loadAttemptCLIInput(fs, stdin, "", endpointsRaw, systemID, tokenFile, oauth,
		cpuMillis, memoryBytes, diskBytes, availableSlots, timersJSON, timersFile,
		hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes, derivation, artifacts, command)
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		return 2
	}
	in.psiRoot = psiRoot
	tokens, err := buildRunnerTokenSource(in)
	if err != nil {
		report(stderr, "chef-runner: token source: %v\n", err)
		return 2
	}
	daemon, err := buildDaemon(in, tokens, stdout, stderr)
	if err != nil {
		report(stderr, "chef-runner: %v\n", err)
		return 2
	}
	obs, err := observability.NewRuntimeFromEnv("runner", version, "", stderr)
	if err != nil {
		report(stderr, "chef-runner: observability: %v\n", err)
		return 2
	}
	defer func() { _ = obs.Shutdown(context.Background()) }()
	intakeCtx, attemptCtx, stop := daemonSignalContexts(context.Background())
	defer stop()
	if err := obs.RunTracedWorker(intakeCtx, "runner_daemon", "runner.daemon", func(wCtx context.Context) error {
		observability.AddBreadcrumb(wCtx, "runner", "daemon loop started", map[string]any{"system_id": in.systemID})
		return daemon.Run(wCtx, attemptCtx)
	}); err != nil {
		report(stderr, "chef-runner: daemon exited: %v\n", err)
		return 1
	}
	return 0
}
