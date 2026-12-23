package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
)

const maxConsecutiveEnrollPollErrors = 5

type oauthCLIInput struct {
	tokenURL         string
	clientID         string
	clientSecretFile string
	privateKeyFile   string
	privateKeyID     string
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
}

func registerEnrollFlags(fs *flag.FlagSet) enrollFlags {
	return enrollFlags{
		enabled:        fs.Bool("enroll", false, "enroll this runner host on Plane 2 and print the registration JSON"),
		capabilities:   fs.String("capabilities", "", "comma-separated runner capabilities advertised during --enroll"),
		idempotencyKey: fs.String("idempotency-key", "", "optional replay-safe Idempotency-Key for --enroll (generated and printed to stderr when omitted)"),
		wait:           fs.Bool("wait", false, "with --enroll, poll enrollment status until approved or rejected"),
		pollInterval:   fs.Duration("poll-interval", 0, "polling interval for --enroll --wait (required with --wait)"),
		waitTimeout:    fs.Duration("wait-timeout", 0, "maximum wait duration for --enroll --wait (required with --wait)"),
		requestTimeout: fs.Duration("request-timeout", 0, "explicit per-request timeout for --enroll Plane 2 HTTP calls (required with --enroll)"),
	}
}

type enrollCLIInput struct {
	endpoints        []string
	tokenFile        string
	oauth            oauthCLIInput
	capabilities     []string
	cpuMillis        int64
	memoryBytes      int64
	diskBytes        int64
	maxResponseBytes int64
	requestTimeout   time.Duration
	idempotencyKey   string
	explicitKey      bool
	wait             bool
	pollInterval     time.Duration
	waitTimeout      time.Duration
}

func validateEnrollOnlyFlags(fs *flag.FlagSet, enrollMode bool) error {
	if enrollMode {
		return nil
	}
	var badFlag string
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "capabilities", "idempotency-key", "wait", "poll-interval", "wait-timeout", "request-timeout":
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

func loadEnrollCLIInput(fs *flag.FlagSet, endpointsRaw, tokenFile string, oauth oauthCLIInput,
	cpuMillis, memoryBytes, diskBytes, nodeResponseBytes int64, ef enrollFlags) (enrollCLIInput, error) {
	in := enrollCLIInput{
		endpoints:        endpointsFromCSV(endpointsRaw),
		tokenFile:        tokenFile,
		oauth:            oauth,
		capabilities:     csvValues(*ef.capabilities),
		cpuMillis:        cpuMillis,
		memoryBytes:      memoryBytes,
		diskBytes:        diskBytes,
		maxResponseBytes: nodeResponseBytes,
		requestTimeout:   *ef.requestTimeout,
		idempotencyKey:   *ef.idempotencyKey,
		wait:             *ef.wait,
		pollInterval:     *ef.pollInterval,
		waitTimeout:      *ef.waitTimeout,
	}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "idempotency-key" {
			in.explicitKey = true
		}
	})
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
	if in.cpuMillis < 1 || in.memoryBytes < 1 {
		return errors.New("--cpu-millis and --memory-bytes must be positive")
	}
	if in.diskBytes < 0 {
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
	return validateEnrollWaitFlags(in)
}

func validateEnrollWaitFlags(in enrollCLIInput) error {
	if !in.wait {
		if in.pollInterval != 0 || in.waitTimeout != 0 {
			return errors.New("--poll-interval and --wait-timeout require --wait")
		}
		return nil
	}
	if in.pollInterval <= 0 || in.waitTimeout <= 0 {
		return errors.New("--wait requires positive --poll-interval and --wait-timeout")
	}
	if in.pollInterval > in.waitTimeout {
		return errors.New("--poll-interval must not exceed --wait-timeout")
	}
	return nil
}

func buildEnrollTokenSource(in enrollCLIInput) (auth.TokenSource, error) {
	return auth.NewTokenSourceFromEnv(auth.TokenSourceEnvOptions{
		TokenURL:         in.oauth.tokenURL,
		ClientID:         in.oauth.clientID,
		ClientSecretFile: in.oauth.clientSecretFile,
		PrivateKeyFile:   in.oauth.privateKeyFile,
		PrivateKeyID:     in.oauth.privateKeyID,
		AuthMethod:       in.oauth.authMethod,
		Resource:         in.oauth.resource,
		Scope:            in.oauth.scope,
		StaticTokenFile:  in.tokenFile,
		RequireToken:     true,
		Component:        "runner",
		Version:          version,
		Timeout:          in.requestTimeout,
	})
}

func runEnrollAction(fs *flag.FlagSet, stdout, stderr io.Writer,
	endpointsRaw, tokenFile string, oauth oauthCLIInput,
	cpuMillis, memoryBytes, diskBytes, nodeResponseBytes int64, ef enrollFlags) int {
	in, err := loadEnrollCLIInput(fs, endpointsRaw, tokenFile, oauth, cpuMillis, memoryBytes, diskBytes, nodeResponseBytes, ef)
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
		Endpoints:        in.endpoints,
		TokenSource:      tokens,
		Version:          version,
		MaxResponseBytes: in.maxResponseBytes,
		RequestTimeout:   in.requestTimeout,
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
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	reg, err := client.Enroll(ctx, runtime.EnrollmentRequest{
		Capabilities: in.capabilities,
		Resources: runtime.Capacity{
			CPUMillis:   in.cpuMillis,
			MemoryBytes: in.memoryBytes,
			DiskBytes:   in.diskBytes,
		},
	}, key)
	if err != nil {
		report(stderr, "chef-runner: enroll: %v\n", err)
		return 1
	}
	if !in.wait {
		return encodeRegistration(stdout, stderr, reg, 0)
	}
	return waitForEnrollmentDecision(ctx, client, reg, key, in.pollInterval, in.waitTimeout, stdout, stderr)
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

func waitForEnrollmentDecision(ctx context.Context, client *runtime.EnrollmentClient, initial runtime.Registration,
	idempotencyKey string, pollInterval, waitTimeout time.Duration, stdout, stderr io.Writer) int {
	if code, done := finalizeEnrollmentStatus(initial, stdout, stderr); done {
		return code
	}
	report(stderr, "chef-runner: enrollment %s pending; waiting for approval (poll=%s timeout=%s)\n",
		initial.ID, pollInterval, waitTimeout)

	waitCtx, cancel := context.WithTimeout(ctx, waitTimeout)
	defer cancel()

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	lastKnown := initial
	consecutiveErrors := 0

	for {
		select {
		case <-waitCtx.Done():
			reportEnrollWaitDone(ctx, waitCtx, lastKnown.ID, idempotencyKey, stderr)
			return encodeRegistration(stdout, stderr, lastKnown, 1)
		case <-ticker.C:
			current, err := client.GetEnrollment(waitCtx, initial.ID)
			if err != nil {
				if waitCtx.Err() != nil {
					reportEnrollWaitDone(ctx, waitCtx, lastKnown.ID, idempotencyKey, stderr)
					return encodeRegistration(stdout, stderr, lastKnown, 1)
				}
				if code, done := handleEnrollPollError(waitCtx, err, &consecutiveErrors, lastKnown, idempotencyKey, stdout, stderr); done {
					return code
				}
				continue
			}
			consecutiveErrors = 0
			lastKnown = current
			if code, done := finalizeEnrollmentStatus(current, stdout, stderr); done {
				return code
			}
		}
	}
}

func reportEnrollWaitDone(parentCtx, waitCtx context.Context, regID, idempotencyKey string, stderr io.Writer) {
	if parentCtx.Err() != nil {
		report(stderr, "chef-runner: enroll wait interrupted for %s: %v (replay with --idempotency-key %s)\n",
			regID, parentCtx.Err(), idempotencyKey)
		return
	}
	report(stderr, "chef-runner: enroll wait timed out waiting for approval of %s: %v (replay with --idempotency-key %s)\n",
		regID, waitCtx.Err(), idempotencyKey)
}

func handleEnrollPollError(waitCtx context.Context, err error, consecutiveErrors *int,
	lastKnown runtime.Registration, idempotencyKey string, stdout, stderr io.Writer) (int, bool) {
	if !isTransientEnrollPollError(waitCtx, err) {
		report(stderr, "chef-runner: poll enrollment %s failed: %v (replay with --idempotency-key %s)\n",
			lastKnown.ID, err, idempotencyKey)
		return encodeRegistration(stdout, stderr, lastKnown, 1), true
	}
	*consecutiveErrors++
	if *consecutiveErrors >= maxConsecutiveEnrollPollErrors {
		report(stderr, "chef-runner: poll enrollment %s failed after %d consecutive transient errors: %v (replay with --idempotency-key %s)\n",
			lastKnown.ID, *consecutiveErrors, err, idempotencyKey)
		return encodeRegistration(stdout, stderr, lastKnown, 1), true
	}
	report(stderr, "chef-runner: transient poll error for %s (%d/%d), retrying: %v\n",
		lastKnown.ID, *consecutiveErrors, maxConsecutiveEnrollPollErrors, err)
	return 0, false
}

func isTransientEnrollPollError(waitCtx context.Context, err error) bool {
	if err == nil || waitCtx.Err() != nil {
		return false
	}
	var apiErr *runtime.APIError
	if errors.As(err, &apiErr) {
		return apiErr.Status == http.StatusTooManyRequests ||
			(apiErr.Status >= http.StatusInternalServerError && apiErr.Status <= 599)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func finalizeEnrollmentStatus(reg runtime.Registration, stdout, stderr io.Writer) (int, bool) {
	switch domain.RegistrationStatus(reg.Status) {
	case domain.RegistrationApproved:
		if reg.SystemID == nil || strings.TrimSpace(*reg.SystemID) == "" {
			report(stderr, "chef-runner: enrollment %s approved without bound system_id\n", reg.ID)
			return 1, true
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
