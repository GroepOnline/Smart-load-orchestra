package runnerapp

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime"
	"github.com/GroepOnline/Smart-load-orchestra/pkg/auth"
)

func loadAttemptCLIInput(fs *flag.FlagSet, stdin io.Reader,
	attemptID, endpointsRaw, systemID, tokenFile string, oauth oauthCLIInput,
	cpuMillis, memoryBytes, diskBytes, availableSlots int64,
	timersJSON, timersFile string,
	hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes int64,
	derivation derivationCLIInput, artifacts artifactCLIInput, command []string) (attemptCLIInput, error) {
	in := attemptCLIInput{
		attemptID:      attemptID,
		endpointsRaw:   endpointsRaw,
		systemID:       systemID,
		tokenFile:      tokenFile,
		oauth:          oauth,
		cpuMillis:      cpuMillis,
		memoryBytes:    memoryBytes,
		diskBytes:      diskBytes,
		availableSlots: availableSlots,
		command:        command,
		derivation:     derivation,
		artifacts:      artifacts,
	}

	var violations []string
	violations = append(violations, validateExecutionInput(derivation.enabled, command)...)

	policy, timerViolations := validateTimersInput(fs, stdin, timersJSON, timersFile,
		hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes)
	in.policy = policy
	violations = append(violations, timerViolations...)

	violations = append(violations, validateControlPlaneInput(endpointsRaw, systemID, tokenFile, oauth)...)
	violations = append(violations, validateCapacityInput(cpuMillis, memoryBytes, diskBytes, availableSlots)...)
	violations = append(violations, validateDerivationViolations(derivation)...)
	if err := validateArtifactInputForMode(artifacts, derivation.enabled); err != nil {
		violations = append(violations, err.Error())
	}

	if len(violations) > 0 {
		return in, formatStartupViolations(violations)
	}
	return in, nil
}

func formatStartupViolations(violations []string) error {
	if len(violations) == 1 {
		return errors.New(violations[0])
	}
	var b strings.Builder
	b.WriteString("invalid startup configuration:")
	for _, v := range violations {
		b.WriteString("\n  - ")
		b.WriteString(v)
	}
	return errors.New(b.String())
}

func validateExecutionInput(deriveJobCommand bool, command []string) []string {
	switch {
	case !deriveJobCommand && len(command) == 0:
		return []string{"execution command is required after flags (or pass --derive-job-command)"}
	case deriveJobCommand && len(command) != 0:
		return []string{"positional execution command is mutually exclusive with --derive-job-command"}
	default:
		return nil
	}
}

func validateTimersInput(fs *flag.FlagSet, stdin io.Reader, timersJSON, timersFile string,
	hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes int64) (runtime.RuntimePolicy, []string) {
	policy, _, err := loadTimersPolicy(fs, stdin, timersJSON, timersFile,
		hbMS, acceptMS, runningMS, reaperMS, failoverMS, marginMS, outputDrainMS, bufferBytes, nodeResponseBytes)
	if err != nil {
		return policy, []string{err.Error()}
	}
	if err := policy.Validate(); err != nil {
		var pe *runtime.PolicyError
		if errors.As(err, &pe) && len(pe.Violations) > 0 {
			return policy, pe.Violations
		}
		return policy, []string{err.Error()}
	}
	return policy, nil
}

func validateControlPlaneInput(endpointsRaw, systemID, tokenFile string, oauth oauthCLIInput) []string {
	var violations []string
	if len(endpointsFromCSV(endpointsRaw)) == 0 {
		violations = append(violations, "--node-endpoints is required")
	}
	if strings.TrimSpace(systemID) == "" {
		violations = append(violations, "--system-id is required")
	}
	hasOAuthURL := strings.TrimSpace(oauth.tokenURL) != "" || strings.TrimSpace(os.Getenv(auth.EnvAuthTokenURL)) != ""
	hasEnvToken := strings.TrimSpace(os.Getenv(auth.EnvAuthToken)) != ""
	if tokenFile == "" && !hasOAuthURL && !hasEnvToken {
		violations = append(violations, fmt.Sprintf("one of --token-file, %s, or --oauth-token-url/%s is required", auth.EnvAuthToken, auth.EnvAuthTokenURL))
	}
	return violations
}

func validateCapacityInput(cpuMillis, memoryBytes, diskBytes, availableSlots int64) []string {
	var violations []string
	if cpuMillis < 1 {
		violations = append(violations, fmt.Sprintf("--cpu-millis must be >= 1 (got %d)", cpuMillis))
	}
	if memoryBytes < 1 {
		violations = append(violations, fmt.Sprintf("--memory-bytes must be >= 1 (got %d)", memoryBytes))
	}
	if diskBytes < 0 {
		violations = append(violations, fmt.Sprintf("--disk-bytes must be >= 0 (got %d)", diskBytes))
	}
	if availableSlots < 0 {
		violations = append(violations, fmt.Sprintf("--available-slots must be >= 0 (got %d)", availableSlots))
	}
	return violations
}

func validateDerivationViolations(in derivationCLIInput) []string {
	if err := validateDerivationMode(in); err != nil {
		return []string{err.Error()}
	}
	if !in.enabled {
		return nil
	}
	var violations []string
	if err := validateDerivationRequiredFlags(in); err != nil {
		violations = append(violations, err.Error())
	}
	if in.repoMaterializeMS < 0 || (in.repoMaterializeMS > 0 && !validDurationMillis(in.repoMaterializeMS)) {
		violations = append(violations, "--repo-materialize-timeout-ms must be positive")
	}
	if in.toolchainProbeMS < 0 || (in.toolchainProbeMS > 0 && !validDurationMillis(in.toolchainProbeMS)) {
		violations = append(violations, "--toolchain-probe-timeout-ms must be positive")
	}
	if d := strings.TrimSpace(in.secretDelivery); d != "" && d != "file" && d != "env" {
		violations = append(violations, fmt.Sprintf("--secret-delivery must be \"file\" or \"env\" (got %q)", in.secretDelivery))
	}
	return violations
}

func (in derivationCLIInput) hasMobyFlags() bool {
	return in.mobySocket != "" || in.mobyTrustedRootFile != "" || in.mobyAttestationDir != "" ||
		in.mobySeccompFile != "" || in.mobyExpectedIssuer != "" || in.mobyExpectedRepo != "" ||
		in.mobyExpectedWorkflow != "" || in.mobyMaxCachedImages != 0
}

func (in derivationCLIInput) hasSandboxOrCacheFlags() bool {
	return in.gitMirrorRoot != "" || in.sandboxIsolation != "" || in.cgroupRoot != "" ||
		in.sandboxPidsMax != 0 || in.sandboxNetworkIsolated || in.sandboxToolchainRoots != "" ||
		in.localCacheRoot != "" || in.localCacheQuotaBytes != 0 || in.secretDelivery != "" ||
		in.secretTmpfsRoot != "" || in.hasMobyFlags()
}

func validateDerivationMode(in derivationCLIInput) error {
	configured := in.workspaceRoot != "" || in.gitBaseURL != "" || in.gitCAFile != "" ||
		in.execEnvAllow != "" || in.repoMaterializeMS != 0 || in.toolchainProbeMS != 0 ||
		in.hasSandboxOrCacheFlags()
	if !in.enabled && configured {
		return fmt.Errorf("job derivation flags require --derive-job-command")
	}
	return nil
}

func validateDerivationRequiredFlags(in derivationCLIInput) error {
	if in.workspaceRoot == "" || in.gitBaseURL == "" || in.execEnvAllow == "" || in.repoMaterializeMS == 0 || in.toolchainProbeMS == 0 {
		return fmt.Errorf("--workspace-root, --git-base-url, --exec-env-allow, --repo-materialize-timeout-ms and --toolchain-probe-timeout-ms are required with --derive-job-command")
	}
	return nil
}

func validDurationMillis(ms int64) bool {
	return time.Duration(ms)*time.Millisecond/time.Millisecond == time.Duration(ms)
}

func policyLimitValue(data []byte, name, unit string) int64 {
	var doc struct {
		Limits []struct {
			Name  string `json:"name"`
			Value int64  `json:"value"`
			Unit  string `json:"unit"`
		} `json:"limits"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return 0
	}
	for _, limit := range doc.Limits {
		if limit.Name == name && limit.Unit == unit {
			return limit.Value
		}
	}
	return 0
}

func decodeTimersPolicy(data []byte) (runtime.RuntimePolicy, error) {
	var policy runtime.RuntimePolicy
	if err := json.Unmarshal(data, &policy); err != nil {
		return policy, err
	}
	for _, fallback := range []struct {
		dst        *int64
		name, unit string
	}{
		{&policy.OutputDrainTimeoutMs, "command_output_drain", "milliseconds"},
		{&policy.ArtifactUploadTimeoutMs, "artifact_upload_timeout", "milliseconds"},
		{&policy.NodeMaxResponseBytes, "node_response_body", "bytes"},
	} {
		if *fallback.dst == 0 {
			*fallback.dst = policyLimitValue(data, fallback.name, fallback.unit)
		}
	}
	return policy, nil
}
