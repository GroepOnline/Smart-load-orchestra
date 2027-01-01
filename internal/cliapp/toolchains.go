package cliapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func parseToolchainSelection(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	seen := map[string]bool{}
	selection := make([]string, 0, len(parts))
	for _, part := range parts {
		toolchain := strings.TrimSpace(part)
		switch toolchain {
		case domain.ToolchainNode, domain.ToolchainPython, domain.ToolchainRust, domain.ToolchainGo, domain.ToolchainUV:
			if seen[toolchain] {
				return nil, fmt.Errorf("duplicate toolchain %q", toolchain)
			}
			seen[toolchain] = true
			selection = append(selection, toolchain)
		default:
			return nil, fmt.Errorf("unsupported toolchain %q: want node, python, rust, go and/or uv", part)
		}
	}
	if len(selection) == 0 {
		return nil, errors.New("at least one toolchain is required")
	}
	return selection, nil
}

func parseRustComponentSelection(raw string) ([]string, error) {
	if raw == "" {
		return nil, nil
	}
	if strings.TrimSpace(raw) == "" {
		return nil, errors.New("rust component selection must not be whitespace-only")
	}
	seen := map[string]bool{}
	components := []string{}
	for part := range strings.SplitSeq(raw, ",") {
		component := strings.TrimSpace(part)
		if component != domain.ToolchainComponentClippy && component != domain.ToolchainComponentRustfmt {
			return nil, fmt.Errorf("unsupported rust component %q: want clippy and/or rustfmt", part)
		}
		if seen[component] {
			return nil, fmt.Errorf("duplicate rust component %q", component)
		}
		seen[component] = true
		components = append(components, component)
	}
	return components, nil
}

func exactVersionFromToolchainProbe(toolchain, output string) (string, error) {
	var version string
	switch toolchain {
	case domain.ToolchainNode:
		version = strings.TrimPrefix(output, "v")
		if version == output {
			return "", fmt.Errorf("node probe output %q does not start with v", output)
		}
	case domain.ToolchainPython:
		version = strings.TrimPrefix(output, "Python ")
		if version == output {
			return "", fmt.Errorf("python probe output %q does not have the Python prefix", output)
		}
	case domain.ToolchainRust:
		fields := strings.Fields(output)
		if len(fields) < 2 || fields[0] != "rustc" {
			return "", fmt.Errorf("rust probe output %q does not have the rustc prefix", output)
		}
		version = fields[1]
	case domain.ToolchainGo:
		goVersion, err := exactGoVersionFromProbe(output)
		if err != nil {
			return "", err
		}
		version = goVersion
	case domain.ToolchainUV:
		uvVersion, err := exactUVVersionFromProbe(output)
		if err != nil {
			return "", err
		}
		version = uvVersion
	default:
		return "", fmt.Errorf("unsupported toolchain %q", toolchain)
	}
	// A self-matching spec is valid only for an exact numeric major.minor.patch version.
	if !domain.ToolchainVersionSatisfies(version, version) {
		return "", fmt.Errorf("%s probe output %q is not an exact numeric major.minor.patch version", toolchain, output)
	}
	return version, nil
}

func exactGoVersionFromProbe(output string) (string, error) {
	fields := strings.Fields(output)
	if len(fields) != 4 || fields[0] != "go" || fields[1] != "version" || !strings.HasPrefix(fields[2], "go") || !domain.ValidGoToolchainTarget(fields[3]) {
		return "", fmt.Errorf("go probe output %q does not have the exact go version shape", output)
	}
	return strings.TrimPrefix(fields[2], "go"), nil
}

func exactUVVersionFromProbe(output string) (string, error) {
	rest, ok := strings.CutPrefix(output, "uv ")
	if !ok {
		return "", fmt.Errorf("uv probe output %q does not have the uv prefix", output)
	}
	version, metadata, ok := strings.Cut(rest, " (")
	if !ok || !strings.HasSuffix(metadata, ")") {
		return "", fmt.Errorf("uv probe output %q does not have the exact parenthesized metadata shape", output)
	}
	if !domain.ValidUVProbeOutput(version, output) {
		return "", fmt.Errorf("uv probe output %q does not have exact uv version metadata", output)
	}
	return version, nil
}

func probeToolchainCapabilities(ctx context.Context, toolchains []string, timeout time.Duration, rustComponents []string) ([]domain.ToolchainCapability, error) {
	if timeout <= 0 {
		return nil, fmt.Errorf("probe timeout must be positive")
	}
	env := make([]string, 0, 1)
	if path, ok := os.LookupEnv("PATH"); ok {
		env = append(env, "PATH="+path)
	}
	capabilities := make([]domain.ToolchainCapability, 0, len(toolchains))
	for _, toolchain := range toolchains {
		argv, err := domain.ToolchainProbeCommand(toolchain)
		if err != nil {
			return nil, err
		}
		probeCtx, cancel := context.WithTimeout(ctx, timeout)
		cmd := exec.CommandContext(probeCtx, argv[0], argv[1:]...) //nolint:gosec // CLI launches operator-requested subprocess
		cmd.Env = env
		out, err := cmd.Output()
		cancel()
		if err != nil {
			return nil, fmt.Errorf("%s toolchain version probe failed: %w", toolchain, err)
		}
		output := domain.ExactToolchainProbeOutput(out)
		version, err := exactVersionFromToolchainProbe(toolchain, output)
		if err != nil {
			return nil, err
		}
		capability := domain.ToolchainCapability{
			Toolchain:   toolchain,
			Version:     version,
			ProbeOutput: output,
			ProbedAt:    clock.NowUTC(),
		}
		if toolchain == domain.ToolchainRust {
			for _, component := range rustComponents {
				componentArgv, err := domain.ToolchainComponentProbeCommand(component)
				if err != nil {
					return nil, err
				}
				probeCtx, cancel := context.WithTimeout(ctx, timeout)
				componentCmd := exec.CommandContext(probeCtx, componentArgv[0], componentArgv[1:]...) //nolint:gosec // CLI launches operator-requested subprocess
				componentCmd.Env = env
				componentOut, err := componentCmd.Output()
				cancel()
				if err != nil {
					return nil, fmt.Errorf("%s component probe failed: %w", component, err)
				}
				capability.ComponentProbes = append(capability.ComponentProbes, domain.ToolchainComponentProbe{Component: component, ProbeOutput: domain.ExactToolchainProbeOutput(componentOut)})
			}
		}
		capabilities = append(capabilities, capability)
	}
	return capabilities, nil
}

type registerToolchainsInvocation struct {
	endpoint       string
	systemID       string
	toolchains     []string
	rustComponents []string
	probeTimeout   time.Duration
	dryRun         bool
}

func parseRegisterToolchainsInvocation(args []string, stderr io.Writer) (registerToolchainsInvocation, error) {
	var invocation registerToolchainsInvocation
	fs := pflag.NewFlagSet("register-toolchains", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	toolchains := fs.String("toolchains", "node,python", "comma-separated exact toolchains to probe: node,python,rust,go,uv")
	rustComponentsRaw := fs.String("rust-components", "", "comma-separated exact Rust components to probe when rust is selected: clippy,rustfmt")
	probeTimeout := fs.Duration("probe-timeout", 0, "maximum duration for each toolchain probe (required)")
	dryRun := fs.Bool("dry-run", false, "validate the System update without persisting it")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return invocation, errHelpShown
		}
		return invocation, err
	}
	if fs.NArg() != 1 {
		return invocation, fmt.Errorf("register-toolchains requires exactly one system id")
	}
	systemID, err := resourceID(fs.Arg(0), "system id")
	if err != nil {
		return invocation, err
	}
	selection, err := parseToolchainSelection(*toolchains)
	if err != nil {
		return invocation, err
	}
	rustComponents, err := parseRustComponentSelection(*rustComponentsRaw)
	if err != nil {
		return invocation, err
	}
	if len(rustComponents) != 0 && !slices.Contains(selection, domain.ToolchainRust) {
		return invocation, errors.New("--rust-components requires rust in --toolchains")
	}
	invocation.endpoint = *endpoint
	invocation.systemID = systemID
	invocation.toolchains = selection
	invocation.rustComponents = rustComponents
	invocation.probeTimeout = *probeTimeout
	invocation.dryRun = *dryRun
	return invocation, nil
}

func getSystemForToolchainRegistration(ctx context.Context, endpoint, path string) (domain.System, string, error) {
	var system domain.System
	res, err := apiDo(ctx, http.MethodGet, endpoint+path, nil, nil, false)
	if err != nil {
		return system, "", err
	}
	body, err := readBody(res)
	_ = res.Body.Close()
	if err != nil {
		return system, "", err
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return system, "", responseError(http.MethodGet, path, res, body)
	}
	etag, err := normalizeIfMatch(res.Header.Get("ETag"))
	if err != nil {
		return system, "", fmt.Errorf("system GET returned invalid ETag: %w", err)
	}
	if err := json.Unmarshal(body, &system); err != nil {
		return system, "", fmt.Errorf("system GET response is not a valid System document: %w", err)
	}
	return system, etag, nil
}

func putToolchainRegistration(ctx context.Context, endpointFlag, path string, system domain.System, etag string, dryRun bool, stdout io.Writer) error {
	updated, err := json.Marshal(system)
	if err != nil {
		return err
	}
	if err := system.Validate(); err != nil {
		return fmt.Errorf("updated system fails closed validation: %w", err)
	}
	rawurl, err := applyURL(endpointFlag, path, dryRun)
	if err != nil {
		return err
	}
	hdr := http.Header{"If-Match": {etag}}
	putRes, err := apiDo(ctx, http.MethodPut, rawurl, updated, hdr, dryRun)
	if err != nil {
		return err
	}
	putBody, err := readBody(putRes)
	_ = putRes.Body.Close()
	if err != nil {
		return err
	}
	if putRes.StatusCode < http.StatusOK || putRes.StatusCode >= http.StatusMultipleChoices {
		return responseError(http.MethodPut, path, putRes, putBody)
	}
	return writeBody(stdout, putBody)
}

func registerToolchainsCmd(ctx context.Context, args []string, _ io.Reader, stdout, stderr io.Writer) error {
	invocation, err := parseRegisterToolchainsInvocation(args, stderr)
	if errors.Is(err, errHelpShown) {
		return nil
	}
	if err != nil {
		return err
	}
	ep, err := resolveEndpoint(invocation.endpoint)
	if err != nil {
		return err
	}
	capabilities, err := probeToolchainCapabilities(ctx, invocation.toolchains, invocation.probeTimeout, invocation.rustComponents)
	if err != nil {
		return err
	}
	path := "/v1/control/systems/" + invocation.systemID
	system, etag, err := getSystemForToolchainRegistration(ctx, ep, path)
	if err != nil {
		return err
	}
	system.ToolchainCapabilities = capabilities
	return putToolchainRegistration(ctx, invocation.endpoint, path, system, etag, invocation.dryRun, stdout)
}
