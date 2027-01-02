package deploy

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

const (
	probeNameServerReadyz      = "chef-server-readyz"
	probeNameRelayReadyz       = "chef-relay-readyz"
	probeNameBridgeReadyz      = "chef-bridge-readyz"
	probeNameOTLPGatewayReadyz = "chef-otlp-gateway-readyz"
	probeNameRunnerHealth      = "chef-runner-health"
	probeNameLiveCutover       = "live-cutover-readyz"
	probePathReadyz            = "/readyz"
	defaultProbeHostURL        = "http://127.0.0.1"
)

type probeAuthority struct {
	scheme   string
	hostname string
}

func hasQueryOrFragment(u *url.URL, raw string) bool {
	return u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || strings.Contains(raw, "#")
}

func parseProbeHost(raw string) (probeAuthority, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		trimmed = defaultProbeHostURL
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return probeAuthority{}, fmt.Errorf("invalid probe host %q: %w", trimmed, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return probeAuthority{}, fmt.Errorf("probe host %q must use http or https scheme", trimmed)
	}
	if u.User != nil || u.Hostname() == "" || u.Port() != "" {
		return probeAuthority{}, fmt.Errorf("probe host %q must specify scheme and hostname without userinfo or port", trimmed)
	}
	if (u.Path != "" && u.Path != "/") || hasQueryOrFragment(u, trimmed) {
		return probeAuthority{}, fmt.Errorf("probe host %q must not include path, query, or fragment", trimmed)
	}
	return probeAuthority{scheme: u.Scheme, hostname: u.Hostname()}, nil
}

func buildHostPortURL(host probeAuthority, port int, path string) string {
	return fmt.Sprintf("%s://%s%s", host.scheme, net.JoinHostPort(host.hostname, strconv.Itoa(port)), path)
}

func parseStrictReadyzURL(raw string) (*url.URL, error) {
	if raw == "" || strings.TrimSpace(raw) != raw {
		return nil, fmt.Errorf("probe URL %q must be non-empty without surrounding whitespace", raw)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid probe URL %q: %w", raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("probe URL %q must use http or https scheme", raw)
	}
	if u.User != nil || u.Hostname() == "" {
		return nil, fmt.Errorf("probe URL %q must specify a hostname without userinfo", raw)
	}
	if u.Path != probePathReadyz || u.RawPath != "" {
		return nil, fmt.Errorf("probe URL %q must use exact %s path", raw, probePathReadyz)
	}
	if hasQueryOrFragment(u, raw) {
		return nil, fmt.Errorf("probe URL %q must not include query or fragment", raw)
	}
	return u, nil
}

func isColorPort(profile EnvironmentProfile, port string) bool {
	if port == "" {
		return false
	}
	p, err := strconv.Atoi(port)
	if err != nil {
		return false
	}
	switch p {
	case profile.BlueServerPort, profile.GreenServerPort,
		profile.BlueRelayPort, profile.GreenRelayPort,
		profile.BlueBridgePort, profile.GreenBridgePort,
		profile.BlueOTLPGatewayPort, profile.GreenOTLPGatewayPort:
		return true
	default:
		return false
	}
}

func validateLiveProbeURL(rawURL string, profile EnvironmentProfile, probeHost probeAuthority) error {
	u, err := parseStrictReadyzURL(rawURL)
	if err != nil {
		return fmt.Errorf("live probe URL: %w", err)
	}
	if isColorPort(profile, u.Port()) {
		return fmt.Errorf("live probe URL %q must not target a standby/active color port", rawURL)
	}
	audURL, err := url.Parse(profile.Audience)
	if err != nil || audURL.Hostname() == "" {
		return fmt.Errorf("invalid canonical audience %q for %s", profile.Audience, profile.Name)
	}
	if u.Scheme == "https" &&
		strings.EqualFold(u.Hostname(), audURL.Hostname()) &&
		(u.Port() == "" || u.Port() == "443") {
		return nil
	}
	// Production admission must prove the user-facing edge, not just a local proxy.
	if profile.Name == EnvProduction {
		return fmt.Errorf("live probe URL %q must target canonical HTTPS authority %s%s for production", rawURL, profile.Audience, probePathReadyz)
	}
	if probeHost.hostname != "" &&
		u.Scheme == probeHost.scheme &&
		strings.EqualFold(u.Hostname(), probeHost.hostname) &&
		u.Port() == strconv.Itoa(profile.LiveServerPort) {
		return nil
	}
	return fmt.Errorf(
		"live probe URL %q must target canonical HTTPS authority %s%s or declared probe host port %d",
		rawURL, profile.Audience, probePathReadyz, profile.LiveServerPort,
	)
}

func resolveLiveProbeURL(cfg RolloutConfig, profile EnvironmentProfile) (string, error) {
	probeHost, err := parseProbeHost(cfg.ProbeHost)
	if err != nil {
		return "", err
	}
	liveURL := strings.TrimSpace(cfg.LiveProbeURL)
	if liveURL == "" {
		if profile.Name == EnvProduction {
			return "", errors.New("live probe URL is required for non-dry-run production cutovers")
		}
		liveURL = buildHostPortURL(probeHost, profile.LiveServerPort, probePathReadyz)
	}
	if err := validateLiveProbeURL(liveURL, profile, probeHost); err != nil {
		return "", err
	}
	return liveURL, nil
}

func validateRolloutProbeEvidence(report RolloutReport, profile EnvironmentProfile, manifest ImageManifest) error {
	standbyHost, standbyURLs, err := validateStandbyProbeEvidence(report.StandbyProbes, profile, report.ActiveColor)
	if err != nil {
		return err
	}
	return validatePostCutoverProbeEvidence(report.PostCutoverProbes, profile, standbyHost, standbyURLs, report.ActiveColor, manifest)
}

func validateStandbyProbeEvidence(probes []ProbeResult, profile EnvironmentProfile, activeColor string) (probeAuthority, map[string]struct{}, error) {
	if len(probes) == 0 {
		return probeAuthority{}, nil, errors.New("missing standby readiness probe evidence")
	}
	if len(probes) != 5 {
		return probeAuthority{}, nil, fmt.Errorf("expected 5 standby readiness probes, got %d", len(probes))
	}
	serverPort, relayPort, bridgePort := profile.PortsForColor(activeColor)
	otlpGatewayPort := profile.OTLPGatewayPortForColor(activeColor)
	expectedHTTPPorts := map[string]int{
		probeNameServerReadyz:      serverPort,
		probeNameRelayReadyz:       relayPort,
		probeNameBridgeReadyz:      bridgePort,
		probeNameOTLPGatewayReadyz: otlpGatewayPort,
	}
	wantRunnerURL := fmt.Sprintf("compose://orchestra-%s-%s/%s", profile.Name, activeColor, ServiceRunner)
	seenNames := make(map[string]struct{}, 5)
	seenURLs := make(map[string]struct{}, 5)
	var standbyHost probeAuthority

	for _, p := range probes {
		if err := validatePassedProbeRecord(p, "standby"); err != nil {
			return probeAuthority{}, nil, err
		}
		if _, dup := seenNames[p.Name]; dup {
			return probeAuthority{}, nil, fmt.Errorf("duplicate standby probe %q", p.Name)
		}
		seenNames[p.Name] = struct{}{}
		if _, dup := seenURLs[p.URL]; dup {
			return probeAuthority{}, nil, fmt.Errorf("duplicate standby probe URL %q", p.URL)
		}
		seenURLs[p.URL] = struct{}{}

		if p.Name == probeNameRunnerHealth {
			if p.URL != wantRunnerURL {
				return probeAuthority{}, nil, fmt.Errorf("standby probe %q URL %q != expected %q", p.Name, p.URL, wantRunnerURL)
			}
			continue
		}
		wantPort, ok := expectedHTTPPorts[p.Name]
		if !ok {
			return probeAuthority{}, nil, fmt.Errorf("unexpected standby probe name %q", p.Name)
		}
		var err error
		standbyHost, err = validateHTTPStandbyProbe(p, wantPort, profile.Name, activeColor, standbyHost)
		if err != nil {
			return probeAuthority{}, nil, err
		}
	}
	return standbyHost, seenURLs, nil
}

func validateHTTPStandbyProbe(p ProbeResult, wantPort int, envName, activeColor string, standbyHost probeAuthority) (probeAuthority, error) {
	u, err := parseStrictReadyzURL(p.URL)
	if err != nil {
		return probeAuthority{}, fmt.Errorf("standby probe %q: %w", p.Name, err)
	}
	if u.Port() != strconv.Itoa(wantPort) {
		return probeAuthority{}, fmt.Errorf("standby probe %q port %q != expected %d for %s %s", p.Name, u.Port(), wantPort, envName, activeColor)
	}
	if standbyHost.hostname == "" {
		return probeAuthority{scheme: u.Scheme, hostname: u.Hostname()}, nil
	}
	if u.Scheme != standbyHost.scheme || !strings.EqualFold(u.Hostname(), standbyHost.hostname) {
		return probeAuthority{}, fmt.Errorf("standby probe %q host %s://%s does not match standby host %s://%s", p.Name, u.Scheme, u.Hostname(), standbyHost.scheme, standbyHost.hostname)
	}
	return standbyHost, nil
}

func validatePostCutoverProbeEvidence(
	probes []ProbeResult,
	profile EnvironmentProfile,
	standbyHost probeAuthority,
	standbyURLs map[string]struct{},
	activeColor string,
	manifest ImageManifest,
) error {
	if len(probes) == 0 {
		return errors.New("missing post-cutover readiness probe evidence")
	}
	if len(probes) != 1 {
		return fmt.Errorf("expected 1 post-cutover readiness probe, got %d", len(probes))
	}
	p := probes[0]
	if err := validatePassedProbeRecord(p, "post-cutover"); err != nil {
		return err
	}
	if p.Name != probeNameLiveCutover {
		return fmt.Errorf("unexpected post-cutover probe name %q (want %q)", p.Name, probeNameLiveCutover)
	}
	if _, reused := standbyURLs[p.URL]; reused {
		return fmt.Errorf("post-cutover probe URL %q reuses a standby probe URL", p.URL)
	}
	if err := validateLiveProbeURL(p.URL, profile, standbyHost); err != nil {
		return err
	}
	if !strings.EqualFold(strings.TrimSpace(p.VerifiedColor), strings.TrimSpace(activeColor)) {
		return fmt.Errorf("post-cutover probe verified_color %q != active_color %q", p.VerifiedColor, activeColor)
	}
	if !strings.EqualFold(strings.TrimSpace(p.VerifiedTargetSHA), strings.TrimSpace(manifest.TargetSHA)) {
		return fmt.Errorf("post-cutover probe verified_target_sha %q != manifest target_sha %q", p.VerifiedTargetSHA, manifest.TargetSHA)
	}
	if v := strings.TrimSpace(p.VerifiedVersion); v != strings.TrimSpace(manifest.Version) {
		return fmt.Errorf("post-cutover probe verified_version %q != manifest version %q", v, manifest.Version)
	}
	return nil
}

func validatePassedProbeRecord(p ProbeResult, phase string) error {
	if strings.TrimSpace(p.Name) == "" || strings.TrimSpace(p.URL) == "" {
		return fmt.Errorf("%s probe record missing name or URL", phase)
	}
	if !p.Passed || p.StatusCode != http.StatusOK || strings.TrimSpace(p.Error) != "" {
		return fmt.Errorf("%s probe %q did not pass (status=%d passed=%t err=%q)", phase, p.Name, p.StatusCode, p.Passed, p.Error)
	}
	return nil
}
