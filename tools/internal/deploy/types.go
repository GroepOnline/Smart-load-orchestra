// Package deploy implements Go-native OCI manifest verification, Valkey ACL
// rendering, environment bundle generation, and zero-downtime blue-green
// Compose rollouts for Smart Load Orchestra.
package deploy

import (
	"fmt"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	// ServiceServer is the control/node/telemetry API server OCI component.
	ServiceServer = "chef-server"
	// ServiceRelay is the headless webhook relay worker OCI component.
	ServiceRelay = "chef-relay"
	// ServiceRunner is the headless workload runner daemon OCI component.
	ServiceRunner = "chef-runner"
	// ServiceBridge is the GitHub canary ingress bridge OCI component.
	ServiceBridge = "chef-bridge"
	// ServiceOTLPGateway is the OTLP/HTTP telemetry fan-out gateway OCI component.
	ServiceOTLPGateway = "chef-otlp-gateway"

	// ImageManifestSchemaVersion is the schema version for multi-service OCI manifests.
	ImageManifestSchemaVersion = 1
	// ImageManifestKind identifies a canonical multi-service OCI image manifest.
	ImageManifestKind = "slo.release.oci-images-manifest"

	// RolloutReportSchemaVersion is the schema version for deployment verification reports.
	RolloutReportSchemaVersion = 1
	// RolloutReportKind identifies a staging or production deployment verification report.
	RolloutReportKind = "slo.deploy.rollout-verification"

	// ColorBlue is the blue stack slot.
	ColorBlue = "blue"
	// ColorGreen is the green stack slot.
	ColorGreen = "green"

	// DispatchShadow keeps workload dispatch in shadow observation mode.
	DispatchShadow = string(domain.DispatchShadow)
	// DispatchCanary routes selected workloads in canary rollout mode.
	DispatchCanary = string(domain.DispatchCanary)
	// DispatchLive enables live workload dispatch admission.
	DispatchLive = string(domain.DispatchLive)

	// EnvDev identifies the development deployment environment.
	EnvDev = "dev"
	// EnvStaging identifies the staging deployment environment.
	EnvStaging = "staging"
	// EnvProduction identifies the production deployment environment.
	EnvProduction = "production"

	// DefaultCanaryPolicy is the default checked-in canary selector policy filename under configs/canary/.
	DefaultCanaryPolicy = "chefgroep-status.json"
)

// AllServices lists all five Smart Load Orchestra OCI service components in canonical order.
var AllServices = []string{
	ServiceServer,
	ServiceRelay,
	ServiceRunner,
	ServiceBridge,
	ServiceOTLPGateway,
}

// ServiceDigestRecord is the per-service JSON output emitted by each publish-oci-image matrix leg.
type ServiceDigestRecord struct {
	Service     string `json:"service"`
	ImageName   string `json:"image_name"`
	ImageDigest string `json:"image_digest"`
	Built       bool   `json:"built"`
	Tag         string `json:"tag"`
	Version     string `json:"version"`
	TargetSHA   string `json:"target_sha"`
}

// ImageRef pins a single published OCI image by name and immutable sha256 digest.
type ImageRef struct {
	Image  string `json:"image"`
	Digest string `json:"digest"`
	Built  bool   `json:"built"`
}

// PinnedRef returns the immutable "<image>@<digest>" reference.
func (r ImageRef) PinnedRef() string {
	return r.Image + "@" + r.Digest
}

// ImageManifest records the verified digests for all five OCI images in a release.
type ImageManifest struct {
	SchemaVersion int                 `json:"schema_version"`
	Kind          string              `json:"kind"`
	Repository    string              `json:"repository"`
	Tag           string              `json:"tag"`
	Version       string              `json:"version"`
	TargetSHA     string              `json:"target_sha"`
	Images        map[string]ImageRef `json:"images"`
}

// ProbeResult captures the outcome of a readiness or post-cutover smoke probe.
type ProbeResult struct {
	Name              string `json:"name"`
	URL               string `json:"url"`
	StatusCode        int    `json:"status_code"`
	Passed            bool   `json:"passed"`
	Error             string `json:"error,omitempty"`
	VerifiedColor     string `json:"verified_color,omitempty"`
	VerifiedVersion   string `json:"verified_version,omitempty"`
	VerifiedTargetSHA string `json:"verified_target_sha,omitempty"`
}

// RolloutReport captures verifiable evidence of a blue-green staging or production rollout.
type RolloutReport struct {
	SchemaVersion       int                 `json:"schema_version"`
	Kind                string              `json:"kind"`
	Environment         string              `json:"environment"`
	DispatchMode        string              `json:"dispatch_mode"`
	Repository          string              `json:"repository"`
	Tag                 string              `json:"tag"`
	Version             string              `json:"version"`
	TargetSHA           string              `json:"target_sha"`
	PreviousColor       string              `json:"previous_color"`
	ActiveColor         string              `json:"active_color"`
	Images              map[string]ImageRef `json:"images"`
	AttestationsChecked bool                `json:"attestations_checked"`
	ZeroDowntimeCutover bool                `json:"zero_downtime_cutover"`
	RolledBack          bool                `json:"rolled_back"`
	ProductionAdmission bool                `json:"production_admission"`
	DryRun              bool                `json:"dry_run"`
	StandbyProbes       []ProbeResult       `json:"standby_probes"`
	PostCutoverProbes   []ProbeResult       `json:"post_cutover_probes"`
}

// EnvironmentProfile holds environment-specific defaults for rendering and probing.
type EnvironmentProfile struct {
	Name                 string
	DefaultDispatch      string
	Audience             string
	OIDCIssuer           string
	BaseDir              string
	ComposeRelPath       string
	ValkeyConfPath       string
	BlueServerPort       int
	GreenServerPort      int
	BlueRelayPort        int
	GreenRelayPort       int
	BlueBridgePort       int
	GreenBridgePort      int
	BlueOTLPGatewayPort  int
	GreenOTLPGatewayPort int
	LiveServerPort       int
}

// ProfileForEnvironment returns the canonical EnvironmentProfile for dev, staging, or production.
func ProfileForEnvironment(env string) (EnvironmentProfile, error) {
	switch strings.ToLower(strings.TrimSpace(env)) {
	case EnvDev:
		return EnvironmentProfile{
			Name:                 EnvDev,
			DefaultDispatch:      DispatchShadow,
			Audience:             "https://orchestra-dev.chefgroep.online",
			OIDCIssuer:           "https://auth-dev.chefgroep.online",
			BaseDir:              "/opt/chefgroep/orchestra-dev",
			ComposeRelPath:       "deploy/orchestra-dev/compose.yaml",
			ValkeyConfPath:       "deploy/orchestra-dev/valkey.conf",
			BlueServerPort:       18790,
			GreenServerPort:      18791,
			BlueRelayPort:        18890,
			GreenRelayPort:       18891,
			BlueBridgePort:       18990,
			GreenBridgePort:      18991,
			BlueOTLPGatewayPort:  19090,
			GreenOTLPGatewayPort: 19091,
			LiveServerPort:       18780,
		}, nil
	case EnvStaging:
		return EnvironmentProfile{
			Name:                 EnvStaging,
			DefaultDispatch:      DispatchShadow,
			Audience:             "https://orchestra-staging.chefgroep.online",
			OIDCIssuer:           "https://auth-staging.chefgroep.online",
			BaseDir:              "/opt/chefgroep/orchestra-staging",
			ComposeRelPath:       "deploy/staging/compose.yaml",
			ValkeyConfPath:       "deploy/staging/valkey.conf",
			BlueServerPort:       18800,
			GreenServerPort:      18801,
			BlueRelayPort:        18900,
			GreenRelayPort:       18901,
			BlueBridgePort:       19000,
			GreenBridgePort:      19001,
			BlueOTLPGatewayPort:  19100,
			GreenOTLPGatewayPort: 19101,
			LiveServerPort:       18799,
		}, nil
	case EnvProduction:
		return EnvironmentProfile{
			Name:                 EnvProduction,
			DefaultDispatch:      DispatchLive,
			Audience:             "https://orchestra.chefgroep.online",
			OIDCIssuer:           "https://auth.chefgroep.online",
			BaseDir:              "/opt/chefgroep/orchestra-production",
			ComposeRelPath:       "deploy/production/compose.yaml",
			ValkeyConfPath:       "deploy/production/valkey.conf",
			BlueServerPort:       18810,
			GreenServerPort:      18811,
			BlueRelayPort:        18910,
			GreenRelayPort:       18911,
			BlueBridgePort:       19010,
			GreenBridgePort:      19011,
			BlueOTLPGatewayPort:  19110,
			GreenOTLPGatewayPort: 19111,
			LiveServerPort:       18809,
		}, nil
	default:
		return EnvironmentProfile{}, fmt.Errorf("unsupported deploy environment %q (expected dev, staging, or production)", env)
	}
}

// ValidateDispatchMode checks that mode is a canonical domain.DispatchMode
// ("shadow", "canary", or "live").
func ValidateDispatchMode(mode string) (string, error) {
	normalized := domain.DispatchMode(strings.ToLower(strings.TrimSpace(mode)))
	if !normalized.Valid() {
		return "", fmt.Errorf("invalid dispatch mode %q (expected shadow, canary, or live)", mode)
	}
	return string(normalized), nil
}

// OppositeColor returns the standby color for the given active color.
func OppositeColor(active string) string {
	if strings.EqualFold(strings.TrimSpace(active), ColorBlue) {
		return ColorGreen
	}
	return ColorBlue
}

// PortsForColor returns the server, relay, and bridge host ports for the given color.
func (p EnvironmentProfile) PortsForColor(color string) (int, int, int) {
	if strings.EqualFold(strings.TrimSpace(color), ColorGreen) {
		return p.GreenServerPort, p.GreenRelayPort, p.GreenBridgePort
	}
	return p.BlueServerPort, p.BlueRelayPort, p.BlueBridgePort
}

// OTLPGatewayPortForColor returns the OTLP gateway host port for the given color.
func (p EnvironmentProfile) OTLPGatewayPortForColor(color string) int {
	if strings.EqualFold(strings.TrimSpace(color), ColorGreen) {
		return p.GreenOTLPGatewayPort
	}
	return p.BlueOTLPGatewayPort
}
