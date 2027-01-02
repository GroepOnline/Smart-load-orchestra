//go:build !linux

package runtime

import (
	"context"
	"errors"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
	"github.com/sigstore/sigstore-go/pkg/root"
)

// MobyRootlessConfig configures the native rootless Moby OCI container driver.
type MobyRootlessConfig struct {
	Host                         string
	TrustedRootFile              string
	TrustedMaterial              root.TrustedMaterial
	AttestationDir               string
	SeccompProfileFile           string
	ExpectedIssuer               string
	ExpectedRepo                 string
	ExpectedSignerWorkflow       string
	AllowInlineAttestationBundle bool
	PauseImage                   string
	ProbeImage                   string
	PidsMax                      int64
	NetworkIsolated              bool
	HiddenHostPaths              []string
	ReadOnlyBindPaths            []string
	MaxCachedImages              int
	SystemID                     string
	Clock                        domain.Clock
}

// MobyRootlessDriver is unavailable on non-Linux hosts and fails closed.
type MobyRootlessDriver struct{}

// NewMobyRootlessDriver fails closed on non-Linux hosts.
func NewMobyRootlessDriver(MobyRootlessConfig) (*MobyRootlessDriver, error) {
	return nil, errors.New("runtime: moby-rootless requires linux")
}

// Name returns the canonical adapter identifier ("moby-rootless").
func (*MobyRootlessDriver) Name() string { return string(domain.AdapterMobyRootless) }

// Supports reports whether isolationClass is handled by MobyRootlessDriver.
func (*MobyRootlessDriver) Supports(isolationClass string) bool {
	return isolationClass == string(domain.AdapterMobyRootless)
}

// Probe fails closed on non-Linux hosts.
func (*MobyRootlessDriver) Probe(context.Context) error {
	return errors.New("runtime: moby-rootless requires linux")
}

// Prepare fails closed on non-Linux hosts.
func (*MobyRootlessDriver) Prepare(context.Context, SandboxRequest) (*SandboxSpec, error) {
	return nil, errors.New("runtime: moby-rootless requires linux")
}

// CachedImageDigests returns nil on non-Linux hosts.
func (*MobyRootlessDriver) CachedImageDigests(context.Context) ([]string, error) {
	return nil, nil
}

// SweepOrphanContainers is a no-op on non-Linux hosts.
func (*MobyRootlessDriver) SweepOrphanContainers(context.Context) (BoundaryReport, error) {
	return BoundaryReport{Boundary: observability.OrphanBoundaryContainers}, nil
}
