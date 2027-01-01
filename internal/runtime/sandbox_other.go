//go:build !linux

package runtime

import (
	"context"
	"errors"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// LinuxSandboxConfig configures the native Linux namespace sandbox driver.
type LinuxSandboxConfig struct {
	Cgroups           *CgroupV2Manager
	RequireCgroups    bool
	PidsMax           int64
	NetworkIsolated   bool
	HiddenHostPaths   []string
	ReadOnlyBindPaths []string
	InitExecutable    string
}

// LinuxSandboxDriver is unavailable on non-Linux hosts and fails closed.
type LinuxSandboxDriver struct{}

// NewLinuxSandboxDriver fails closed on non-Linux hosts.
func NewLinuxSandboxDriver(LinuxSandboxConfig) (*LinuxSandboxDriver, error) {
	return nil, errors.New("runtime: linux-sandbox requires linux")
}

// Name returns the canonical adapter identifier ("linux-sandbox").
func (*LinuxSandboxDriver) Name() string { return string(domain.AdapterLinuxSandbox) }

// Supports reports whether isolationClass is handled by LinuxSandboxDriver.
func (*LinuxSandboxDriver) Supports(isolationClass string) bool {
	return isolationClass == string(domain.AdapterLinuxSandbox)
}

// Cgroups returns nil on non-Linux hosts.
func (*LinuxSandboxDriver) Cgroups() *CgroupV2Manager { return nil }

// Probe fails closed on non-Linux hosts.
func (*LinuxSandboxDriver) Probe(context.Context) error {
	return errors.New("runtime: linux-sandbox requires linux")
}

// Prepare fails closed on non-Linux hosts.
func (*LinuxSandboxDriver) Prepare(context.Context, SandboxRequest) (*SandboxSpec, error) {
	return nil, errors.New("runtime: linux-sandbox requires linux")
}
