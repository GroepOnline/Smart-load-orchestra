//go:build !linux

package runtime

import (
	"errors"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/observability"
)

// CgroupV2Config configures per-attempt cgroup v2 resource enforcement.
type CgroupV2Config struct {
	Root           string
	DefaultPidsMax int64
}

// CgroupV2Manager is unsupported on non-Linux hosts and fails closed.
type CgroupV2Manager struct{}

// CgroupLeaf is unsupported on non-Linux hosts.
type CgroupLeaf struct{}

// NewCgroupV2Manager fails closed on non-Linux hosts.
func NewCgroupV2Manager(CgroupV2Config) (*CgroupV2Manager, error) {
	return nil, errors.New("runtime: cgroup v2 requires linux")
}

// Root returns an empty string on non-Linux hosts.
func (*CgroupV2Manager) Root() string { return "" }

// Probe fails closed on non-Linux hosts.
func (*CgroupV2Manager) Probe() error {
	return errors.New("runtime: cgroup v2 requires linux")
}

// CreateLeaf fails closed on non-Linux hosts.
func (*CgroupV2Manager) CreateLeaf(string, *domain.Resources, int64) (*CgroupLeaf, error) {
	return nil, errors.New("runtime: cgroup v2 requires linux")
}

// Path returns an empty string on non-Linux hosts.
func (*CgroupLeaf) Path() string { return "" }

// Attach fails closed on non-Linux hosts.
func (*CgroupLeaf) Attach(int) error { return errors.New("runtime: cgroup v2 requires linux") }

// Kill is a no-op on non-Linux hosts.
func (*CgroupLeaf) Kill() error { return nil }

// Cleanup is a no-op on non-Linux hosts.
func (*CgroupLeaf) Cleanup() error { return nil }

// SweepOrphanLeaves is a no-op on non-Linux hosts.
func (*CgroupV2Manager) SweepOrphanLeaves() (BoundaryReport, error) {
	return BoundaryReport{Boundary: observability.OrphanBoundaryCgroups}, nil
}
