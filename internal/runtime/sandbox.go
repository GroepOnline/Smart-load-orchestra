package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/sigstoreverify"
)

// ErrUnsupportedIsolationClass indicates that an attempt requested an
// isolation class that is unknown or not configured on this runner.
var ErrUnsupportedIsolationClass = errors.New("runtime: unsupported isolation class")

// MaskedRootBind masks Root with an empty read-only tmpfs inside the sandbox
// mount namespace and bind-mounts only AllowedPaths (strictly beneath Root)
// back into place. Sibling directories created under Root before or after
// sandbox start remain completely invisible to the workload.
type MaskedRootBind struct {
	Root         string   `json:"root"`
	AllowedPaths []string `json:"allowed_paths,omitempty"`
}

// SandboxService pairs a resolved ExecutionProfile service template name with
// its operator-approved template specification.
type SandboxService struct {
	Name     string
	Template domain.ServiceTemplate
}

// SandboxRequest carries the validated execution inputs and isolation policy
// for one attempt.
type SandboxRequest struct {
	AttemptID             string
	IsolationClass        string
	IsolationSpec         map[string]any
	RunnerImageMaxAgeDays int64
	Argv                  []string
	Dir                   string
	Workspace             string
	Env                   []string
	Resources             *domain.Resources
	Services              []SandboxService
	HiddenHostPaths       []string
	ReadOnlyBindPaths     []string
	MaskedRoots           []MaskedRootBind
	SecretDir             string
	NetworkIsolated       bool
	SidecarServices       []domain.ServiceContainer
}

// SandboxSpec describes how AttemptRunner launches, confines, kills, and
// cleans up one sandboxed workload process. When Execute is non-nil,
// AttemptRunner invokes Execute directly instead of spawning a local exec.Cmd.
type SandboxSpec struct {
	Argv           []string
	Dir            string
	Env            []string
	ApplyCmd       func(*exec.Cmd) error
	AttachProcess  func(pid int) error
	KillProcess    func(*exec.Cmd) error
	Execute        func(ctx context.Context, stdout, stderr io.Writer) (int, error)
	ExecutorDigest *string
	Cleanup        func() error
}

// SandboxProber is an optional interface implemented by SandboxDrivers that
// require startup environment or daemon probing before accepting attempts.
type SandboxProber interface {
	Probe(ctx context.Context) error
}

// WarmImageProvider is an optional interface implemented by SandboxDrivers
// that cache OCI images locally and can report their digests in heartbeats.
type WarmImageProvider interface {
	CachedImageDigests(ctx context.Context) ([]string, error)
}

// SandboxDriver implements isolation for one or more IsolationClass values.
type SandboxDriver interface {
	Name() string
	Supports(isolationClass string) bool
	Prepare(ctx context.Context, req SandboxRequest) (*SandboxSpec, error)
}

// SandboxRegistry dispatches attempt preparation by IsolationClass and fails
// closed when an attempt requests an unknown or unconfigured isolation class.
type SandboxRegistry struct {
	drivers []SandboxDriver
}

// NewSandboxRegistry registers the provided drivers and rejects duplicate or
// nil entries.
func NewSandboxRegistry(drivers ...SandboxDriver) (*SandboxRegistry, error) {
	seen := make(map[string]struct{}, len(drivers))
	out := make([]SandboxDriver, 0, len(drivers))
	for _, drv := range drivers {
		if drv == nil {
			return nil, errors.New("runtime: nil sandbox driver")
		}
		name := strings.TrimSpace(drv.Name())
		if name == "" {
			return nil, errors.New("runtime: sandbox driver name is required")
		}
		if _, dup := seen[name]; dup {
			return nil, fmt.Errorf("runtime: duplicate sandbox driver %q", name)
		}
		seen[name] = struct{}{}
		out = append(out, drv)
	}
	return &SandboxRegistry{drivers: out}, nil
}

// Supports reports whether any registered driver supports isolationClass.
func (r *SandboxRegistry) Supports(isolationClass string) bool {
	if r == nil || strings.TrimSpace(isolationClass) == "" {
		return false
	}
	for _, drv := range r.drivers {
		if drv.Supports(isolationClass) {
			return true
		}
	}
	return false
}

// Prepare resolves the driver for req.IsolationClass and prepares the sandbox
// specification. Unknown, empty, or unconfigured isolation classes fail closed
// with ErrUnsupportedIsolationClass.
func (r *SandboxRegistry) Prepare(ctx context.Context, req SandboxRequest) (*SandboxSpec, error) {
	class := strings.TrimSpace(req.IsolationClass)
	if class == "" {
		return nil, fmt.Errorf("%w: empty isolation class", ErrUnsupportedIsolationClass)
	}
	if r == nil {
		return nil, fmt.Errorf("%w: %q (no sandbox drivers configured)", ErrUnsupportedIsolationClass, class)
	}
	for _, drv := range r.drivers {
		if drv.Supports(class) {
			return drv.Prepare(ctx, req)
		}
	}
	return nil, fmt.Errorf("%w: %q", ErrUnsupportedIsolationClass, class)
}

// Probe runs startup probes on every registered driver implementing
// SandboxProber and fails fast on the first probe error.
func (r *SandboxRegistry) Probe(ctx context.Context) error {
	if r == nil {
		return nil
	}
	for _, drv := range r.drivers {
		if prober, ok := drv.(SandboxProber); ok {
			if err := prober.Probe(ctx); err != nil {
				return fmt.Errorf("runtime: probe %s driver: %w", drv.Name(), err)
			}
		}
	}
	return nil
}

// CachedImageDigests collects, deduplicates, sorts, and bounds locally cached
// OCI image digests across registered drivers implementing WarmImageProvider.
func (r *SandboxRegistry) CachedImageDigests(ctx context.Context) ([]string, error) {
	if r == nil {
		return nil, nil
	}
	seen := make(map[string]struct{})
	out := make([]string, 0)
	var errs []error
	for _, drv := range r.drivers {
		provider, ok := drv.(WarmImageProvider)
		if !ok {
			continue
		}
		digests, err := provider.CachedImageDigests(ctx)
		if err != nil {
			errs = append(errs, fmt.Errorf("runtime: cached image digests from %s driver: %w", drv.Name(), err))
		}
		for _, raw := range digests {
			d := strings.ToLower(strings.TrimSpace(raw))
			if !sigstoreverify.IsValidSHA256Digest(d) {
				continue
			}
			if _, dup := seen[d]; dup {
				continue
			}
			seen[d] = struct{}{}
			out = append(out, d)
		}
	}
	slices.Sort(out)
	if len(out) > heartbeatMaxCachedImages {
		out = out[:heartbeatMaxCachedImages]
	}
	return out, errors.Join(errs...)
}

// MobyDriver returns the registered MobyRootlessDriver, or nil when none is configured.
func (r *SandboxRegistry) MobyDriver() *MobyRootlessDriver {
	if r == nil {
		return nil
	}
	for _, drv := range r.drivers {
		if moby, ok := drv.(*MobyRootlessDriver); ok {
			return moby
		}
	}
	return nil
}

// CgroupManager returns the CgroupV2Manager attached to a registered
// LinuxSandboxDriver, or nil when none is configured.
func (r *SandboxRegistry) CgroupManager() *CgroupV2Manager {
	if r == nil {
		return nil
	}
	for _, drv := range r.drivers {
		if linuxDrv, ok := drv.(*LinuxSandboxDriver); ok {
			if cg := linuxDrv.Cgroups(); cg != nil {
				return cg
			}
		}
	}
	return nil
}

func validateAbsolutePaths(label string, paths []string) ([]string, error) {
	out := make([]string, 0, len(paths))
	seen := make(map[string]struct{}, len(paths))
	for _, raw := range paths {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		if strings.ContainsAny(trimmed, "\x00\r\n") {
			return nil, fmt.Errorf("runtime: %s contains a control character", label)
		}
		if !filepath.IsAbs(trimmed) {
			return nil, fmt.Errorf("runtime: %s %q must be an absolute path", label, trimmed)
		}
		cleaned := filepath.Clean(trimmed)
		if _, dup := seen[cleaned]; dup {
			continue
		}
		seen[cleaned] = struct{}{}
		out = append(out, cleaned)
	}
	return out, nil
}

func validateMaskedRootBinds(binds []MaskedRootBind) ([]MaskedRootBind, error) {
	if len(binds) == 0 {
		return nil, nil
	}
	out := make([]MaskedRootBind, 0, len(binds))
	for _, bind := range binds {
		roots, err := validateAbsolutePaths("masked root", []string{bind.Root})
		if err != nil {
			return nil, err
		}
		if len(roots) == 0 {
			return nil, errors.New("runtime: masked root path is required")
		}
		root := roots[0]
		allowed, err := validateAbsolutePaths("masked root allowed path", bind.AllowedPaths)
		if err != nil {
			return nil, err
		}
		for _, path := range allowed {
			if !strings.HasPrefix(path, root+"/") {
				return nil, fmt.Errorf("runtime: masked root allowed path %q must be strictly beneath %q", path, root)
			}
		}
		out = append(out, MaskedRootBind{Root: root, AllowedPaths: allowed})
	}
	return out, nil
}
