package runtime

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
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

// SandboxRequest carries the validated execution inputs and isolation policy
// for one attempt.
type SandboxRequest struct {
	AttemptID         string
	IsolationClass    string
	Argv              []string
	Dir               string
	Workspace         string
	Env               []string
	Resources         *domain.Resources
	HiddenHostPaths   []string
	ReadOnlyBindPaths []string
	MaskedRoots       []MaskedRootBind
	NetworkIsolated   bool
}

// SandboxSpec describes how AttemptRunner launches, confines, kills, and
// cleans up one sandboxed workload process.
type SandboxSpec struct {
	Argv          []string
	Dir           string
	Env           []string
	ApplyCmd      func(*exec.Cmd) error
	AttachProcess func(pid int) error
	KillProcess   func(*exec.Cmd) error
	Cleanup       func() error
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
