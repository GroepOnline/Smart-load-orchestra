//go:build linux

package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const (
	// Class A environment sentinel enabling the internal linux-sandbox re-exec
	// initializer inside the newly created Linux namespaces.
	// source: https://man7.org/linux/man-pages/man7/namespaces.7.html
	// checked: 2026-12-28
	sandboxInitEnvKey = "CHEF_LINUX_SANDBOX_INIT"

	// Class A environment variable carrying the path to the temporary JSON
	// bootstrap payload read and unlinked by the sandbox initializer.
	// source: https://man7.org/linux/man-pages/man7/mount_namespaces.7.html
	// checked: 2026-12-28
	sandboxConfigEnvKey = "CHEF_LINUX_SANDBOX_CONFIG"
)

// LinuxSandboxConfig configures the native Linux namespace and cgroup v2
// sandbox driver.
type LinuxSandboxConfig struct {
	Cgroups           *CgroupV2Manager
	RequireCgroups    bool
	PidsMax           int64
	NetworkIsolated   bool
	HiddenHostPaths   []string
	ReadOnlyBindPaths []string
	InitExecutable    string
}

// LinuxSandboxDriver implements SandboxDriver for the "linux-sandbox" adapter
// using native Linux user, mount, PID, IPC, and optional network namespaces
// plus cgroup v2 limits.
type LinuxSandboxDriver struct {
	cgroups           *CgroupV2Manager
	requireCgroups    bool
	pidsMax           int64
	networkIsolated   bool
	hiddenHostPaths   []string
	readOnlyBindPaths []string
	initExecutable    string
}

type linuxSandboxPayload struct {
	Argv              []string         `json:"argv"`
	Dir               string           `json:"dir"`
	Env               []string         `json:"env"`
	HiddenHostPaths   []string         `json:"hidden_host_paths,omitempty"`
	ReadOnlyBindPaths []string         `json:"read_only_bind_paths,omitempty"`
	MaskedRoots       []MaskedRootBind `json:"masked_roots,omitempty"`
	MountProc         bool             `json:"mount_proc"`
}

// NewLinuxSandboxDriver validates cfg and returns a LinuxSandboxDriver.
func NewLinuxSandboxDriver(cfg LinuxSandboxConfig) (*LinuxSandboxDriver, error) {
	if cfg.RequireCgroups && cfg.Cgroups == nil {
		return nil, errors.New("runtime: linux-sandbox requires a cgroup v2 manager when RequireCgroups is enabled")
	}
	if cfg.PidsMax < 0 {
		return nil, errors.New("runtime: linux-sandbox pids.max must be non-negative")
	}
	hidden, err := validateAbsolutePaths("hidden host path", cfg.HiddenHostPaths)
	if err != nil {
		return nil, err
	}
	roBinds, err := validateAbsolutePaths("read-only bind path", cfg.ReadOnlyBindPaths)
	if err != nil {
		return nil, err
	}
	initExe := cfg.InitExecutable
	if initExe == "" {
		exe, err := os.Executable()
		if err != nil {
			return nil, fmt.Errorf("runtime: resolve sandbox init executable: %w", err)
		}
		initExe = exe
	}
	return &LinuxSandboxDriver{
		cgroups:           cfg.Cgroups,
		requireCgroups:    cfg.RequireCgroups,
		pidsMax:           cfg.PidsMax,
		networkIsolated:   cfg.NetworkIsolated,
		hiddenHostPaths:   hidden,
		readOnlyBindPaths: roBinds,
		initExecutable:    initExe,
	}, nil
}

// Name returns the canonical adapter identifier ("linux-sandbox").
func (*LinuxSandboxDriver) Name() string { return string(domain.AdapterLinuxSandbox) }

// Supports reports whether isolationClass is handled by LinuxSandboxDriver.
func (*LinuxSandboxDriver) Supports(isolationClass string) bool {
	return isolationClass == string(domain.AdapterLinuxSandbox)
}

// Cgroups returns the configured cgroup v2 manager, or nil when cgroups are not enabled.
func (d *LinuxSandboxDriver) Cgroups() *CgroupV2Manager {
	if d == nil {
		return nil
	}
	return d.cgroups
}

// Probe verifies that the host kernel permits creating unprivileged user,
// mount, PID, and IPC namespaces and (when configured) cgroup v2 leaves.
func (d *LinuxSandboxDriver) Probe(ctx context.Context) error {
	if d == nil {
		return errors.New("runtime: nil linux-sandbox driver")
	}
	if d.cgroups != nil && d.requireCgroups {
		if err := d.cgroups.Probe(); err != nil {
			return fmt.Errorf("runtime: probe cgroup v2: %w", err)
		}
	}
	cmd := exec.CommandContext(ctx, d.initExecutable) //nolint:gosec // re-executes current runner binary for sandbox init probe
	cmd.Env = []string{sandboxInitEnvKey + "=probe"}
	cmd.SysProcAttr = d.sysProcAttr(d.networkIsolated)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("runtime: probe linux namespaces failed: %w (%s)", err, string(out))
	}
	return nil
}

func (d *LinuxSandboxDriver) sysProcAttr(networkIsolated bool) *syscall.SysProcAttr {
	flags := uintptr(syscall.CLONE_NEWUSER | syscall.CLONE_NEWNS | syscall.CLONE_NEWPID | syscall.CLONE_NEWIPC)
	if networkIsolated {
		flags |= syscall.CLONE_NEWNET
	}
	return &syscall.SysProcAttr{
		Cloneflags: flags,
		Setpgid:    true,
		UidMappings: []syscall.SysProcIDMap{{
			ContainerID: 0,
			HostID:      os.Getuid(),
			Size:        1,
		}},
		GidMappings: []syscall.SysProcIDMap{{
			ContainerID: 0,
			HostID:      os.Getgid(),
			Size:        1,
		}},
		GidMappingsEnableSetgroups: false,
	}
}

func mergeUniquePaths(groups ...[]string) ([]string, error) {
	combined := make([]string, 0)
	for _, group := range groups {
		combined = append(combined, group...)
	}
	return validateAbsolutePaths("sandbox path", combined)
}

func writeSandboxPayload(workspace string, payload linuxSandboxPayload) (string, error) {
	dir := workspace
	if dir == "" {
		dir = os.TempDir()
	}
	f, err := os.CreateTemp(dir, ".linux-sandbox-*.json")
	if err != nil {
		return "", fmt.Errorf("runtime: create sandbox config file: %w", err)
	}
	path := f.Name()
	if err := os.Chmod(path, 0o600); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return "", fmt.Errorf("runtime: chmod sandbox config file: %w", err)
	}
	encErr := json.NewEncoder(f).Encode(payload)
	closeErr := f.Close()
	if err := errors.Join(encErr, closeErr); err != nil {
		_ = os.Remove(path)
		return "", fmt.Errorf("runtime: write sandbox config file: %w", err)
	}
	return path, nil
}

func newLinuxSandboxCleanup(cfgPath string, leaf *CgroupLeaf) func() error {
	var cleanupOnce sync.Once
	var cleanupErr error
	return func() error {
		cleanupOnce.Do(func() {
			var errs []error
			if rmErr := os.Remove(cfgPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				errs = append(errs, rmErr)
			}
			if leaf != nil {
				if cgErr := leaf.Cleanup(); cgErr != nil {
					errs = append(errs, cgErr)
				}
			}
			cleanupErr = errors.Join(errs...)
		})
		return cleanupErr
	}
}

func (d *LinuxSandboxDriver) newSandboxSpec(cfgPath, dir string, leaf *CgroupLeaf, netIsolated bool) *SandboxSpec {
	spec := &SandboxSpec{
		Argv: []string{d.initExecutable},
		Dir:  dir,
		Env: []string{
			sandboxInitEnvKey + "=exec",
			sandboxConfigEnvKey + "=" + filepath.Clean(cfgPath),
		},
		ApplyCmd: func(cmd *exec.Cmd) error {
			cmd.SysProcAttr = d.sysProcAttr(netIsolated)
			return nil
		},
		KillProcess: func(cmd *exec.Cmd) error {
			pgErr := killProcessGroup(cmd)
			if leaf != nil {
				pgErr = errors.Join(pgErr, leaf.Kill())
			}
			return pgErr
		},
		Cleanup: newLinuxSandboxCleanup(cfgPath, leaf),
	}
	if leaf != nil {
		spec.AttachProcess = leaf.Attach
	}
	return spec
}

// Prepare builds a SandboxSpec that runs req.Argv inside fresh Linux user,
// mount, PID, IPC, and optional network namespaces with cgroup v2 quotas.
func (d *LinuxSandboxDriver) Prepare(_ context.Context, req SandboxRequest) (*SandboxSpec, error) {
	if !d.Supports(req.IsolationClass) {
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedIsolationClass, req.IsolationClass)
	}
	if len(req.Services) > 0 || len(req.SidecarServices) > 0 {
		return nil, fmt.Errorf("%w: %q does not support sidecar services", ErrUnsupportedIsolationClass, req.IsolationClass)
	}
	if len(req.Argv) == 0 {
		return nil, errors.New("runtime: sandbox command argv is required")
	}
	hiddenPaths, err := mergeUniquePaths(d.hiddenHostPaths, req.HiddenHostPaths)
	if err != nil {
		return nil, err
	}
	roBinds, err := mergeUniquePaths(d.readOnlyBindPaths, req.ReadOnlyBindPaths)
	if err != nil {
		return nil, err
	}
	maskedRoots, err := validateMaskedRootBinds(req.MaskedRoots)
	if err != nil {
		return nil, err
	}
	roBinds, maskedRoots, err = isolateLinuxSandboxSecretDir(req, hiddenPaths, roBinds, maskedRoots)
	if err != nil {
		return nil, err
	}
	var leaf *CgroupLeaf
	if d.cgroups != nil {
		leaf, err = d.cgroups.CreateLeaf(req.AttemptID, req.Resources, d.pidsMax)
		if err != nil {
			if d.requireCgroups {
				return nil, fmt.Errorf("runtime: prepare cgroup v2 leaf: %w", err)
			}
			leaf = nil
		}
	}
	payload := linuxSandboxPayload{
		Argv:              append([]string(nil), req.Argv...),
		Dir:               req.Dir,
		Env:               append([]string(nil), req.Env...),
		HiddenHostPaths:   hiddenPaths,
		ReadOnlyBindPaths: roBinds,
		MaskedRoots:       maskedRoots,
		MountProc:         true,
	}
	cfgPath, err := writeSandboxPayload(req.Workspace, payload)
	if err != nil {
		if leaf != nil {
			_ = leaf.Cleanup()
		}
		return nil, err
	}
	return d.newSandboxSpec(cfgPath, req.Dir, leaf, d.networkIsolated || req.NetworkIsolated), nil
}

func isolateLinuxSandboxSecretDir(req SandboxRequest, hiddenPaths, roBinds []string, maskedRoots []MaskedRootBind) ([]string, []MaskedRootBind, error) {
	trimmed := strings.TrimSpace(req.SecretDir)
	if trimmed == "" {
		return roBinds, maskedRoots, nil
	}
	validated, err := validateAbsolutePaths("secret dir", []string{trimmed})
	if err != nil {
		return nil, nil, err
	}
	secretDir := validated[0]
	if err := ensureNotHidden("secret dir", secretDir, hiddenPaths); err != nil {
		return nil, nil, err
	}
	roBinds, err = mergeUniquePaths(roBinds, []string{secretDir})
	if err != nil {
		return nil, nil, err
	}
	parent := filepath.Dir(secretDir)
	if canMaskSecretParentRoot(parent, req.Workspace, req.Dir) {
		maskedRoots = appendMaskedRootAllowedPath(maskedRoots, parent, secretDir)
	}
	return roBinds, maskedRoots, nil
}

func canMaskSecretParentRoot(parent, workspace, workdir string) bool {
	if parent == "" || parent == "/" {
		return false
	}
	tmpDir := filepath.Clean(os.TempDir())
	if parent == tmpDir || strings.HasPrefix(tmpDir, parent+"/") {
		return false
	}
	if ws := strings.TrimSpace(workspace); ws != "" && pathsOverlap(parent, ws) {
		return false
	}
	wd := strings.TrimSpace(workdir)
	return wd == "" || !pathsOverlap(parent, wd)
}

func appendMaskedRootAllowedPath(maskedRoots []MaskedRootBind, root, allowed string) []MaskedRootBind {
	for i := range maskedRoots {
		if maskedRoots[i].Root == root {
			if !slices.Contains(maskedRoots[i].AllowedPaths, allowed) {
				maskedRoots[i].AllowedPaths = append(maskedRoots[i].AllowedPaths, allowed)
			}
			return maskedRoots
		}
	}
	return append(maskedRoots, MaskedRootBind{
		Root:         root,
		AllowedPaths: []string{allowed},
	})
}
