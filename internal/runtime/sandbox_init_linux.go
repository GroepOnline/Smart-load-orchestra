//go:build linux

package runtime

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
)

func init() {
	mode := os.Getenv(sandboxInitEnvKey)
	if mode == "" {
		return
	}
	if mode == "probe" {
		if err := probeLinuxSandboxInit(); err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "linux-sandbox probe: %v\n", err)
			os.Exit(1)
		}
		os.Exit(0)
	}
	if mode == "exec" {
		if err := runLinuxSandboxInit(); err != nil {
			_, _ = fmt.Fprintf(os.Stderr, "linux-sandbox init: %v\n", err)
			os.Exit(1)
		}
	}
}

func probeLinuxSandboxInit() error {
	return syscall.Mount("", "/", "", syscall.MS_PRIVATE|syscall.MS_REC, "")
}

func runLinuxSandboxInit() error {
	rawCfgPath := strings.TrimSpace(os.Getenv(sandboxConfigEnvKey))
	if rawCfgPath == "" {
		return errors.New("missing sandbox config path")
	}
	cfgPath := filepath.Clean(rawCfgPath)
	if !filepath.IsAbs(cfgPath) {
		return errors.New("sandbox config path must be absolute")
	}
	cfgRoot, err := os.OpenRoot(filepath.Dir(cfgPath))
	if err != nil {
		return fmt.Errorf("open sandbox config dir: %w", err)
	}
	defer func() { _ = cfgRoot.Close() }()
	cfgBase := filepath.Base(cfgPath)
	raw, err := cfgRoot.ReadFile(cfgBase)
	if err != nil {
		return fmt.Errorf("read sandbox config: %w", err)
	}
	_ = cfgRoot.Remove(cfgBase)
	var payload linuxSandboxPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return fmt.Errorf("decode sandbox config: %w", err)
	}
	if len(payload.Argv) == 0 {
		return errors.New("empty sandbox argv")
	}
	if err := setupLinuxMountNamespace(payload); err != nil {
		return err
	}
	if payload.Dir != "" {
		if err := os.Chdir(payload.Dir); err != nil {
			return fmt.Errorf("chdir %q: %w", payload.Dir, err)
		}
	}
	env := stripSandboxEnv(payload.Env)
	binary, err := lookupBinaryInEnv(payload.Argv[0], env)
	if err != nil {
		return fmt.Errorf("resolve executable %q: %w", payload.Argv[0], err)
	}
	return syscall.Exec(binary, payload.Argv, env) //nolint:gosec // sandbox init executes the validated workload binary inside the isolated namespace
}

func setupLinuxMountNamespace(payload linuxSandboxPayload) error {
	if err := syscall.Mount("", "/", "", syscall.MS_PRIVATE|syscall.MS_REC, ""); err != nil {
		return fmt.Errorf("make root mount private: %w", err)
	}
	if payload.MountProc {
		if err := syscall.Mount("proc", "/proc", "proc", syscall.MS_NOSUID|syscall.MS_NODEV|syscall.MS_NOEXEC, ""); err != nil {
			return fmt.Errorf("mount proc: %w", err)
		}
	}
	for _, roPath := range payload.ReadOnlyBindPaths {
		if err := bindMountReadOnly(roPath); err != nil {
			return fmt.Errorf("read-only bind mount %q: %w", roPath, err)
		}
	}
	for _, bind := range payload.MaskedRoots {
		if err := isolateMaskedRoot(bind); err != nil {
			return fmt.Errorf("isolate masked root %q: %w", bind.Root, err)
		}
	}
	for _, hidden := range payload.HiddenHostPaths {
		if err := maskHostPath(hidden); err != nil {
			return fmt.Errorf("mask host path %q: %w", hidden, err)
		}
	}
	return nil
}

type stagedBindMount struct {
	target    string
	stagePath string
	isDir     bool
}

func createBindMountpoint(path string, isDir bool) error {
	if isDir {
		return os.MkdirAll(path, 0o700)
	}
	cleanPath := filepath.Clean(path)
	if !filepath.IsAbs(cleanPath) {
		return fmt.Errorf("bind mountpoint %q must be absolute", path)
	}
	if err := os.MkdirAll(filepath.Dir(cleanPath), 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(cleanPath, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	return f.Close()
}

func isolateMaskedRoot(bind MaskedRootBind) error {
	info, err := os.Stat(bind.Root)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("masked root %q is not a directory", bind.Root)
	}
	if len(bind.AllowedPaths) == 0 {
		return maskSinglePath(bind.Root, true)
	}
	stageBase, staged, cleanupStage, err := stageAllowedPaths(bind.Root, bind.AllowedPaths)
	if err != nil {
		return err
	}
	defer cleanupStage()
	if err := syscall.Mount("tmpfs", bind.Root, "tmpfs", syscall.MS_NOSUID|syscall.MS_NODEV|syscall.MS_NOEXEC, "size=65536,mode=0755"); err != nil {
		return fmt.Errorf("mount tmpfs on %q: %w", bind.Root, err)
	}
	for _, item := range staged {
		if err := createBindMountpoint(item.target, item.isDir); err != nil {
			return fmt.Errorf("create mountpoint %q: %w", item.target, err)
		}
		flags := uintptr(syscall.MS_BIND)
		if item.isDir {
			flags |= syscall.MS_REC
		}
		if err := syscall.Mount(item.stagePath, item.target, "", flags, ""); err != nil {
			return fmt.Errorf("bind-mount %q from %q: %w", item.target, stageBase, err)
		}
	}
	if err := syscall.Mount("", bind.Root, "", syscall.MS_REMOUNT|syscall.MS_RDONLY|syscall.MS_NOSUID|syscall.MS_NODEV|syscall.MS_NOEXEC, ""); err != nil {
		return fmt.Errorf("remount %q read-only: %w", bind.Root, err)
	}
	return nil
}

func stageAllowedPaths(root string, allowedPaths []string) (string, []stagedBindMount, func(), error) {
	stageBase, err := os.MkdirTemp("", ".chef-mask-stage-*")
	if err != nil {
		return "", nil, nil, fmt.Errorf("create staging dir: %w", err)
	}
	if strings.HasPrefix(stageBase, root+"/") {
		_ = os.RemoveAll(stageBase)
		return "", nil, nil, fmt.Errorf("staging dir %q is inside masked root %q", stageBase, root)
	}
	staged := make([]stagedBindMount, 0, len(allowedPaths))
	cleanup := func() {
		for _, s := range slices.Backward(staged) {
			_ = syscall.Unmount(s.stagePath, syscall.MNT_DETACH)
		}
		_ = os.RemoveAll(stageBase)
	}
	for idx, allowed := range allowedPaths {
		info, statErr := os.Stat(allowed)
		if statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			cleanup()
			return "", nil, nil, statErr
		}
		isDir := info.IsDir()
		stagePath := filepath.Join(stageBase, strconv.Itoa(idx))
		if err := createBindMountpoint(stagePath, isDir); err != nil {
			cleanup()
			return "", nil, nil, err
		}
		flags := uintptr(syscall.MS_BIND)
		if isDir {
			flags |= syscall.MS_REC
		}
		if err := syscall.Mount(allowed, stagePath, "", flags, ""); err != nil {
			cleanup()
			return "", nil, nil, fmt.Errorf("stage bind-mount %q: %w", allowed, err)
		}
		staged = append(staged, stagedBindMount{target: allowed, stagePath: stagePath, isDir: isDir})
	}
	return stageBase, staged, cleanup, nil
}

func bindMountReadOnly(target string) error {
	if _, err := os.Stat(target); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if err := syscall.Mount(target, target, "", syscall.MS_BIND|syscall.MS_REC, ""); err != nil {
		return err
	}
	var st syscall.Statfs_t
	remountFlags := uintptr(syscall.MS_BIND | syscall.MS_REMOUNT | syscall.MS_RDONLY | syscall.MS_REC)
	if err := syscall.Statfs(target, &st); err == nil && st.Flags >= 0 {
		remountFlags |= preserveMountFlags(uint64(st.Flags))
	}
	if err := syscall.Mount("", target, "", remountFlags, ""); err != nil {
		// Retry with common unprivileged flags if the parent mount carries
		// locked nosuid/nodev flags not reflected in Statfs.
		fallback := uintptr(syscall.MS_BIND | syscall.MS_REMOUNT | syscall.MS_RDONLY | syscall.MS_NOSUID | syscall.MS_NODEV | syscall.MS_REC)
		if err2 := syscall.Mount("", target, "", fallback, ""); err2 != nil {
			return err
		}
	}
	return nil
}

func preserveMountFlags(statfsFlags uint64) uintptr {
	var flags uintptr
	if statfsFlags&syscall.MS_NOSUID != 0 {
		flags |= syscall.MS_NOSUID
	}
	if statfsFlags&syscall.MS_NODEV != 0 {
		flags |= syscall.MS_NODEV
	}
	if statfsFlags&syscall.MS_NOEXEC != 0 {
		flags |= syscall.MS_NOEXEC
	}
	if statfsFlags&syscall.MS_NOATIME != 0 {
		flags |= syscall.MS_NOATIME
	}
	if statfsFlags&syscall.MS_RELATIME != 0 {
		flags |= syscall.MS_RELATIME
	}
	return flags
}

func maskHostPath(target string) error {
	info, err := os.Stat(target)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if err := maskSinglePath(target, info.IsDir()); err != nil {
		return err
	}
	resolved, err := filepath.EvalSymlinks(target)
	if err == nil && resolved != target {
		if rInfo, statErr := os.Stat(resolved); statErr == nil {
			return maskSinglePath(resolved, rInfo.IsDir())
		}
	}
	return nil
}

func maskSinglePath(target string, isDir bool) error {
	if isDir {
		return syscall.Mount("tmpfs", target, "tmpfs", syscall.MS_RDONLY|syscall.MS_NOSUID|syscall.MS_NODEV|syscall.MS_NOEXEC, "size=4096,mode=0555")
	}
	return syscall.Mount("/dev/null", target, "", syscall.MS_BIND, "")
}

func stripSandboxEnv(env []string) []string {
	out := make([]string, 0, len(env))
	for _, entry := range env {
		if strings.HasPrefix(entry, sandboxInitEnvKey+"=") || strings.HasPrefix(entry, sandboxConfigEnvKey+"=") {
			continue
		}
		out = append(out, entry)
	}
	return out
}

func lookupBinaryInEnv(name string, env []string) (string, error) {
	if strings.ContainsRune(name, os.PathSeparator) {
		return name, nil
	}
	for _, entry := range env {
		if after, ok := strings.CutPrefix(entry, "PATH="); ok {
			pathVal := after
			for _, dir := range filepath.SplitList(pathVal) {
				if dir == "" {
					continue
				}
				candidate := filepath.Join(dir, name)
				info, err := os.Stat(candidate)
				if err == nil && !info.IsDir() && info.Mode()&0o111 != 0 {
					return candidate, nil
				}
			}
		}
	}
	return "", exec.ErrNotFound
}
