package runtime

import (
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/sigstoreverify"
	"github.com/moby/moby/api/types/mount"
)

var (
	// ErrImageNotPinned indicates that a moby-rootless attempt specified an
	// image without an immutable @sha256:... digest reference.
	ErrImageNotPinned = errors.New("runtime: container image must be pinned by immutable sha256 digest")

	// ErrImageUnverified indicates that offline Sigstore attestation
	// verification failed or was missing for a container image.
	ErrImageUnverified = errors.New("runtime: container image failed offline Sigstore verification")

	// ErrImageExpired indicates that a container image exceeds the configured
	// PlatformPolicy maximum image age.
	ErrImageExpired = errors.New("runtime: container image exceeds maximum allowed age")

	// ErrRootfulDaemonRejected indicates that the configured Moby daemon is
	// rootful or does not expose rootless Linux cgroup v2 isolation.
	ErrRootfulDaemonRejected = errors.New("runtime: moby-rootless refused rootful or non-rootless daemon")
)

const (
	// Class A Linux default rootful Docker daemon socket path under /var/run.
	// source: https://docs.docker.com/engine/security/rootless/
	// checked: 2026-12-31
	rootfulDockerSockVar = "/var/run/docker.sock"

	// Class A Linux default rootful Docker daemon socket path under /run.
	// source: https://docs.docker.com/engine/security/rootless/
	// checked: 2026-12-31
	rootfulDockerSockRun = "/run/docker.sock"

	// Class A OCI seccomp default deny action returning EPERM for unlisted syscalls.
	// source: https://github.com/opencontainers/runtime-spec/blob/main/config-linux.md#seccomp
	// checked: 2026-12-31
	seccompActionErrno = "SCMP_ACT_ERRNO"

	// Class A OCI seccomp allow action for explicitly permitted syscalls.
	// source: https://github.com/opencontainers/runtime-spec/blob/main/config-linux.md#seccomp
	// checked: 2026-12-31
	seccompActionAllow = "SCMP_ACT_ALLOW"

	// Class A container /tmp tmpfs mount options preventing suid and device nodes.
	// source: https://docs.docker.com/engine/storage/tmpfs/
	// checked: 2026-12-31
	mobyTmpfsOptions = "rw,nosuid,nodev,size=64m"
)

// ParsePinnedImageRef validates that raw is an immutable digest-pinned OCI
// image reference ("<name>@sha256:<64-lowercase-hex>") and rejects tag-only or
// malformed references.
func ParsePinnedImageRef(raw string) (ref string, digest string, err error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", "", fmt.Errorf("%w: empty image reference", ErrImageNotPinned)
	}
	if strings.ContainsAny(trimmed, " \t\r\n\x00") {
		return "", "", fmt.Errorf("%w: image reference contains whitespace or control characters", ErrImageNotPinned)
	}
	name, dg, found := strings.Cut(trimmed, "@")
	if !found || strings.TrimSpace(name) == "" {
		return "", "", fmt.Errorf("%w: %q is missing @sha256 digest", ErrImageNotPinned, trimmed)
	}
	if !sigstoreverify.IsValidSHA256Digest(dg) {
		return "", "", fmt.Errorf("%w: invalid sha256 digest %q in %q", ErrImageNotPinned, dg, trimmed)
	}
	return trimmed, dg, nil
}

// ValidateImageAge enforces the positive maximum age in days against buildTime
// using the injected current time.
func ValidateImageAge(buildTime time.Time, maxAgeDays int64, now time.Time) error {
	if maxAgeDays <= 0 {
		return fmt.Errorf("%w: maximum image age days must be positive (got %d)", ErrImageExpired, maxAgeDays)
	}
	if buildTime.IsZero() {
		return fmt.Errorf("%w: verified image build timestamp is missing", ErrImageExpired)
	}
	maxAge := time.Duration(maxAgeDays) * 24 * time.Hour
	age := now.UTC().Sub(buildTime.UTC())
	if age > maxAge {
		return fmt.Errorf("%w: image built %s ago exceeds %d-day policy limit", ErrImageExpired, age.Round(time.Second), maxAgeDays)
	}
	return nil
}

// NormalizeRootlessHost validates that host points to a local Unix domain
// socket and refuses well-known rootful Docker daemon sockets or remote URLs.
func NormalizeRootlessHost(host string) (string, error) {
	if strings.ContainsAny(host, "\x00\r\n") {
		return "", fmt.Errorf("%w: socket path contains control character", ErrRootfulDaemonRejected)
	}
	trimmed := strings.TrimSpace(host)
	if trimmed == "" {
		return "", fmt.Errorf("%w: rootless moby socket path is required", ErrRootfulDaemonRejected)
	}
	var sockPath string
	if strings.Contains(trimmed, "://") {
		if !strings.HasPrefix(trimmed, "unix://") {
			return "", fmt.Errorf("%w: only local unix:// sockets are permitted (got %q)", ErrRootfulDaemonRejected, trimmed)
		}
		sockPath = strings.TrimPrefix(trimmed, "unix://")
	} else {
		sockPath = trimmed
	}
	if !filepath.IsAbs(sockPath) {
		return "", fmt.Errorf("%w: socket path %q must be absolute", ErrRootfulDaemonRejected, sockPath)
	}
	cleaned := filepath.Clean(sockPath)
	if cleaned == rootfulDockerSockVar || cleaned == rootfulDockerSockRun {
		return "", fmt.Errorf("%w: refusing rootful docker socket %q", ErrRootfulDaemonRejected, cleaned)
	}
	return "unix://" + cleaned, nil
}

// ValidateRootlessDaemonInfo verifies that the connected Moby daemon is Linux,
// uses cgroup v2, and advertises the rootless security option.
func ValidateRootlessDaemonInfo(osType, cgroupVersion string, securityOptions []string) error {
	if !strings.EqualFold(strings.TrimSpace(osType), "linux") {
		return fmt.Errorf("%w: daemon OS type %q is not linux", ErrRootfulDaemonRejected, osType)
	}
	if strings.TrimSpace(cgroupVersion) != "2" {
		return fmt.Errorf("%w: daemon cgroup version %q is not cgroup v2", ErrRootfulDaemonRejected, cgroupVersion)
	}
	for _, opt := range securityOptions {
		norm := strings.ToLower(strings.TrimSpace(opt))
		if norm == "rootless" || norm == "name=rootless" || strings.HasPrefix(norm, "name=rootless,") {
			return nil
		}
	}
	return fmt.Errorf("%w: daemon security options %v do not include rootless", ErrRootfulDaemonRejected, securityOptions)
}

func pathsOverlap(a, b string) bool {
	ca := filepath.Clean(a)
	cb := filepath.Clean(b)
	if ca == cb {
		return true
	}
	if ca == "/" || cb == "/" {
		return true
	}
	return strings.HasPrefix(ca, cb+"/") || strings.HasPrefix(cb, ca+"/")
}

func ensureNotHidden(label, candidate string, hidden []string) error {
	for _, h := range hidden {
		if pathsOverlap(candidate, h) {
			return fmt.Errorf("runtime: %s %q overlaps hidden host path %q", label, candidate, h)
		}
	}
	return nil
}

// BuildContainerMounts constructs explicit bind mounts for workspace, allowed
// trust-tiered cache directories, read-only toolchain roots, and optional
// per-attempt read-only secret directories while refusing any mount that would
// expose a hidden host credential or foreign cache path.
func BuildContainerMounts(workspace string, maskedRoots []MaskedRootBind, readOnlyPaths, hiddenHostPaths []string, secretDir string) ([]mount.Mount, error) {
	wsClean := filepath.Clean(strings.TrimSpace(workspace))
	if wsClean == "" || !filepath.IsAbs(wsClean) {
		return nil, errors.New("runtime: moby-rootless requires an absolute workspace path")
	}
	hidden, err := validateAbsolutePaths("hidden host path", hiddenHostPaths)
	if err != nil {
		return nil, err
	}
	if err := ensureNotHidden("workspace", wsClean, hidden); err != nil {
		return nil, err
	}
	mounts := []mount.Mount{
		{
			Type:     mount.TypeBind,
			Source:   wsClean,
			Target:   wsClean,
			ReadOnly: false,
		},
	}
	seenTargets := map[string]int{wsClean: 0}

	validatedMasks, err := validateMaskedRootBinds(maskedRoots)
	if err != nil {
		return nil, err
	}
	for _, bind := range validatedMasks {
		for _, allowed := range bind.AllowedPaths {
			if err := ensureNotHidden("cache mount", allowed, hidden); err != nil {
				return nil, err
			}
			if _, dup := seenTargets[allowed]; dup {
				continue
			}
			seenTargets[allowed] = len(mounts)
			mounts = append(mounts, mount.Mount{
				Type:     mount.TypeBind,
				Source:   allowed,
				Target:   allowed,
				ReadOnly: false,
			})
		}
	}

	mounts, err = appendReadOnlyMounts(mounts, seenTargets, hidden, readOnlyPaths)
	if err != nil {
		return nil, err
	}
	return appendSecretDirMount(mounts, seenTargets, hidden, secretDir)
}

func appendReadOnlyMounts(mounts []mount.Mount, seenTargets map[string]int, hidden, readOnlyPaths []string) ([]mount.Mount, error) {
	roPaths, err := validateAbsolutePaths("read-only bind path", readOnlyPaths)
	if err != nil {
		return nil, err
	}
	for _, ro := range roPaths {
		if err := ensureNotHidden("read-only mount", ro, hidden); err != nil {
			return nil, err
		}
		if idx, dup := seenTargets[ro]; dup {
			mounts[idx].ReadOnly = true
			continue
		}
		seenTargets[ro] = len(mounts)
		mounts = append(mounts, mount.Mount{
			Type:     mount.TypeBind,
			Source:   ro,
			Target:   ro,
			ReadOnly: true,
		})
	}
	return mounts, nil
}

func appendSecretDirMount(mounts []mount.Mount, seenTargets map[string]int, hidden []string, secretDir string) ([]mount.Mount, error) {
	trimmedSecret := strings.TrimSpace(secretDir)
	if trimmedSecret == "" {
		return mounts, nil
	}
	validatedSecret, err := validateAbsolutePaths("secret mount", []string{trimmedSecret})
	if err != nil {
		return nil, err
	}
	secClean := validatedSecret[0]
	if secClean == "/" || secClean == "/dev/shm" {
		return nil, fmt.Errorf("runtime: secret mount must be a per-attempt subdirectory, not shared root %q", secClean)
	}
	if err := ensureNotHidden("secret mount", secClean, hidden); err != nil {
		return nil, err
	}
	if idx, dup := seenTargets[secClean]; dup {
		mounts[idx].ReadOnly = true
		return mounts, nil
	}
	seenTargets[secClean] = len(mounts)
	return append(mounts, mount.Mount{
		Type:     mount.TypeBind,
		Source:   secClean,
		Target:   secClean,
		ReadOnly: true,
	}), nil
}

type ociSeccompSyscall struct {
	Names  []string `json:"names"`
	Action string   `json:"action"`
}

type ociSeccompProfile struct {
	DefaultAction string              `json:"defaultAction"`
	Architectures []string            `json:"architectures"`
	Syscalls      []ociSeccompSyscall `json:"syscalls"`
}

// DefaultRestrictiveSeccompProfile returns a compact OCI seccomp JSON profile
// that denies unlisted syscalls with EPERM and permits only standard
// unprivileged workload syscalls.
func DefaultRestrictiveSeccompProfile() string {
	allowed := []string{
		"accept", "accept4", "access", "arch_prctl", "bind", "brk", "capget",
		"chdir", "chmod", "chown", "clock_getres", "clock_gettime", "clock_nanosleep",
		"clone", "clone3", "close", "close_range", "connect", "copy_file_range",
		"dup", "dup2", "dup3", "epoll_create", "epoll_create1", "epoll_ctl",
		"epoll_pwait", "epoll_pwait2", "epoll_wait", "eventfd", "eventfd2",
		"execve", "execveat", "exit", "exit_group", "faccessat", "faccessat2",
		"fadvise64", "fallocate", "fchdir", "fchmod", "fchmodat", "fchown",
		"fchownat", "fcntl", "fdatasync", "fgetxattr", "flistxattr", "flock",
		"fork", "fstat", "fstatfs", "fsync", "ftruncate", "futex", "getcwd",
		"getdents", "getdents64", "getegid", "geteuid", "getgid", "getgroups",
		"getpeername", "getpgid", "getpgrp", "getpid", "getppid", "getrandom",
		"getresgid", "getresuid", "getrlimit", "getrusage", "getsid", "getsockname",
		"getsockopt", "gettid", "gettimeofday", "getuid", "ioctl", "kill", "lchown",
		"link", "linkat", "listen", "lseek", "lstat", "madvise", "memfd_create",
		"mkdir", "mkdirat", "mknod", "mknodat", "mmap", "mprotect", "mremap",
		"munmap", "nanosleep", "newfstatat", "open", "openat", "openat2", "pause",
		"pipe", "pipe2", "poll", "ppoll", "prctl", "pread64", "preadv", "prlimit64",
		"pselect6", "pwrite64", "pwritev", "read", "readlink", "readlinkat", "readv",
		"recvfrom", "recvmmsg", "recvmsg", "rename", "renameat", "renameat2",
		"restart_syscall", "rmdir", "rseq", "rt_sigaction", "rt_sigpending",
		"rt_sigprocmask", "rt_sigqueueinfo", "rt_sigreturn", "rt_sigsuspend",
		"rt_sigtimedwait", "sched_getaffinity", "sched_yield", "select", "sendfile",
		"sendmmsg", "sendmsg", "sendto", "set_robust_list", "set_tid_address",
		"setgid", "setgroups", "setpgid", "setsid", "setsockopt", "setuid",
		"shutdown", "sigaltstack", "socket", "socketpair", "splice", "stat",
		"statfs", "statx", "symlink", "symlinkat", "sync", "tgkill", "time",
		"tkill", "truncate", "umask", "uname", "unlink", "unlinkat", "utime",
		"utimensat", "utimes", "vfork", "wait4", "waitid", "write", "writev",
	}
	slices.Sort(allowed)
	prof := ociSeccompProfile{
		DefaultAction: seccompActionErrno,
		Architectures: []string{"SCMP_ARCH_X86_64", "SCMP_ARCH_AARCH64"},
		Syscalls: []ociSeccompSyscall{
			{Names: allowed, Action: seccompActionAllow},
		},
	}
	raw, _ := json.Marshal(prof)
	return string(raw)
}
