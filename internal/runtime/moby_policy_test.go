package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestParsePinnedImageRef(t *testing.T) {
	t.Parallel()
	const validDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	ref, dg, err := ParsePinnedImageRef("ghcr.io/groeponline/runner:v1@" + validDigest)
	if err != nil {
		t.Fatalf("ParsePinnedImageRef valid: %v", err)
	}
	if dg != validDigest || !strings.HasSuffix(ref, "@"+validDigest) {
		t.Fatalf("got ref=%q dg=%q", ref, dg)
	}

	for _, bad := range []string{
		"",
		"ghcr.io/groeponline/runner:latest",
		"ghcr.io/groeponline/runner",
		"@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
		"ghcr.io/groeponline/runner@sha256:not-a-valid-hex-digest",
		"ghcr.io/groeponline/runner@" + strings.ToUpper(validDigest),
		"ghcr.io/groeponline/runner @" + validDigest,
	} {
		if _, _, err := ParsePinnedImageRef(bad); !errors.Is(err, ErrImageNotPinned) {
			t.Errorf("ParsePinnedImageRef(%q) err=%v, want ErrImageNotPinned", bad, err)
		}
	}
}

func TestValidateImageAge(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)

	if err := ValidateImageAge(now.Add(-6*24*time.Hour), 7, now); err != nil {
		t.Fatalf("fresh image rejected: %v", err)
	}
	if err := ValidateImageAge(now.Add(-7*24*time.Hour), 7, now); err != nil {
		t.Fatalf("exact boundary image rejected: %v", err)
	}
	if err := ValidateImageAge(now.Add(-7*24*time.Hour-time.Second), 7, now); !errors.Is(err, ErrImageExpired) {
		t.Fatalf("expired image err=%v, want ErrImageExpired", err)
	}
	if err := ValidateImageAge(time.Time{}, 7, now); !errors.Is(err, ErrImageExpired) {
		t.Fatalf("zero buildTime err=%v, want ErrImageExpired", err)
	}
	if err := ValidateImageAge(now.Add(-time.Hour), 0, now); !errors.Is(err, ErrImageExpired) {
		t.Fatalf("zero maxAgeDays err=%v, want ErrImageExpired", err)
	}
}

func TestNormalizeRootlessHost(t *testing.T) {
	t.Parallel()

	got, err := NormalizeRootlessHost("/run/user/1000/docker.sock")
	if err != nil || got != "unix:///run/user/1000/docker.sock" {
		t.Fatalf("NormalizeRootlessHost plain path = (%q, %v)", got, err)
	}
	got, err = NormalizeRootlessHost("unix:///run/user/1000/docker.sock")
	if err != nil || got != "unix:///run/user/1000/docker.sock" {
		t.Fatalf("NormalizeRootlessHost unix:// = (%q, %v)", got, err)
	}

	for _, bad := range []string{
		"",
		"/var/run/docker.sock",
		"unix:///var/run/docker.sock",
		"/run/docker.sock",
		"unix:///run/docker.sock",
		"/var/run/../run/docker.sock",
		"tcp://127.0.0.1:2375",
		"http://localhost:2375",
		"relative/docker.sock",
		"/run/user/1000/docker.sock\n",
	} {
		if _, err := NormalizeRootlessHost(bad); !errors.Is(err, ErrRootfulDaemonRejected) {
			t.Errorf("NormalizeRootlessHost(%q) err=%v, want ErrRootfulDaemonRejected", bad, err)
		}
	}
}

func TestValidateRootlessDaemonInfo(t *testing.T) {
	t.Parallel()

	if err := ValidateRootlessDaemonInfo("linux", "2", []string{"name=seccomp,profile=builtin", "name=rootless"}); err != nil {
		t.Fatalf("valid rootless info rejected: %v", err)
	}
	if err := ValidateRootlessDaemonInfo("linux", "2", []string{"rootless"}); err != nil {
		t.Fatalf("plain rootless option rejected: %v", err)
	}
	if err := ValidateRootlessDaemonInfo("linux", "2", []string{"name=seccomp,profile=builtin"}); !errors.Is(err, ErrRootfulDaemonRejected) {
		t.Fatalf("missing rootless security option err=%v, want ErrRootfulDaemonRejected", err)
	}
	if err := ValidateRootlessDaemonInfo("linux", "1", []string{"name=rootless"}); !errors.Is(err, ErrRootfulDaemonRejected) {
		t.Fatalf("cgroup v1 err=%v, want ErrRootfulDaemonRejected", err)
	}
	if err := ValidateRootlessDaemonInfo("windows", "2", []string{"name=rootless"}); !errors.Is(err, ErrRootfulDaemonRejected) {
		t.Fatalf("non-linux err=%v, want ErrRootfulDaemonRejected", err)
	}
}

func TestBuildContainerMountsAndCredentialHiding(t *testing.T) {
	t.Parallel()

	mounts, err := BuildContainerMounts(
		"/tmp/ws/att1",
		[]MaskedRootBind{
			{
				Root:         "/var/cache/chef",
				AllowedPaths: []string{"/var/cache/chef/repo-a/go"},
			},
		},
		[]string{"/opt/toolchains/go"},
		[]string{"/etc/chef-runner/node.jwt", "/etc/chef-runner/dpop.pem"},
		"",
	)
	if err != nil {
		t.Fatalf("BuildContainerMounts: %v", err)
	}
	if len(mounts) != 3 {
		t.Fatalf("len(mounts) = %d, want 3: %+v", len(mounts), mounts)
	}
	if mounts[0].Target != "/tmp/ws/att1" || mounts[0].ReadOnly {
		t.Fatalf("unexpected workspace mount: %+v", mounts[0])
	}
	if mounts[1].Target != "/var/cache/chef/repo-a/go" || mounts[1].ReadOnly {
		t.Fatalf("unexpected cache mount: %+v", mounts[1])
	}
	if mounts[2].Target != "/opt/toolchains/go" || !mounts[2].ReadOnly {
		t.Fatalf("unexpected toolchain mount: %+v", mounts[2])
	}

	// Refuse mount overlapping a hidden credential path.
	if _, err := BuildContainerMounts("/etc/chef-runner", nil, nil, []string{"/etc/chef-runner/node.jwt"}, ""); err == nil {
		t.Fatal("expected workspace overlapping hidden host path to fail")
	}
	if _, err := BuildContainerMounts("/tmp/ws/att1", nil, []string{"/etc/chef-runner"}, []string{"/etc/chef-runner/node.jwt"}, ""); err == nil {
		t.Fatal("expected read-only mount overlapping hidden host path to fail")
	}
}

func TestBuildContainerMountsSecretDirReadOnlyAndValidation(t *testing.T) {
	t.Parallel()

	secretDir := "/dev/shm/chef-secrets-att1-abc123"
	mounts, err := BuildContainerMounts(
		"/tmp/ws/att1",
		nil,
		[]string{"/opt/toolchains/go"},
		[]string{"/etc/chef-runner/node.jwt"},
		secretDir,
	)
	if err != nil {
		t.Fatalf("BuildContainerMounts with secretDir: %v", err)
	}
	if len(mounts) != 3 {
		t.Fatalf("len(mounts) = %d, want 3: %+v", len(mounts), mounts)
	}
	secMount := mounts[2]
	if secMount.Source != secretDir || secMount.Target != secretDir || !secMount.ReadOnly {
		t.Fatalf("unexpected secretDir mount: %+v", secMount)
	}

	// Reject SecretDir overlapping HiddenHostPaths.
	if _, err := BuildContainerMounts("/tmp/ws/att1", nil, nil, []string{"/etc/chef-runner/node.jwt"}, "/etc/chef-runner"); err == nil {
		t.Fatal("expected secretDir overlapping hidden host path to fail")
	}
	if _, err := BuildContainerMounts("/tmp/ws/att1", nil, nil, []string{"/dev/shm/chef-secrets-att1-abc123/tok"}, secretDir); err == nil {
		t.Fatal("expected secretDir containing hidden host path to fail")
	}
	// Reject shared parent tmpfs roots.
	if _, err := BuildContainerMounts("/tmp/ws/att1", nil, nil, nil, "/dev/shm"); err == nil {
		t.Fatal("expected shared /dev/shm secretDir to fail")
	}
	if _, err := BuildContainerMounts("/tmp/ws/att1", nil, nil, nil, "/"); err == nil {
		t.Fatal("expected root / secretDir to fail")
	}
	if _, err := BuildContainerMounts("/tmp/ws/att1", nil, nil, nil, "relative/secrets"); err == nil {
		t.Fatal("expected relative secretDir to fail")
	}
}

func TestDefaultRestrictiveSeccompProfileIsValidJSON(t *testing.T) {
	t.Parallel()
	raw := DefaultRestrictiveSeccompProfile()
	var parsed ociSeccompProfile
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		t.Fatalf("invalid seccomp JSON: %v", err)
	}
	if parsed.DefaultAction != seccompActionErrno {
		t.Fatalf("defaultAction = %q, want %q", parsed.DefaultAction, seccompActionErrno)
	}
	if len(parsed.Syscalls) == 0 || len(parsed.Syscalls[0].Names) == 0 {
		t.Fatal("expected non-empty syscall allowlist")
	}
}

func TestCollectHiddenHostPathsAndHeartbeatCachedImagesValidation(t *testing.T) {
	t.Parallel()
	paths := CollectHiddenHostPaths("", "  ", "/etc/chef/token", "/etc/chef/../chef/token", "/etc/chef/key.pem")
	if len(paths) != 2 || paths[0] != "/etc/chef/token" || paths[1] != "/etc/chef/key.pem" {
		t.Fatalf("CollectHiddenHostPaths = %v", paths)
	}

	validDigest := "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	hb := Heartbeat{
		Capacity:           Capacity{CPUMillis: 1000, MemoryBytes: 1024},
		AvailableSlots:     1,
		CachedImageDigests: []string{validDigest},
	}
	if err := hb.validate(); err != nil {
		t.Fatalf("valid heartbeat failed: %v", err)
	}
	hb.CachedImageDigests = []string{"not-a-digest"}
	if err := hb.validate(); err == nil {
		t.Fatal("expected invalid digest to fail heartbeat validation")
	}
	hb.CachedImageDigests = make([]string, heartbeatMaxCachedImages+1)
	for i := range hb.CachedImageDigests {
		hb.CachedImageDigests[i] = validDigest
	}
	if err := hb.validate(); err == nil {
		t.Fatal("expected >64 cached digests to fail heartbeat validation")
	}
}

func TestBuildContainerMountsEnforcesReadOnlyOnCacheConflict(t *testing.T) {
	t.Parallel()

	conflictPath := "/var/cache/chef/repo-a/toolchain"
	mounts, err := BuildContainerMounts(
		"/tmp/ws/att1",
		[]MaskedRootBind{
			{
				Root:         "/var/cache/chef",
				AllowedPaths: []string{conflictPath, "/var/cache/chef/repo-a/go"},
			},
		},
		[]string{conflictPath, "/opt/toolchains/go"},
		nil,
		"",
	)
	if err != nil {
		t.Fatalf("BuildContainerMounts: %v", err)
	}
	if len(mounts) != 4 {
		t.Fatalf("len(mounts) = %d, want 4: %+v", len(mounts), mounts)
	}
	var matched int
	for _, m := range mounts {
		if m.Target == conflictPath {
			matched++
			if !m.ReadOnly {
				t.Fatalf("conflicting mount %q stayed ReadOnly=false, want ReadOnly=true", conflictPath)
			}
		}
	}
	if matched != 1 {
		t.Fatalf("expected exactly 1 mount for %q, got %d", conflictPath, matched)
	}
}

type stubWarmImageDriver struct {
	name    string
	digests []string
	err     error
}

func (s stubWarmImageDriver) Name() string         { return s.name }
func (s stubWarmImageDriver) Supports(string) bool { return false }
func (s stubWarmImageDriver) Prepare(context.Context, SandboxRequest) (*SandboxSpec, error) {
	return nil, ErrUnsupportedIsolationClass
}
func (s stubWarmImageDriver) CachedImageDigests(context.Context) ([]string, error) {
	return s.digests, s.err
}

func TestSandboxRegistryCachedImageDigestsPartialErrors(t *testing.T) {
	t.Parallel()

	const (
		digestA = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		digestB = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	)
	errDrv := errors.New("secondary daemon unreachable")

	reg, err := NewSandboxRegistry(
		stubWarmImageDriver{name: "drv-1", digests: []string{digestB}},
		stubWarmImageDriver{name: "drv-2", err: errDrv},
		stubWarmImageDriver{name: "drv-3", digests: []string{digestA, digestB}},
	)
	if err != nil {
		t.Fatalf("NewSandboxRegistry: %v", err)
	}

	got, err := reg.CachedImageDigests(context.Background())
	if !errors.Is(err, errDrv) {
		t.Fatalf("CachedImageDigests err = %v, want errors.Is(_, %v)", err, errDrv)
	}
	want := []string{digestA, digestB}
	if !slices.Equal(got, want) {
		t.Fatalf("CachedImageDigests = %v, want %v", got, want)
	}

	hb := Heartbeat{}
	if err := attachHeartbeatCachedImages(context.Background(), &hb, reg.CachedImageDigests, time.Second); !errors.Is(err, errDrv) {
		t.Fatalf("attachHeartbeatCachedImages err = %v, want errors.Is(_, %v)", err, errDrv)
	}
	if !slices.Equal(hb.CachedImageDigests, want) {
		t.Fatalf("hb.CachedImageDigests = %v, want %v", hb.CachedImageDigests, want)
	}
}
