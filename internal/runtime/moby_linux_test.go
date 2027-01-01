//go:build linux

package runtime

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/image"
	"github.com/moby/moby/api/types/system"
	"github.com/moby/moby/client"
)

type mobyTestClock struct{ now time.Time }

func (c mobyTestClock) Now() time.Time { return c.now }

type fakeMobyAPI struct {
	mu           sync.Mutex
	info         system.Info
	infoErr      error
	images       map[string]image.InspectResponse
	imageList    []image.Summary
	createdOpts  []client.ContainerCreateOptions
	startedIDs   []string
	killedIDs    []string
	removedIDs   []string
	stdoutData   string
	stderrData   string
	exitCode     int64
	waitBlockCh  chan struct{}
	waitErr      error
	containerSeq int
}

func newHealthyRootlessFakeMoby() *fakeMobyAPI {
	return &fakeMobyAPI{
		info: system.Info{
			OSType:          "linux",
			CgroupVersion:   "2",
			SecurityOptions: []string{"name=seccomp,profile=builtin", "name=rootless"},
		},
		images: make(map[string]image.InspectResponse),
	}
}

func (f *fakeMobyAPI) Info(_ context.Context, _ client.InfoOptions) (client.SystemInfoResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.infoErr != nil {
		return client.SystemInfoResult{}, f.infoErr
	}
	return client.SystemInfoResult{Info: f.info}, nil
}

func (f *fakeMobyAPI) ImageInspect(_ context.Context, imageID string, _ ...client.ImageInspectOption) (client.ImageInspectResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	resp, ok := f.images[imageID]
	if !ok {
		return client.ImageInspectResult{}, errors.New("image not found")
	}
	return client.ImageInspectResult{InspectResponse: resp}, nil
}

func (f *fakeMobyAPI) ImageList(_ context.Context, _ client.ImageListOptions) (client.ImageListResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return client.ImageListResult{Items: append([]image.Summary(nil), f.imageList...)}, nil
}

func (f *fakeMobyAPI) ImagePull(_ context.Context, _ string, _ client.ImagePullOptions) (client.ImagePullResponse, error) {
	return nil, errors.New("unexpected image pull in offline test")
}

func (f *fakeMobyAPI) ContainerCreate(_ context.Context, opts client.ContainerCreateOptions) (client.ContainerCreateResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.containerSeq++
	f.createdOpts = append(f.createdOpts, opts)
	return client.ContainerCreateResult{ID: "ctr_" + string(rune('a'+f.containerSeq-1))}, nil
}

func (f *fakeMobyAPI) ContainerList(_ context.Context, _ client.ContainerListOptions) (client.ContainerListResult, error) {
	return client.ContainerListResult{}, nil
}

func (f *fakeMobyAPI) ContainerStart(_ context.Context, containerID string, _ client.ContainerStartOptions) (client.ContainerStartResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.startedIDs = append(f.startedIDs, containerID)
	return client.ContainerStartResult{}, nil
}

func (f *fakeMobyAPI) ContainerWait(ctx context.Context, _ string, _ client.ContainerWaitOptions) client.ContainerWaitResult {
	resCh := make(chan container.WaitResponse, 1)
	errCh := make(chan error, 1)
	f.mu.Lock()
	blockCh := f.waitBlockCh
	code := f.exitCode
	waitErr := f.waitErr
	f.mu.Unlock()
	go func() {
		if blockCh != nil {
			select {
			case <-blockCh:
			case <-ctx.Done():
				errCh <- ctx.Err()
				return
			}
		}
		if waitErr != nil {
			errCh <- waitErr
			return
		}
		resCh <- container.WaitResponse{StatusCode: code}
	}()
	return client.ContainerWaitResult{Result: resCh, Error: errCh}
}

func writeDockerLogFrame(buf *bytes.Buffer, streamType byte, data string) {
	if data == "" {
		return
	}
	var hdr [8]byte
	hdr[0] = streamType
	binary.BigEndian.PutUint32(hdr[4:], uint32(len(data)))
	buf.Write(hdr[:])
	buf.WriteString(data)
}

func (f *fakeMobyAPI) ContainerLogs(_ context.Context, _ string, _ client.ContainerLogsOptions) (client.ContainerLogsResult, error) {
	f.mu.Lock()
	outText := f.stdoutData
	errText := f.stderrData
	f.mu.Unlock()
	var buf bytes.Buffer
	writeDockerLogFrame(&buf, 1, outText)
	writeDockerLogFrame(&buf, 2, errText)
	return io.NopCloser(&buf), nil
}

func (f *fakeMobyAPI) ContainerKill(_ context.Context, containerID string, _ client.ContainerKillOptions) (client.ContainerKillResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.killedIDs = append(f.killedIDs, containerID)
	return client.ContainerKillResult{}, nil
}

func (f *fakeMobyAPI) ContainerRemove(_ context.Context, containerID string, _ client.ContainerRemoveOptions) (client.ContainerRemoveResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removedIDs = append(f.removedIDs, containerID)
	return client.ContainerRemoveResult{}, nil
}

func (f *fakeMobyAPI) Close() error { return nil }

func TestMobyRootlessDriverProbeAndRejections(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	// Rootful socket path rejected at construction.
	if _, err := NewMobyRootlessDriver(MobyRootlessConfig{Host: "/var/run/docker.sock"}); !errors.Is(err, ErrRootfulDaemonRejected) {
		t.Fatalf("rootful socket err=%v, want ErrRootfulDaemonRejected", err)
	}

	fake := newHealthyRootlessFakeMoby()
	drv, err := NewMobyRootlessDriver(MobyRootlessConfig{
		Host: "/run/user/1000/docker.sock",
		api:  fake,
	})
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}
	if err := drv.Probe(ctx); err != nil {
		t.Fatalf("healthy rootless Probe failed: %v", err)
	}

	// Non-rootless daemon rejected by Probe.
	fake.info.SecurityOptions = []string{"name=seccomp,profile=builtin"}
	if err := drv.Probe(ctx); !errors.Is(err, ErrRootfulDaemonRejected) {
		t.Fatalf("non-rootless Probe err=%v, want ErrRootfulDaemonRejected", err)
	}
}

func TestMobyRootlessDriverPrepareVerifyHardenExecuteCleanup(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	builtAt := now.Add(-2 * time.Hour)

	const (
		digest   = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		imageRef = "ghcr.io/groeponline/runner@" + digest
		issuer   = "https://token.actions.githubusercontent.example"
		repo     = "GroepOnline/Smart-load-orchestra"
		workflow = "GroepOnline/Smart-load-orchestra/.github/workflows/build.yml"
	)

	ca := newMobyTestSigstoreCA(t, builtAt)
	attDir := t.TempDir()
	bundle := ca.signBundle(t, digest, issuer, repo, workflow, builtAt)
	bundlePath := filepath.Join(attDir, strings.TrimPrefix(digest, "sha256:")+".sigstore.json")
	if err := os.WriteFile(bundlePath, bundle, 0o600); err != nil {
		t.Fatalf("write bundle: %v", err)
	}

	fake := newHealthyRootlessFakeMoby()
	fake.images[imageRef] = image.InspectResponse{
		ID:          digest,
		Created:     builtAt.Format(time.RFC3339),
		RepoDigests: []string{imageRef},
	}
	fake.stdoutData = "hello stdout\n"
	fake.stderrData = "hello stderr\n"
	fake.exitCode = 0

	drv, err := NewMobyRootlessDriver(MobyRootlessConfig{
		Host:                   "/run/user/1000/docker.sock",
		TrustedMaterial:        ca.trusted,
		AttestationDir:         attDir,
		ExpectedIssuer:         issuer,
		ExpectedRepo:           repo,
		ExpectedSignerWorkflow: workflow,
		PidsMax:                256,
		NetworkIsolated:        true,
		HiddenHostPaths:        []string{"/etc/chef-runner/node.jwt"},
		ReadOnlyBindPaths:      []string{"/opt/toolchains/go"},
		Clock:                  mobyTestClock{now: now},
		api:                    fake,
	})
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}

	req := SandboxRequest{
		AttemptID:             "att_moby_ok",
		IsolationClass:        string(domain.AdapterMobyRootless),
		IsolationSpec:         map[string]any{"image": imageRef},
		RunnerImageMaxAgeDays: 7,
		Argv:                  []string{"go", "test", "./..."},
		Dir:                   "/tmp/ws/att_moby_ok",
		Workspace:             "/tmp/ws/att_moby_ok",
		Env:                   []string{"PATH=/usr/bin:/bin"},
		Resources:             &domain.Resources{CPUMillis: 2000, MemoryBytes: 2 << 30},
		MaskedRoots: []MaskedRootBind{
			{Root: "/var/cache/chef", AllowedPaths: []string{"/var/cache/chef/tier-a"}},
		},
	}

	spec, err := drv.Prepare(ctx, req)
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if spec.ExecutorDigest == nil || *spec.ExecutorDigest != digest {
		t.Fatalf("ExecutorDigest = %v, want %q", spec.ExecutorDigest, digest)
	}
	if len(fake.createdOpts) != 1 {
		t.Fatalf("createdOpts len = %d, want 1", len(fake.createdOpts))
	}
	got := fake.createdOpts[0]
	if !got.HostConfig.ReadonlyRootfs || got.HostConfig.Privileged {
		t.Fatalf("unexpected rootfs/privileged: %+v", got.HostConfig)
	}
	if !slices.Equal(got.HostConfig.CapDrop, []string{"ALL"}) {
		t.Fatalf("CapDrop = %v, want [ALL]", got.HostConfig.CapDrop)
	}
	if !slices.Contains(got.HostConfig.SecurityOpt, "no-new-privileges:true") {
		t.Fatalf("SecurityOpt missing no-new-privileges: %v", got.HostConfig.SecurityOpt)
	}
	if got.HostConfig.NetworkMode != "none" || !got.Config.NetworkDisabled {
		t.Fatalf("network isolation not applied: mode=%q disabled=%v", got.HostConfig.NetworkMode, got.Config.NetworkDisabled)
	}
	if got.HostConfig.NanoCPUs != 2_000_000_000 || got.HostConfig.Memory != 2<<30 || got.HostConfig.MemorySwap != 2<<30 {
		t.Fatalf("unexpected resource limits: %+v", got.HostConfig.Resources)
	}
	if got.HostConfig.PidsLimit == nil || *got.HostConfig.PidsLimit != 256 {
		t.Fatalf("unexpected pids limit: %+v", got.HostConfig.PidsLimit)
	}

	var outBuf, errBuf bytes.Buffer
	code, err := spec.Execute(ctx, &outBuf, &errBuf)
	if err != nil || code != 0 {
		t.Fatalf("Execute = (%d, %v), want (0, nil)", code, err)
	}
	if outBuf.String() != "hello stdout\n" || errBuf.String() != "hello stderr\n" {
		t.Fatalf("streams stdout=%q stderr=%q", outBuf.String(), errBuf.String())
	}

	// Idempotent cleanup removes container exactly once.
	if err := spec.Cleanup(); err != nil {
		t.Fatalf("Cleanup 1: %v", err)
	}
	if err := spec.Cleanup(); err != nil {
		t.Fatalf("Cleanup 2: %v", err)
	}
	if len(fake.removedIDs) != 1 {
		t.Fatalf("removedIDs = %v, want exactly 1 removal", fake.removedIDs)
	}
}

func TestMobyRootlessDriverRejectsTagOnlyExpiredAndUnverifiedImages(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	oldBuiltAt := time.Now().UTC().Truncate(time.Second)
	now := oldBuiltAt.Add(10 * 24 * time.Hour)

	const (
		digest   = "sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
		imageRef = "ghcr.io/groeponline/runner@" + digest
		issuer   = "https://token.actions.githubusercontent.example"
		repo     = "GroepOnline/Smart-load-orchestra"
		workflow = "GroepOnline/Smart-load-orchestra/.github/workflows/build.yml"
	)

	ca := newMobyTestSigstoreCA(t, oldBuiltAt)
	attDir := t.TempDir()
	fake := newHealthyRootlessFakeMoby()
	fake.images[imageRef] = image.InspectResponse{
		ID:          digest,
		Created:     oldBuiltAt.Format(time.RFC3339),
		RepoDigests: []string{imageRef},
	}

	drv, err := NewMobyRootlessDriver(MobyRootlessConfig{
		Host:                   "/run/user/1000/docker.sock",
		TrustedMaterial:        ca.trusted,
		AttestationDir:         attDir,
		ExpectedIssuer:         issuer,
		ExpectedRepo:           repo,
		ExpectedSignerWorkflow: workflow,
		Clock:                  mobyTestClock{now: now},
		api:                    fake,
	})
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}

	baseReq := SandboxRequest{
		AttemptID:             "att_moby_neg",
		IsolationClass:        string(domain.AdapterMobyRootless),
		RunnerImageMaxAgeDays: 7,
		Argv:                  []string{"/bin/true"},
		Dir:                   "/tmp/ws/att_moby_neg",
		Workspace:             "/tmp/ws/att_moby_neg",
	}

	// 1. Tag-only image rejected.
	tagReq := baseReq
	tagReq.IsolationSpec = map[string]any{"image": "ghcr.io/groeponline/runner:latest"}
	if _, err := drv.Prepare(ctx, tagReq); !errors.Is(err, ErrImageNotPinned) {
		t.Fatalf("tag-only err=%v, want ErrImageNotPinned", err)
	}

	// 2. Missing attestation bundle rejected.
	unverifiedReq := baseReq
	unverifiedReq.IsolationSpec = map[string]any{"image": imageRef}
	if _, err := drv.Prepare(ctx, unverifiedReq); !errors.Is(err, ErrImageUnverified) {
		t.Fatalf("missing bundle err=%v, want ErrImageUnverified", err)
	}

	// 3. Valid attestation bundle for an expired image rejected by RunnerImageMaxAgeDays.
	bundle := ca.signBundle(t, digest, issuer, repo, workflow, oldBuiltAt)
	bundlePath := filepath.Join(attDir, strings.TrimPrefix(digest, "sha256:")+".sigstore.json")
	if err := os.WriteFile(bundlePath, bundle, 0o600); err != nil {
		t.Fatalf("write bundle: %v", err)
	}
	if _, err := drv.Prepare(ctx, unverifiedReq); !errors.Is(err, ErrImageExpired) {
		t.Fatalf("expired image err=%v, want ErrImageExpired", err)
	}
}

func TestMobyRootlessDriverCancelKillsContainerAndCachedImageDigestsBounded(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC().Truncate(time.Second)
	builtAt := now.Add(-time.Hour)
	const (
		digest   = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		digest2  = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
		digest3  = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
		imageRef = "ghcr.io/groeponline/runner@" + digest
		issuer   = "https://token.actions.githubusercontent.example"
		repo     = "GroepOnline/Smart-load-orchestra"
		workflow = "GroepOnline/Smart-load-orchestra/.github/workflows/build.yml"
	)

	ca := newMobyTestSigstoreCA(t, builtAt)
	attDir := t.TempDir()
	bundle := ca.signBundle(t, digest, issuer, repo, workflow, builtAt)
	if err := os.WriteFile(filepath.Join(attDir, strings.TrimPrefix(digest, "sha256:")+".sigstore.json"), bundle, 0o600); err != nil {
		t.Fatal(err)
	}

	fake := newHealthyRootlessFakeMoby()
	fake.images[imageRef] = image.InspectResponse{ID: digest, Created: builtAt.Format(time.RFC3339), RepoDigests: []string{imageRef}}
	fake.waitBlockCh = make(chan struct{})
	fake.imageList = []image.Summary{
		{ID: digest3, RepoDigests: []string{"ghcr.io/x/a@" + digest3}},
		{ID: digest, RepoDigests: []string{imageRef}},
		{ID: digest2, RepoDigests: []string{"ghcr.io/x/b@" + digest2, "ghcr.io/x/b@" + digest2}},
	}

	drv, err := NewMobyRootlessDriver(MobyRootlessConfig{
		Host:                   "/run/user/1000/docker.sock",
		TrustedMaterial:        ca.trusted,
		AttestationDir:         attDir,
		ExpectedIssuer:         issuer,
		ExpectedRepo:           repo,
		ExpectedSignerWorkflow: workflow,
		MaxCachedImages:        2,
		Clock:                  mobyTestClock{now: now},
		api:                    fake,
	})
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}

	// Verify bounded, sorted, deduplicated CachedImageDigests.
	cached, err := drv.CachedImageDigests(context.Background())
	if err != nil {
		t.Fatalf("CachedImageDigests: %v", err)
	}
	wantCached := []string{digest, digest2}
	if !slices.Equal(cached, wantCached) {
		t.Fatalf("CachedImageDigests = %v, want %v", cached, wantCached)
	}

	// Verify heartbeat helper attaches valid digests.
	hb := Heartbeat{}
	if err := attachHeartbeatCachedImages(context.Background(), &hb, drv.CachedImageDigests, time.Second); err != nil {
		t.Fatalf("attachHeartbeatCachedImages: %v", err)
	}
	if !slices.Equal(hb.CachedImageDigests, wantCached) {
		t.Fatalf("hb.CachedImageDigests = %v, want %v", hb.CachedImageDigests, wantCached)
	}

	// Verify cancellation kills container and cleanup removes it.
	spec, err := drv.Prepare(context.Background(), SandboxRequest{
		AttemptID:             "att_cancel",
		IsolationClass:        string(domain.AdapterMobyRootless),
		IsolationSpec:         map[string]any{"image": imageRef},
		RunnerImageMaxAgeDays: 7,
		Argv:                  []string{"sleep", "60"},
		Dir:                   "/tmp/ws/att_cancel",
		Workspace:             "/tmp/ws/att_cancel",
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	runCtx, cancel := context.WithCancel(context.Background())
	cancel()
	code, err := spec.Execute(runCtx, io.Discard, io.Discard)
	if !errors.Is(err, context.Canceled) || code != 137 {
		t.Fatalf("cancelled Execute = (%d, %v), want (137, context.Canceled)", code, err)
	}
	if len(fake.killedIDs) != 1 {
		t.Fatalf("expected ContainerKill on cancel, got %v", fake.killedIDs)
	}
	if err := spec.Cleanup(); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if len(fake.removedIDs) != 1 {
		t.Fatalf("expected ContainerRemove on cleanup, got %v", fake.removedIDs)
	}
}

func TestPrepareSandboxFailsClosedOnMobyRootlessWithoutDriver(t *testing.T) {
	t.Parallel()
	reg, err := NewSandboxRegistry()
	if err != nil {
		t.Fatalf("NewSandboxRegistry: %v", err)
	}
	p := &jobImpactPreparer{
		requireSandbox: true,
		sandbox:        reg,
	}
	err = p.checkIsolationBeforeMaterialize(Attempt{
		ID:             "att_moby_missing",
		IsolationClass: string(domain.AdapterMobyRootless),
	})
	if !errors.Is(err, ErrUnsupportedIsolationClass) {
		t.Fatalf("moby-rootless without driver err=%v, want ErrUnsupportedIsolationClass", err)
	}
}
