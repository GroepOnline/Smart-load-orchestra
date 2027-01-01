//go:build linux

package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/mobypod"
	"github.com/GroepOnline/Smart-load-orchestra/internal/sigstoreverify"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/client"
	"github.com/sigstore/sigstore-go/pkg/root"
)

const (
	// Class A container cleanup timeout bounding forced container removal on exit or fence.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2026-12-31
	mobyCleanupTimeout = 15 * time.Second

	// Class A container kill timeout when cancelling an active workload container.
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2026-12-31
	mobyKillTimeout = 5 * time.Second

	// Class A NanoCPUs per millicore conversion factor (1e6 nanocpus = 1 millicore).
	// source: https://docs.docker.com/reference/api/engine/
	// checked: 2026-12-31
	mobyNanoCPUsPerMilli int64 = 1_000_000

	// Class A default container PIDs limit when operator does not set --sandbox-pids-max.
	// source: https://docs.kernel.org/admin-guide/cgroup-v2.html#pid
	// checked: 2026-12-31
	mobyDefaultPidsLimit int64 = 512
)

type mobyAPI interface {
	Info(ctx context.Context, options client.InfoOptions) (client.SystemInfoResult, error)
	ImageInspect(ctx context.Context, imageID string, inspectOpts ...client.ImageInspectOption) (client.ImageInspectResult, error)
	ImageList(ctx context.Context, options client.ImageListOptions) (client.ImageListResult, error)
	ImagePull(ctx context.Context, refStr string, options client.ImagePullOptions) (client.ImagePullResponse, error)
	ContainerCreate(ctx context.Context, options client.ContainerCreateOptions) (client.ContainerCreateResult, error)
	ContainerInspect(ctx context.Context, containerID string, options client.ContainerInspectOptions) (client.ContainerInspectResult, error)
	ContainerList(ctx context.Context, options client.ContainerListOptions) (client.ContainerListResult, error)
	ContainerStart(ctx context.Context, containerID string, options client.ContainerStartOptions) (client.ContainerStartResult, error)
	ContainerWait(ctx context.Context, containerID string, options client.ContainerWaitOptions) client.ContainerWaitResult
	ContainerLogs(ctx context.Context, containerID string, options client.ContainerLogsOptions) (client.ContainerLogsResult, error)
	ContainerKill(ctx context.Context, containerID string, options client.ContainerKillOptions) (client.ContainerKillResult, error)
	ContainerRemove(ctx context.Context, containerID string, options client.ContainerRemoveOptions) (client.ContainerRemoveResult, error)
	Close() error
}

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
	PidsMax                      int64
	NetworkIsolated              bool
	HiddenHostPaths              []string
	ReadOnlyBindPaths            []string
	MaxCachedImages              int
	SystemID                     string
	Clock                        domain.Clock
	api                          mobyAPI
	runnerPID                    int
	pidAlive                     func(int) bool
	pidStartID                   func(int) (string, bool)
}

// MobyRootlessDriver implements SandboxDriver for the "moby-rootless" adapter
// using a rootless Moby daemon over a local Unix socket with offline Sigstore
// verification, image age enforcement, and cgroup v2 / seccomp hardening.
type MobyRootlessDriver struct {
	host               string
	api                mobyAPI
	sigstore           mobySigstorePolicy
	pauseImage         string
	seccompProfileJSON string
	pidsMax            int64
	networkIsolated    bool
	hiddenHostPaths    []string
	readOnlyBindPaths  []string
	maxCachedImages    int
	systemID           string
	runnerPID          int
	pidAlive           func(int) bool
	pidStartID         func(int) (string, bool)
	readinessProbe     func(ctx context.Context, containerID string, port int) error
	clock              domain.Clock
}

// NewMobyRootlessDriver validates cfg and initializes a MobyRootlessDriver.
func NewMobyRootlessDriver(cfg MobyRootlessConfig) (*MobyRootlessDriver, error) {
	if cfg.PidsMax < 0 {
		return nil, errors.New("runtime: moby-rootless pids.max must be non-negative")
	}
	host, err := NormalizeRootlessHost(cfg.Host)
	if err != nil {
		return nil, err
	}
	hidden, err := validateAbsolutePaths("hidden host path", cfg.HiddenHostPaths)
	if err != nil {
		return nil, err
	}
	roBinds, err := validateAbsolutePaths("read-only bind path", cfg.ReadOnlyBindPaths)
	if err != nil {
		return nil, err
	}
	trusted, err := resolveMobyTrustedMaterial(cfg)
	if err != nil {
		return nil, err
	}
	sigstorePolicy := mobySigstorePolicy{
		trustedMaterial:              trusted,
		attestationDir:               strings.TrimSpace(cfg.AttestationDir),
		expectedIssuer:               strings.TrimSpace(cfg.ExpectedIssuer),
		expectedRepo:                 strings.TrimSpace(cfg.ExpectedRepo),
		expectedSignerWorkflow:       strings.TrimSpace(cfg.ExpectedSignerWorkflow),
		allowInlineAttestationBundle: cfg.AllowInlineAttestationBundle,
	}
	if err := sigstorePolicy.validate(); err != nil {
		return nil, err
	}
	seccompJSON, err := resolveSeccompProfile(cfg.SeccompProfileFile)
	if err != nil {
		return nil, err
	}
	api := cfg.api
	if api == nil {
		cli, err := client.New(client.WithHost(host))
		if err != nil {
			return nil, fmt.Errorf("runtime: create moby client: %w", err)
		}
		api = cli
	}
	maxCached := cfg.MaxCachedImages
	if maxCached <= 0 || maxCached > heartbeatMaxCachedImages {
		maxCached = heartbeatMaxCachedImages
	}
	pidsMax := cfg.PidsMax
	if pidsMax == 0 {
		pidsMax = mobyDefaultPidsLimit
	}
	return &MobyRootlessDriver{
		host:               host,
		api:                api,
		sigstore:           sigstorePolicy,
		pauseImage:         strings.TrimSpace(cfg.PauseImage),
		seccompProfileJSON: seccompJSON,
		pidsMax:            pidsMax,
		networkIsolated:    cfg.NetworkIsolated,
		hiddenHostPaths:    hidden,
		readOnlyBindPaths:  roBinds,
		maxCachedImages:    maxCached,
		systemID:           strings.TrimSpace(cfg.SystemID),
		runnerPID:          cfg.runnerPID,
		pidAlive:           cfg.pidAlive,
		pidStartID:         cfg.pidStartID,
		clock:              cfg.Clock,
	}, nil
}

func resolveSeccompProfile(path string) (string, error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return DefaultRestrictiveSeccompProfile(), nil
	}
	if !filepath.IsAbs(trimmed) {
		return "", fmt.Errorf("runtime: seccomp profile path %q must be absolute", trimmed)
	}
	raw, err := os.ReadFile(trimmed) //nolint:gosec // operator-configured seccomp profile file
	if err != nil {
		return "", fmt.Errorf("runtime: read seccomp profile %q: %w", trimmed, err)
	}
	if !json.Valid(raw) {
		return "", fmt.Errorf("runtime: seccomp profile %q is not valid JSON", trimmed)
	}
	return string(raw), nil
}

// Name returns the canonical adapter identifier ("moby-rootless").
func (*MobyRootlessDriver) Name() string { return string(domain.AdapterMobyRootless) }

// Supports reports whether isolationClass is handled by MobyRootlessDriver.
func (*MobyRootlessDriver) Supports(isolationClass string) bool {
	return isolationClass == string(domain.AdapterMobyRootless)
}

// Close releases the underlying Moby client connection.
func (d *MobyRootlessDriver) Close() error {
	if d == nil || d.api == nil {
		return nil
	}
	return d.api.Close()
}

// Probe verifies that the configured rootless Moby daemon is reachable, runs
// on Linux with cgroup v2, advertises rootless security options, and has a
// valid operator-pinned offline Sigstore verification policy.
func (d *MobyRootlessDriver) Probe(ctx context.Context) error {
	if d == nil || d.api == nil {
		return errors.New("runtime: nil moby-rootless driver")
	}
	if _, err := NormalizeRootlessHost(d.host); err != nil {
		return err
	}
	if err := d.sigstore.validate(); err != nil {
		return err
	}
	res, err := d.api.Info(ctx, client.InfoOptions{})
	if err != nil {
		return fmt.Errorf("runtime: probe moby-rootless daemon: %w", err)
	}
	return ValidateRootlessDaemonInfo(res.Info.OSType, res.Info.CgroupVersion, res.Info.SecurityOptions)
}

// CachedImageDigests queries the local rootless Moby daemon for cached OCI
// image digests, returning a deduplicated, sorted slice bounded by
// maxCachedImages.
func (d *MobyRootlessDriver) CachedImageDigests(ctx context.Context) ([]string, error) {
	if d == nil || d.api == nil {
		return nil, nil
	}
	res, err := d.api.ImageList(ctx, client.ImageListOptions{})
	if err != nil {
		return nil, fmt.Errorf("runtime: list cached moby images: %w", err)
	}
	seen := make(map[string]struct{}, len(res.Items))
	out := make([]string, 0, min(len(res.Items), d.maxCachedImages))
	for _, img := range res.Items {
		for _, rd := range img.RepoDigests {
			_, dg, ok := strings.Cut(rd, "@")
			if !ok {
				continue
			}
			dg = strings.ToLower(strings.TrimSpace(dg))
			if !sigstoreverify.IsValidSHA256Digest(dg) {
				continue
			}
			if _, dup := seen[dg]; dup {
				continue
			}
			seen[dg] = struct{}{}
			out = append(out, dg)
		}
	}
	slices.Sort(out)
	if len(out) > d.maxCachedImages {
		out = out[:d.maxCachedImages]
	}
	return out, nil
}

func (d *MobyRootlessDriver) now() time.Time {
	if d.clock != nil {
		return d.clock.Now().UTC()
	}
	return clock.NowUTC()
}

// Prepare verifies the pinned image reference, offline Sigstore attestation,
// and image age against PlatformPolicy.RunnerImageMaxAgeDays, then creates a
// hardened rootless container ready for execution.
func (d *MobyRootlessDriver) Prepare(ctx context.Context, req SandboxRequest) (*SandboxSpec, error) {
	if !d.Supports(req.IsolationClass) {
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedIsolationClass, req.IsolationClass)
	}
	if len(req.Argv) == 0 {
		return nil, errors.New("runtime: sandbox command argv is required")
	}
	imageRaw, _ := req.IsolationSpec["image"].(string)
	imageRef, imageDigest, err := d.verifyAndEnsureImage(ctx, req.IsolationSpec, imageRaw, req.RunnerImageMaxAgeDays)
	if err != nil {
		return nil, err
	}
	hiddenPaths, err := mergeUniquePaths(d.hiddenHostPaths, req.HiddenHostPaths)
	if err != nil {
		return nil, err
	}
	roBinds, err := mergeUniquePaths(d.readOnlyBindPaths, req.ReadOnlyBindPaths)
	if err != nil {
		return nil, err
	}
	mounts, err := BuildContainerMounts(req.Workspace, req.MaskedRoots, roBinds, hiddenPaths, req.SecretDir)
	if err != nil {
		return nil, err
	}
	if len(req.Services) > 0 {
		return d.preparePod(ctx, req, imageRef, imageDigest, mounts)
	}
	createOpts := d.buildContainerCreateOptions(req, imageRef, mounts)
	created, err := d.api.ContainerCreate(ctx, createOpts)
	if err != nil {
		return nil, fmt.Errorf("runtime: create moby-rootless container: %w", err)
	}
	return d.newContainerSandboxSpec(created.ID, imageDigest, req), nil
}

func (d *MobyRootlessDriver) preparePod(ctx context.Context, req SandboxRequest, primaryImageRef, primaryImageDigest string, primaryMounts []mount.Mount) (*SandboxSpec, error) {
	pauseImg := d.pauseImage
	if raw, ok := req.IsolationSpec["pause_image"].(string); ok && strings.TrimSpace(raw) != "" {
		pauseImg = strings.TrimSpace(raw)
	}
	svcs := make([]mobypod.Service, len(req.Services))
	for i, svc := range req.Services {
		svcs[i] = mobypod.Service{Name: svc.Name, Template: svc.Template}
	}
	pod, err := mobypod.Prepare(ctx, mobypod.PrepareConfig{
		API:           d.api,
		PauseImageRaw: pauseImg,
		VerifyImage: func(verifyCtx context.Context, raw string) (string, error) {
			ref, _, verifyErr := d.verifyAndEnsureImage(verifyCtx, nil, raw, req.RunnerImageMaxAgeDays)
			return ref, verifyErr
		},
		NetworkIsolated:    d.networkIsolated || req.NetworkIsolated,
		PidsMax:            d.pidsMax,
		NanoCPUsPerMilli:   mobyNanoCPUsPerMilli,
		SeccompProfileJSON: d.seccompProfileJSON,
		TmpfsOptions:       mobyTmpfsOptions,
		CleanupTimeout:     mobyCleanupTimeout,
		KillTimeout:        mobyKillTimeout,
		BaseLabels:         func() map[string]string { return d.baseContainerLabels(req.AttemptID) },
		PrimaryOptions:     func(pauseID string) client.ContainerCreateOptions { return d.buildPrimaryContainerCreateOptions(req, primaryImageRef, primaryMounts, pauseID) },
		Services:           svcs,
		ReadinessProbe:     d.readinessProbe,
	})
	if err != nil {
		return nil, err
	}
	digestCopy := primaryImageDigest
	return &SandboxSpec{
		Argv: append([]string(nil), req.Argv...), Dir: req.Dir, Env: append([]string(nil), req.Env...),
		ExecutorDigest: &digestCopy, Cleanup: pod.Cleanup,
		Execute: func(runCtx context.Context, stdout, stderr io.Writer) (int, error) {
			return pod.Execute(runCtx, func(primaryCtx context.Context, primaryID string) (int, error) {
				return mobypod.ExecuteContainer(primaryCtx, d.api, mobyKillTimeout, primaryID, stdout, stderr)
			})
		},
	}, nil
}

func (d *MobyRootlessDriver) verifyAndEnsureImage(ctx context.Context, spec map[string]any, imageRaw string, maxAgeDays int64) (string, string, error) {
	imageRef, imageDigest, err := ParsePinnedImageRef(imageRaw)
	if err != nil {
		return "", "", err
	}
	verified, err := d.sigstore.verifyImageAttestationOffline(spec, imageDigest)
	if err != nil {
		return "", "", err
	}
	inspectRes, err := d.ensureImageAvailable(ctx, imageRef)
	if err != nil {
		return "", "", err
	}
	buildTime, err := resolveVerifiedBuildTime(inspectRes.Created, verified.VerifiedTime)
	if err != nil {
		return "", "", err
	}
	if err := ValidateImageAge(buildTime, maxAgeDays, d.now()); err != nil {
		return "", "", err
	}
	return imageRef, imageDigest, nil
}

func (d *MobyRootlessDriver) ensureImageAvailable(ctx context.Context, imageRef string) (client.ImageInspectResult, error) {
	res, err := d.api.ImageInspect(ctx, imageRef)
	if err == nil {
		return res, nil
	}
	if !errdefs.IsNotFound(err) {
		return client.ImageInspectResult{}, fmt.Errorf("runtime: inspect moby image %q: %w", imageRef, err)
	}
	pullRes, err := d.api.ImagePull(ctx, imageRef, client.ImagePullOptions{})
	if err != nil {
		return client.ImageInspectResult{}, fmt.Errorf("runtime: pull moby image %q: %w", imageRef, err)
	}
	waitErr := pullRes.Wait(ctx)
	closeErr := pullRes.Close()
	if err := errors.Join(waitErr, closeErr); err != nil {
		return client.ImageInspectResult{}, fmt.Errorf("runtime: pull moby image %q: %w", imageRef, err)
	}
	res, err = d.api.ImageInspect(ctx, imageRef)
	if err != nil {
		return client.ImageInspectResult{}, fmt.Errorf("runtime: inspect pulled moby image %q: %w", imageRef, err)
	}
	return res, nil
}

func resolveVerifiedBuildTime(imageCreated string, attestedTime time.Time) (time.Time, error) {
	var createdTime time.Time
	if trimmed := strings.TrimSpace(imageCreated); trimmed != "" {
		parsed, err := time.Parse(time.RFC3339Nano, trimmed)
		if err != nil {
			return time.Time{}, fmt.Errorf("%w: invalid image created timestamp %q", ErrImageExpired, trimmed)
		}
		createdTime = parsed.UTC()
	}
	if createdTime.IsZero() && attestedTime.IsZero() {
		return time.Time{}, fmt.Errorf("%w: image build timestamp is unavailable", ErrImageExpired)
	}
	if createdTime.IsZero() {
		return attestedTime.UTC(), nil
	}
	if attestedTime.IsZero() {
		return createdTime, nil
	}
	if createdTime.Before(attestedTime) {
		return createdTime, nil
	}
	return attestedTime.UTC(), nil
}
