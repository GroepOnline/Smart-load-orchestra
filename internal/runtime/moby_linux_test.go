//go:build linux

package runtime

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/moby/moby/api/types/image"
)

func TestMobyRootlessDriverProbeAndRejections(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ca := newMobyTestSigstoreCA(t, time.Now().UTC())
	attDir := t.TempDir()

	// Rootful socket path rejected at construction.
	if _, err := NewMobyRootlessDriver(MobyRootlessConfig{Host: "/var/run/docker.sock"}); !errors.Is(err, ErrRootfulDaemonRejected) {
		t.Fatalf("rootful socket err=%v, want ErrRootfulDaemonRejected", err)
	}

	validCfg := MobyRootlessConfig{
		Host:            "/run/user/1000/docker.sock",
		TrustedMaterial: ca.trusted,
		AttestationDir:  attDir,
		ExpectedIssuer:  "https://token.actions.githubusercontent.example",
		ExpectedRepo:    "GroepOnline/Smart-load-orchestra",
		api:             newHealthyRootlessFakeMoby(),
	}
	// Missing any required Sigstore policy field fails fast at construction.
	for name, mutate := range map[string]func(*MobyRootlessConfig){
		"missing TrustedMaterial": func(c *MobyRootlessConfig) { c.TrustedMaterial = nil },
		"missing ExpectedIssuer":  func(c *MobyRootlessConfig) { c.ExpectedIssuer = "" },
		"missing ExpectedRepo":    func(c *MobyRootlessConfig) { c.ExpectedRepo = "" },
		"missing AttestationDir":  func(c *MobyRootlessConfig) { c.AttestationDir = "" },
		"relative AttestationDir": func(c *MobyRootlessConfig) { c.AttestationDir = "relative/dir" },
	} {
		bad := validCfg
		mutate(&bad)
		if _, err := NewMobyRootlessDriver(bad); err == nil {
			t.Fatalf("%s: expected NewMobyRootlessDriver to fail fast", name)
		}
	}

	fake := newHealthyRootlessFakeMoby()
	validCfg.api = fake
	drv, err := NewMobyRootlessDriver(validCfg)
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}
	if err := drv.Probe(ctx); err != nil {
		t.Fatalf("healthy rootless Probe failed: %v", err)
	}

	// Probe also fails fast if any required Sigstore policy field is missing.
	for name, mutate := range map[string]func(*mobySigstorePolicy){
		"missing TrustedMaterial": func(p *mobySigstorePolicy) { p.trustedMaterial = nil },
		"missing ExpectedIssuer":  func(p *mobySigstorePolicy) { p.expectedIssuer = "" },
		"missing ExpectedRepo":    func(p *mobySigstorePolicy) { p.expectedRepo = "" },
		"missing AttestationDir":  func(p *mobySigstorePolicy) { p.attestationDir = "" },
	} {
		badDrv := *drv
		mutate(&badDrv.sigstore)
		if err := badDrv.Probe(ctx); err == nil {
			t.Fatalf("%s: expected Probe to fail fast", name)
		}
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

func TestMobyRootlessDriverRejectsSigstoreOverridesAndInlineBundle(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	builtAt := now.Add(-1 * time.Hour)

	const (
		digest    = "sha256:4444444444444444444444444444444444444444444444444444444444444444"
		imageRef  = "ghcr.io/groeponline/runner@" + digest
		issuer    = "https://token.actions.githubusercontent.example"
		repo      = "GroepOnline/Smart-load-orchestra"
		workflow  = "GroepOnline/Smart-load-orchestra/.github/workflows/build.yml"
		sourceSHA = "0123456789abcdef0123456789abcdef01234567"
		sourceRef = "refs/heads/main"
	)

	ca := newMobyTestSigstoreCA(t, builtAt)
	attDir := t.TempDir()
	validBundle := ca.signBundleWithSource(t, digest, issuer, repo, workflow, sourceSHA, sourceRef, builtAt)
	bundlePath := filepath.Join(attDir, strings.TrimPrefix(digest, "sha256:")+".sigstore.json")
	if err := os.WriteFile(bundlePath, validBundle, 0o600); err != nil {
		t.Fatalf("write bundle: %v", err)
	}

	fake := newHealthyRootlessFakeMoby()
	fake.images[imageRef] = image.InspectResponse{
		ID:          digest,
		Created:     builtAt.Format(time.RFC3339),
		RepoDigests: []string{imageRef},
	}

	baseCfg := MobyRootlessConfig{
		Host:                   "/run/user/1000/docker.sock",
		TrustedMaterial:        ca.trusted,
		AttestationDir:         attDir,
		ExpectedIssuer:         issuer,
		ExpectedRepo:           repo,
		ExpectedSignerWorkflow: workflow,
		Clock:                  mobyTestClock{now: now},
		api:                    fake,
	}
	drv, err := NewMobyRootlessDriver(baseCfg)
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver: %v", err)
	}

	makeReq := func(spec map[string]any) SandboxRequest {
		spec["image"] = imageRef
		return SandboxRequest{
			AttemptID:             "att_sig_policy",
			IsolationClass:        string(domain.AdapterMobyRootless),
			IsolationSpec:         spec,
			RunnerImageMaxAgeDays: 7,
			Argv:                  []string{"/bin/true"},
			Dir:                   "/tmp/ws/att_sig_policy",
			Workspace:             "/tmp/ws/att_sig_policy",
		}
	}

	// Remote overrides of pinned anchors or inline bundles must fail closed before container creation.
	attackerBundle := ca.signBundleWithSource(t, digest, issuer, "attacker/evil", "attacker/evil/.github/workflows/pwn.yml", sourceSHA, sourceRef, builtAt)
	for name, spec := range map[string]map[string]any{
		"override oidc_issuer":              {"oidc_issuer": "https://evil.issuer.example"},
		"override expected_repo":            {"expected_repo": "attacker/evil"},
		"override expected_signer_workflow": {"expected_signer_workflow": "attacker/evil/.github/workflows/pwn.yml"},
		"inline attestation_bundle":         {"attestation_bundle": string(attackerBundle)},
		"inline bundle with pinned match":   {"attestation_bundle": string(validBundle)},
		"mismatched expected_source_sha":    {"expected_source_sha": "ffffffffffffffffffffffffffffffffffffffff"},
		"mismatched expected_source_ref":    {"expected_source_ref": "refs/heads/release"},
	} {
		if _, err := drv.Prepare(ctx, makeReq(spec)); !errors.Is(err, ErrImageUnverified) {
			t.Fatalf("%s: Prepare err=%v, want ErrImageUnverified", name, err)
		}
	}
	if len(fake.createdOpts) != 0 {
		t.Fatalf("expected zero containers created after rejected Prepare calls, got %d", len(fake.createdOpts))
	}

	// Tightening-only expected_source_sha and expected_source_ref matching the bundle succeed.
	if _, err := drv.Prepare(ctx, makeReq(map[string]any{
		"expected_source_sha": sourceSHA,
		"expected_source_ref": sourceRef,
	})); err != nil {
		t.Fatalf("Prepare with matching tightening-only fields failed: %v", err)
	}

	// Inline attestation_bundle succeeds only when explicitly opted in by the operator.
	optInCfg := baseCfg
	optInCfg.AttestationDir = t.TempDir() // empty local dir to prove inline bundle is read
	optInCfg.AllowInlineAttestationBundle = true
	optInDrv, err := NewMobyRootlessDriver(optInCfg)
	if err != nil {
		t.Fatalf("NewMobyRootlessDriver opt-in: %v", err)
	}
	if _, err := optInDrv.Prepare(ctx, makeReq(map[string]any{
		"attestation_bundle": string(validBundle),
	})); err != nil {
		t.Fatalf("Prepare with explicit AllowInlineAttestationBundle failed: %v", err)
	}
}
