package runtime

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestPrepareSandboxSpecExcludesPartitionDirFromAllowedPaths(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	mat, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      filepath.Join(t.TempDir(), "ws"),
		RemoteBase:         remoteBase,
		MirrorRoot:         filepath.Join(t.TempDir(), "mirrors"),
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	cacheRoot := filepath.Join(t.TempDir(), "cache-root")
	cacheMgr, err := NewLocalCacheManager(LocalCacheConfig{Root: cacheRoot})
	if err != nil {
		t.Fatal(err)
	}
	fakeDrv := &fakeSandboxDriver{
		name:      "fake-sb",
		supported: string(domain.AdapterLinuxSandbox),
		spec:      &SandboxSpec{Argv: []string{"/bin/true"}},
	}
	reg, err := NewSandboxRegistry(fakeDrv)
	if err != nil {
		t.Fatal(err)
	}
	plane := &fakeAttemptJobPlane{
		job: AttemptJob{
			JobID:       "job_meta_iso",
			SourceID:    "src_iso",
			TrustTier:   "untrusted",
			CachePolicy: "tiered",
			Impact:      validPrepareImpact(sha, tree, "true"),
		},
	}
	prep, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{
		Plane:          plane,
		Materializer:   mat,
		EnvAllow:       []string{"PATH"},
		ProbeTimeout:   time.Second,
		Sandbox:        reg,
		RequireSandbox: true,
		Cache:          cacheMgr,
	})
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := prep(context.Background(), Attempt{
		ID:             "att_meta_iso",
		JobID:          "job_meta_iso",
		IsolationClass: string(domain.AdapterLinuxSandbox),
	})
	if err != nil {
		t.Fatalf("prepare failed: %v", err)
	}
	defer func() { _ = prepared.Cleanup() }()

	if len(fakeDrv.lastReq.MaskedRoots) != 1 {
		t.Fatalf("expected 1 MaskedRoot, got %+v", fakeDrv.lastReq.MaskedRoots)
	}
	bind := fakeDrv.lastReq.MaskedRoots[0]
	if bind.Root != cacheRoot {
		t.Fatalf("MaskedRoot.Root=%q, want %q", bind.Root, cacheRoot)
	}
	partDir := filepath.Join(cacheRoot, "untrusted", "src_iso")
	if slices.Contains(bind.AllowedPaths, partDir) {
		t.Fatalf("MaskedRoot.AllowedPaths must not include PartitionDir %q: %v", partDir, bind.AllowedPaths)
	}
	wantAllowed := []string{
		filepath.Join(partDir, "go-build"),
		filepath.Join(partDir, "go-mod"),
		filepath.Join(partDir, "xdg"),
	}
	if !slices.Equal(bind.AllowedPaths, wantAllowed) {
		t.Fatalf("MaskedRoot.AllowedPaths=%v, want %v", bind.AllowedPaths, wantAllowed)
	}
	metaDir := filepath.Join(cacheRoot, ".meta")
	if slices.Contains(fakeDrv.lastReq.HiddenHostPaths, metaDir) {
		t.Fatalf("HiddenHostPaths should not treat %q as a foreign tier: %v", metaDir, fakeDrv.lastReq.HiddenHostPaths)
	}
}
