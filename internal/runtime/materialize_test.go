package runtime

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func runTestGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=test@example.com",
		"GIT_CONFIG_NOSYSTEM=1",
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func createExactGitRemote(t *testing.T) (base, sha, tree string) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	root := t.TempDir()
	src := filepath.Join(root, "src")
	if err := os.Mkdir(src, 0o700); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, src, "init", "--quiet")
	if err := os.WriteFile(filepath.Join(src, "checked.txt"), []byte("exact-content\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, src, "add", "checked.txt")
	runTestGit(t, src, "commit", "--quiet", "-m", "initial")
	runTestGit(t, src, "branch", "-M", "main")
	sha = runTestGit(t, src, "rev-parse", "HEAD")
	tree = runTestGit(t, src, "rev-parse", "HEAD^{tree}")
	remote := filepath.Join(root, "remotes", "org", "repo")
	if err := os.MkdirAll(filepath.Dir(remote), 0o700); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, root, "clone", "--quiet", "--bare", src, remote)
	return "file://" + filepath.Join(root, "remotes"), sha, tree
}

func testExactImpact(repo, sha, tree string) domain.JobImpact {
	return domain.JobImpact{
		Repo:    repo,
		HeadSHA: sha,
		TreeSHA: tree,
	}
}

func newTestExactMaterializer(t *testing.T, remoteBase string) *ExactRepoMaterializer {
	t.Helper()
	m, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      filepath.Join(t.TempDir(), "workspaces"),
		RemoteBase:         remoteBase,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func TestExactRepoMaterializerChecksOutExactHeadTreeAndCleansUp(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	m := newTestExactMaterializer(t, remoteBase)

	checkout, err := m.Materialize(context.Background(), "att_test", testExactImpact("org/repo", sha, tree))
	if err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(filepath.Join(checkout.Dir, "checked.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(content) != "exact-content\n" {
		t.Fatalf("content=%q", content)
	}
	if _, err := os.Stat(checkout.Workspace); err != nil {
		t.Fatal(err)
	}
	if err := checkout.Cleanup(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(checkout.Workspace); !os.IsNotExist(err) {
		t.Fatalf("workspace still exists stat err=%v", err)
	}
}

func TestExactRepoMaterializerRejectsTreeMismatchAndRemovesWorkspace(t *testing.T) {
	remoteBase, sha, _ := createExactGitRemote(t)
	m := newTestExactMaterializer(t, remoteBase)
	badTree := strings.Repeat("f", 40)

	before, err := os.ReadDir(m.workspaceRoot)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if _, err := m.Materialize(context.Background(), "att_test", testExactImpact("org/repo", sha, badTree)); err == nil || !strings.Contains(err.Error(), "tree does not match") {
		t.Fatalf("tree mismatch err=%v", err)
	}
	after, err := os.ReadDir(m.workspaceRoot)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(before) {
		t.Fatalf("workspace leak before=%d after=%d", len(before), len(after))
	}
}

func TestExactRepoMaterializerVerifiesFreshnessRefAtExecutionBoundary(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	m := newTestExactMaterializer(t, remoteBase)
	impact := testExactImpact("org/repo", sha, tree)
	impact.FreshnessRef = "refs/heads/main"

	checkout, err := m.Materialize(context.Background(), "att_fresh", impact)
	if err != nil {
		t.Fatal(err)
	}
	_ = checkout.Cleanup()

	impact.FreshnessRef = "refs/heads/missing"
	if _, err := m.Materialize(context.Background(), "att_missing", impact); err == nil || !strings.Contains(err.Error(), "freshness ref") {
		t.Fatalf("missing freshness ref err=%v", err)
	}
	impact.FreshnessRef = "refs/pull/1/head"
	if _, err := m.Materialize(context.Background(), "att_badref", impact); err == nil || !strings.Contains(err.Error(), "freshness ref") {
		t.Fatalf("malformed freshness ref err=%v", err)
	}
}

func TestExactRepoMaterializerVerifiesPullMergeFreshnessRef(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	m := newTestExactMaterializer(t, remoteBase)
	remotePath := strings.TrimPrefix(remoteBase, "file://") + "/org/repo"
	mergeRef := "refs/pull/7/merge"
	work := filepath.Join(t.TempDir(), "work")
	runTestGit(t, t.TempDir(), "clone", "--quiet", remotePath, work)
	runTestGit(t, work, "push", "--quiet", "origin", "HEAD:"+mergeRef)

	impact := testExactImpact("org/repo", sha, tree)
	impact.FreshnessRef = mergeRef
	checkout, err := m.Materialize(context.Background(), "att_pull_merge_fresh", impact)
	if err != nil {
		t.Fatal(err)
	}
	_ = checkout.Cleanup()

	if err := os.WriteFile(filepath.Join(work, "moved.txt"), []byte("moved\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, work, "add", "moved.txt")
	runTestGit(t, work, "commit", "--quiet", "-m", "move merge evidence")
	runTestGit(t, work, "push", "--quiet", "origin", "HEAD:"+mergeRef)
	if _, err := m.Materialize(context.Background(), "att_pull_merge_stale", impact); err == nil || !strings.Contains(err.Error(), "moved to") {
		t.Fatalf("stale pull merge freshness ref err=%v", err)
	}
}

func TestExactRepoMaterializerRejectsMovedFreshnessRef(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	m := newTestExactMaterializer(t, remoteBase)
	remotePath := strings.TrimPrefix(remoteBase, "file://") + "/org/repo"
	work := filepath.Join(t.TempDir(), "work")
	runTestGit(t, t.TempDir(), "clone", "--quiet", remotePath, work)
	if err := os.WriteFile(filepath.Join(work, "moved.txt"), []byte("moved\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, work, "add", "moved.txt")
	runTestGit(t, work, "commit", "--quiet", "-m", "move main")
	runTestGit(t, work, "push", "--quiet", "origin", "main")

	impact := testExactImpact("org/repo", sha, tree)
	impact.FreshnessRef = "refs/heads/main"
	if _, err := m.Materialize(context.Background(), "att_stale", impact); err == nil || !strings.Contains(err.Error(), "moved to") {
		t.Fatalf("stale freshness ref err=%v", err)
	}
}

func TestExactRepoMaterializerValidation(t *testing.T) {
	if _, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{WorkspaceRoot: "relative", RemoteBase: "https://example.invalid", MaterializeTimeout: time.Second}); err == nil {
		t.Fatal("relative workspace accepted")
	}
	root := t.TempDir()
	if _, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{WorkspaceRoot: root, RemoteBase: "https://example.invalid", MaterializeTimeout: time.Second, GitToken: "token with space"}); err == nil {
		t.Fatal("whitespace token accepted")
	}
	if _, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{WorkspaceRoot: root, RemoteBase: "file:///tmp", MaterializeTimeout: time.Second, GitToken: "token"}); err == nil {
		t.Fatal("token with non-https remote accepted")
	}
	caFile := filepath.Join(root, "ca.pem")
	if err := os.WriteFile(caFile, []byte("test ca\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{WorkspaceRoot: root, RemoteBase: "https://example.invalid", GitCAFile: caFile, MaterializeTimeout: time.Second}); err != nil {
		t.Fatalf("valid explicit https CA file rejected: %v", err)
	}
	if _, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{WorkspaceRoot: root, RemoteBase: "https://example.invalid", GitCAFile: "relative-ca.pem", MaterializeTimeout: time.Second}); err == nil {
		t.Fatal("relative git CA file accepted")
	}
	if _, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{WorkspaceRoot: root, RemoteBase: "file:///tmp", GitCAFile: caFile, MaterializeTimeout: time.Second}); err == nil {
		t.Fatal("git CA file with non-https remote accepted")
	}
	if _, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{WorkspaceRoot: root, RemoteBase: "https://example.invalid", GitCAFile: filepath.Join(root, "missing-ca.pem"), MaterializeTimeout: time.Second}); err == nil {
		t.Fatal("missing git CA file accepted")
	}
	if _, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{WorkspaceRoot: root, RemoteBase: "https://example.invalid", GitCAFile: root, MaterializeTimeout: time.Second}); err == nil {
		t.Fatal("directory git CA file accepted")
	}
	m := newTestExactMaterializer(t, "file:///tmp")
	if _, err := m.Materialize(context.Background(), "att_test", testExactImpact("org/../repo", strings.Repeat("1", 40), strings.Repeat("2", 40))); err == nil {
		t.Fatal("repository traversal accepted")
	}
}

func TestExactRepoMaterializerIgnoresInheritedGitEnvironment(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	poison := filepath.Join(t.TempDir(), "missing.git")
	t.Setenv("GIT_DIR", poison)
	t.Setenv("GIT_WORK_TREE", filepath.Join(t.TempDir(), "worktree"))
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "http.extraheader")
	t.Setenv("GIT_CONFIG_VALUE_0", "AUTHORIZATION: basic poison")
	m := newTestExactMaterializer(t, remoteBase)

	checkout, err := m.Materialize(context.Background(), "att_test", testExactImpact("org/repo", sha, tree))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = checkout.Cleanup() }()
	content, err := os.ReadFile(filepath.Join(checkout.Dir, "checked.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(content) != "exact-content\n" {
		t.Fatalf("content=%q", content)
	}
}

func TestExactRepoMaterializerFetchesFullHistoryWhenCheckoutDepthZero(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git unavailable")
	}
	root := t.TempDir()
	src := filepath.Join(root, "src")
	if err := os.Mkdir(src, 0o700); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, src, "init", "--quiet")
	if err := os.WriteFile(filepath.Join(src, "checked.txt"), []byte("one\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, src, "add", "checked.txt")
	runTestGit(t, src, "commit", "--quiet", "-m", "initial")
	runTestGit(t, src, "branch", "-M", "main")
	runTestGit(t, src, "tag", "v1")
	runTestGit(t, src, "checkout", "--quiet", "-b", "side")
	if err := os.WriteFile(filepath.Join(src, "side.txt"), []byte("side\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, src, "add", "side.txt")
	runTestGit(t, src, "commit", "--quiet", "-m", "side")
	runTestGit(t, src, "checkout", "--quiet", "main")
	if err := os.WriteFile(filepath.Join(src, "checked.txt"), []byte("two\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, src, "add", "checked.txt")
	runTestGit(t, src, "commit", "--quiet", "-m", "second")
	sha := runTestGit(t, src, "rev-parse", "HEAD")
	tree := runTestGit(t, src, "rev-parse", "HEAD^{tree}")
	remote := filepath.Join(root, "remotes", "org", "repo")
	if err := os.MkdirAll(filepath.Dir(remote), 0o700); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, root, "clone", "--quiet", "--mirror", src, remote)
	m := newTestExactMaterializer(t, "file://"+filepath.Join(root, "remotes"))
	depth := int64(0)
	impact := testExactImpact("org/repo", sha, tree)
	impact.CheckoutFetchDepth = &depth

	checkout, err := m.Materialize(context.Background(), "att_full_history", impact)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = checkout.Cleanup() }()
	if count := runTestGit(t, checkout.Dir, "rev-list", "--count", "HEAD"); count != "2" {
		t.Fatalf("HEAD history count=%s, want 2", count)
	}
	if shallow := runTestGit(t, checkout.Dir, "rev-parse", "--is-shallow-repository"); shallow != "false" {
		t.Fatalf("full-history checkout remains shallow: %s", shallow)
	}
	if ref := runTestGit(t, checkout.Dir, "rev-parse", "--verify", "refs/remotes/origin/side"); len(ref) != 40 {
		t.Fatalf("side branch ref missing or invalid: %q", ref)
	}
	if ref := runTestGit(t, checkout.Dir, "rev-parse", "--verify", "refs/tags/v1"); len(ref) != 40 {
		t.Fatalf("tag ref missing or invalid: %q", ref)
	}
}

func createNamedExactGitRemote(t *testing.T, remoteBase, repo, filePath, content string) (sha, tree string) {
	t.Helper()
	root := t.TempDir()
	src := filepath.Join(root, "src")
	if err := os.Mkdir(src, 0o700); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, src, "init", "--quiet")
	target := filepath.Join(src, filePath)
	if err := os.MkdirAll(filepath.Dir(target), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(target, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, src, "add", filePath)
	runTestGit(t, src, "commit", "--quiet", "-m", "initial")
	sha = runTestGit(t, src, "rev-parse", "HEAD")
	tree = runTestGit(t, src, "rev-parse", "HEAD^{tree}")
	remote := filepath.Join(strings.TrimPrefix(remoteBase, "file://"), repo)
	if err := os.MkdirAll(filepath.Dir(remote), 0o700); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, root, "clone", "--quiet", "--bare", src, remote)
	return sha, tree
}

func TestExactRepoMaterializerChecksOutExactSecondaryCheckout(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	secondarySHA, secondaryTree := createNamedExactGitRemote(t, remoteBase, "org/design-system", "scripts/validate-consumer-contract.py", "validator\n")
	m := newTestExactMaterializer(t, remoteBase)
	impact := testExactImpact("org/repo", sha, tree)
	impact.SecondaryCheckouts = []domain.ImpactSecondaryCheckout{{
		Repository:   "org/design-system",
		RepositoryID: 1322419725,
		HeadSHA:      secondarySHA,
		TreeSHA:      secondaryTree,
		Path:         ".design-system-validator",
		FetchDepth:   1,
	}}

	checkout, err := m.Materialize(context.Background(), "att_secondary", impact)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = checkout.Cleanup() }()
	content, err := os.ReadFile(filepath.Join(checkout.Dir, ".design-system-validator", "scripts", "validate-consumer-contract.py"))
	if err != nil {
		t.Fatal(err)
	}
	if string(content) != "validator\n" {
		t.Fatalf("secondary content=%q", content)
	}
	head := runTestGit(t, filepath.Join(checkout.Dir, ".design-system-validator"), "rev-parse", "HEAD")
	if head != secondarySHA {
		t.Fatalf("secondary head=%s want %s", head, secondarySHA)
	}
}

func TestExactRepoMaterializerRejectsSecondaryCollisionAndTreeMismatch(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	secondarySHA, secondaryTree := createNamedExactGitRemote(t, remoteBase, "org/design-system", "scripts/validate-consumer-contract.py", "validator\n")
	m := newTestExactMaterializer(t, remoteBase)
	impact := testExactImpact("org/repo", sha, tree)
	impact.SecondaryCheckouts = []domain.ImpactSecondaryCheckout{{
		Repository:   "org/design-system",
		RepositoryID: 1322419725,
		HeadSHA:      secondarySHA,
		TreeSHA:      strings.Repeat("f", 40),
		Path:         ".design-system-validator",
		FetchDepth:   1,
	}}
	if _, err := m.Materialize(context.Background(), "att_secondary_tree", impact); err == nil || !strings.Contains(err.Error(), "secondary checkout") {
		t.Fatalf("secondary tree mismatch err=%v", err)
	}

	remotePath := strings.TrimPrefix(remoteBase, "file://") + "/org/repo"
	work := filepath.Join(t.TempDir(), "work")
	runTestGit(t, t.TempDir(), "clone", "--quiet", remotePath, work)
	collision := filepath.Join(work, ".design-system-validator")
	if err := os.MkdirAll(collision, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(collision, "primary.txt"), []byte("primary\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runTestGit(t, work, "add", ".design-system-validator/primary.txt")
	runTestGit(t, work, "commit", "--quiet", "-m", "add colliding primary path")
	sha = runTestGit(t, work, "rev-parse", "HEAD")
	tree = runTestGit(t, work, "rev-parse", "HEAD^{tree}")
	runTestGit(t, work, "push", "--quiet", "origin", "HEAD:refs/heads/main")
	impact = testExactImpact("org/repo", sha, tree)
	impact.SecondaryCheckouts = []domain.ImpactSecondaryCheckout{{
		Repository:   "org/design-system",
		RepositoryID: 1322419725,
		HeadSHA:      secondarySHA,
		TreeSHA:      secondaryTree,
		Path:         ".design-system-validator",
		FetchDepth:   1,
	}}
	if _, err := m.Materialize(context.Background(), "att_secondary_collision", impact); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("secondary collision err=%v", err)
	}
}

func TestRemoveAllWritableDeletesReadOnlyAndUnreadableTreesWithoutChmoddingSymlinks(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission enforcement test requires a non-root user")
	}

	outsideRoot := t.TempDir()
	outsideFile := filepath.Join(outsideRoot, "host-secret.txt")
	if err := os.WriteFile(outsideFile, []byte("keep-readonly\n"), 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(outsideFile, 0o444); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(outsideFile, 0o600) })

	outsideDir := filepath.Join(outsideRoot, "host-dir")
	if err := os.Mkdir(outsideDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(outsideDir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(outsideDir, 0o700) })

	workspace := filepath.Join(t.TempDir(), "attempt-ro")
	modDir := filepath.Join(workspace, "cache", "go-mod", "example.com", "mod@v1.0.0")
	if err := os.MkdirAll(modDir, 0o700); err != nil {
		t.Fatal(err)
	}
	modFile := filepath.Join(modDir, "mod.go")
	if err := os.WriteFile(modFile, []byte("package mod\n"), 0o444); err != nil {
		t.Fatal(err)
	}
	unreadableOuter := filepath.Join(workspace, "unreadable")
	unreadableInner := filepath.Join(unreadableOuter, "nested")
	if err := os.MkdirAll(unreadableInner, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(unreadableInner, "locked.txt"), []byte("locked\n"), 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(workspace, "link-file")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(workspace, "link-dir")); err != nil {
		t.Fatal(err)
	}

	// Lock directories bottom-up so plain os.RemoveAll fails with EACCES.
	if err := os.Chmod(modDir, 0o555); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Dir(modDir), 0o555); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(unreadableInner, 0o000); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(unreadableOuter, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = removeAllWritable(workspace) })

	if err := os.RemoveAll(workspace); err == nil {
		t.Fatal("plain os.RemoveAll unexpectedly succeeded on 0555/0000 tree under non-root user")
	}

	if err := removeAllWritable(workspace); err != nil {
		t.Fatalf("removeAllWritable failed: %v", err)
	}
	if _, err := os.Lstat(workspace); !os.IsNotExist(err) {
		t.Fatalf("workspace still exists after removeAllWritable: err=%v", err)
	}

	fileInfo, err := os.Stat(outsideFile)
	if err != nil {
		t.Fatalf("outside file missing: %v", err)
	}
	if got := fileInfo.Mode().Perm(); got != 0o444 {
		t.Fatalf("outside file mode mutated to %o, want 0444", got)
	}
	dirInfo, err := os.Stat(outsideDir)
	if err != nil {
		t.Fatalf("outside dir missing: %v", err)
	}
	if got := dirInfo.Mode().Perm(); got != 0o555 {
		t.Fatalf("outside dir mode mutated to %o, want 0555", got)
	}
}

func TestExactRepoMaterializerCleansReadOnlyCacheAndSweepsOrphansSafely(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission enforcement test requires a non-root user")
	}

	remoteBase, sha, tree := createExactGitRemote(t)
	m := newTestExactMaterializer(t, remoteBase)

	checkout, err := m.Materialize(context.Background(), "att_active", testExactImpact("org/repo", sha, tree))
	if err != nil {
		t.Fatal(err)
	}

	// Populate a read-only Go module cache inside the active workspace.
	roDir := filepath.Join(checkout.Workspace, "cache", "go-mod", "pkg@v1.0.0")
	if err := os.MkdirAll(roDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(roDir, "go.mod"), []byte("module pkg\n"), 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(roDir, 0o555); err != nil {
		t.Fatal(err)
	}

	// Create a runtime-owned orphaned workspace with a read-only tree and a symlink to an external file.
	orphan := filepath.Join(m.workspaceRoot, workspacePrefix("att_orphan")+"12345")
	orphanRO := filepath.Join(orphan, "cache", "go-mod", "old@v0.1.0")
	if err := os.MkdirAll(orphanRO, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(orphan, workspaceLockFileName), []byte("pid=999999\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(orphanRO, "old.go"), []byte("package old\n"), 0o444); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(orphanRO, 0o555); err != nil {
		t.Fatal(err)
	}

	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "keep.txt")
	if err := os.WriteFile(outsideFile, []byte("keep\n"), 0o444); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(outsideFile, 0o600) })
	rootLink := filepath.Join(m.workspaceRoot, "external-link")
	if err := os.Symlink(outsideFile, rootLink); err != nil {
		t.Fatal(err)
	}

	removed := m.SweepOrphanWorkspaces()
	if removed != 1 {
		t.Fatalf("SweepOrphanWorkspaces removed=%d, want 1", removed)
	}
	if _, err := os.Lstat(orphan); !os.IsNotExist(err) {
		t.Fatalf("orphan directory still exists: err=%v", err)
	}
	if _, err := os.Stat(checkout.Workspace); err != nil {
		t.Fatalf("active workspace was removed during orphan sweep: %v", err)
	}
	if _, err := os.Lstat(rootLink); err != nil {
		t.Fatalf("symlink in workspaceRoot was unexpectedly removed: %v", err)
	}

	if err := checkout.Cleanup(); err != nil {
		t.Fatalf("checkout.Cleanup failed on read-only module cache: %v", err)
	}
	if _, err := os.Lstat(checkout.Workspace); !os.IsNotExist(err) {
		t.Fatalf("active workspace still exists after cleanup: err=%v", err)
	}
}
