package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func (m *ExactRepoMaterializer) prepareWorkspace(attemptID string) (string, string, *workspaceLock, error) {
	if err := os.MkdirAll(m.workspaceRoot, 0o700); err != nil {
		return "", "", nil, fmt.Errorf("runtime: create workspace root: %w", err)
	}
	m.activeMu.Lock()
	_, _ = m.sweepOrphanWorkspacesLocked()
	workspace, err := os.MkdirTemp(m.workspaceRoot, workspacePrefix(attemptID))
	if err != nil {
		m.activeMu.Unlock()
		return "", "", nil, fmt.Errorf("runtime: create attempt workspace: %w", err)
	}
	cleanWorkspace := filepath.Clean(workspace)
	lock, err := acquireWorkspaceLock(cleanWorkspace)
	if err != nil {
		_ = removeAllWritable(cleanWorkspace)
		m.activeMu.Unlock()
		return "", "", nil, fmt.Errorf("runtime: lock attempt workspace: %w", err)
	}
	m.trackWorkspaceLocked(cleanWorkspace)
	m.activeMu.Unlock()

	repoDir := filepath.Join(cleanWorkspace, "repo")
	if err := os.Mkdir(repoDir, 0o700); err != nil {
		lock.releaseBeforeRemove()
		_ = removeAllWritable(cleanWorkspace)
		_ = lock.Close()
		m.untrackWorkspace(cleanWorkspace)
		return "", "", nil, fmt.Errorf("runtime: create repository workspace: %w", err)
	}
	return cleanWorkspace, repoDir, lock, nil
}

func parseExactLSRemote(output, ref string) (string, error) {
	trimmed := strings.TrimSpace(output)
	if trimmed == "" {
		return "", errors.New("ref is absent")
	}
	lines := strings.Split(trimmed, "\n")
	if len(lines) != 1 {
		return "", errors.New("ref did not resolve to exactly one line")
	}
	fields := strings.Fields(lines[0])
	if len(fields) != 2 || fields[1] != ref {
		return "", errors.New("ref resolution shape is not exact")
	}
	if !validExactSHA(fields[0]) {
		return "", errors.New("ref resolution is not a lowercase 40-character hex SHA")
	}
	return fields[0], nil
}

// verifyFreshness compares the exact source ref with the immutable admitted
// head immediately before the prepared command is handed to the executor. A
// force-push, branch deletion or tag move therefore fails closed instead of
// executing a stale source tree.
func (m *ExactRepoMaterializer) verifyFreshness(ctx context.Context, env []string, remote string, impact domain.JobImpact) error {
	if impact.FreshnessRef == "" {
		return nil
	}
	if !domain.ValidExecutionFreshnessRef(impact.FreshnessRef) {
		return errors.New("runtime: impact freshness ref is not a conservative exact branch, tag, pull merge or merge-queue ref")
	}
	output, err := m.gitOutput(ctx, env, "ls-remote", remote, impact.FreshnessRef)
	if err != nil {
		return fmt.Errorf("runtime: resolve freshness ref: %w", err)
	}
	current, err := parseExactLSRemote(output, impact.FreshnessRef)
	if err != nil {
		return fmt.Errorf("runtime: freshness ref %s invalid: %w", impact.FreshnessRef, err)
	}
	if current != impact.HeadSHA {
		return fmt.Errorf("runtime: freshness ref %s moved to %s, want exact head %s", impact.FreshnessRef, current, impact.HeadSHA)
	}
	return nil
}

func (m *ExactRepoMaterializer) populateRepoFromSource(ctx context.Context, env []string, repoDir, remote string, impact domain.JobImpact) error {
	if m.mirrors != nil {
		depth := int64(1)
		if impact.CheckoutFetchDepth != nil {
			depth = *impact.CheckoutFetchDepth
		}
		mirrorDir, _, err := m.mirrors.EnsureCommit(ctx, m, env, impact.Repo, remote, impact.HeadSHA, depth)
		if err != nil {
			return err
		}
		return m.mirrors.SeedWorktree(ctx, m, env, mirrorDir, repoDir, impact.HeadSHA, depth)
	}
	if err := m.runGit(ctx, env, "init", "--quiet", repoDir); err != nil {
		return fmt.Errorf("runtime: initialize repository workspace: %w", err)
	}
	if err := m.runGit(ctx, env, "-C", repoDir, "remote", "add", "origin", remote); err != nil {
		return fmt.Errorf("runtime: configure repository remote: %w", err)
	}
	return m.fetchExactHead(ctx, env, repoDir, impact)
}

func (m *ExactRepoMaterializer) fetchExactHead(ctx context.Context, env []string, repoDir string, impact domain.JobImpact) error {
	depth := int64(1)
	if impact.CheckoutFetchDepth != nil {
		depth = *impact.CheckoutFetchDepth
	}
	if depth == 0 {
		if err := m.runGit(ctx, env, "-C", repoDir, "fetch", "--quiet", "origin", impact.HeadSHA); err != nil {
			return fmt.Errorf("runtime: fetch exact head full history: %w", err)
		}
		if err := m.runGit(ctx, env, "-C", repoDir, "fetch", "--quiet", "--tags", "origin", "+refs/heads/*:refs/remotes/origin/*"); err != nil {
			return fmt.Errorf("runtime: fetch full branch and tag history: %w", err)
		}
		return nil
	}
	if err := m.runGit(ctx, env, "-C", repoDir, "fetch", "--quiet", "--no-tags", "--depth="+strconv.FormatInt(depth, 10), "origin", impact.HeadSHA); err != nil {
		return fmt.Errorf("runtime: fetch exact head: %w", err)
	}
	return nil
}

// Materialize fetches exactly impact.HeadSHA and proves that the checked-out
// commit object has exactly impact.TreeSHA before returning the worktree.
func (m *ExactRepoMaterializer) Materialize(ctx context.Context, attemptID string, impact domain.JobImpact) (*ExactRepoCheckout, error) {
	return m.MaterializeWithToken(ctx, attemptID, impact, m.gitToken)
}

func (m *ExactRepoMaterializer) validateMaterializeInput(impact domain.JobImpact, gitToken string) error {
	if strings.ContainsAny(gitToken, "\x00\r\n\t ") {
		return errors.New("runtime: git token contains whitespace or a control character")
	}
	if gitToken != "" && !m.RequiresHTTPSAuth() {
		return errors.New("runtime: git token requires an https remote base")
	}
	if !validExactSHA(impact.HeadSHA) || !validExactSHA(impact.TreeSHA) {
		return errors.New("runtime: impact head/tree must be lowercase 40-character hex SHA values")
	}
	return nil
}

// MaterializeWithToken materializes impact using an ephemeral per-attempt
// git token minted by Plane 2. The token is scoped to the process environment
// of the primary repository checkout and is never persisted to disk or passed
// to secondary checkouts.
func (m *ExactRepoMaterializer) MaterializeWithToken(ctx context.Context, attemptID string, impact domain.JobImpact, gitToken string) (*ExactRepoCheckout, error) {
	if err := m.validateMaterializeInput(impact, gitToken); err != nil {
		return nil, err
	}
	remote, err := m.remote(impact.Repo)
	if err != nil {
		return nil, err
	}
	workspace, repoDir, lock, err := m.prepareWorkspace(attemptID)
	if err != nil {
		return nil, err
	}
	var releaseOnce sync.Once
	checkout := &ExactRepoCheckout{Workspace: workspace, Dir: repoDir, cleanup: func() error {
		lock.releaseBeforeRemove()
		defer releaseOnce.Do(func() {
			_ = lock.Close()
			m.untrackWorkspace(workspace)
		})
		return removeAllWritable(workspace)
	}}
	fail := func(err error) (*ExactRepoCheckout, error) {
		_ = checkout.Cleanup()
		return nil, err
	}
	ctx, cancel := context.WithTimeoutCause(ctx, m.timeout, errMaterializeDeadline)
	defer cancel()
	env, err := m.gitEnv(workspace, gitToken)
	if err != nil {
		return fail(fmt.Errorf("runtime: prepare git environment: %w", err))
	}
	if err := m.populateRepoFromSource(ctx, env, repoDir, remote, impact); err != nil {
		return fail(err)
	}
	if err := m.runGit(ctx, env, "-C", repoDir, "checkout", "--quiet", "--detach", impact.HeadSHA); err != nil {
		return fail(fmt.Errorf("runtime: checkout exact head: %w", err))
	}
	if err := m.verifyCheckedOutTree(ctx, env, repoDir, impact.HeadSHA, impact.TreeSHA, ""); err != nil {
		return fail(err)
	}
	if err := m.materializeSecondaryCheckouts(ctx, workspace, repoDir, impact.SecondaryCheckouts); err != nil {
		return fail(err)
	}
	if err := m.verifyFreshness(ctx, env, remote, impact); err != nil {
		return fail(err)
	}
	return checkout, nil
}

func (m *ExactRepoMaterializer) materializeSecondaryCheckout(ctx context.Context, env []string, repoDir string, checkout domain.ImpactSecondaryCheckout) error {
	if checkout.RepositoryID <= 0 || !validExactSHA(checkout.HeadSHA) || !validExactSHA(checkout.TreeSHA) || !domain.ValidSecondaryCheckoutPath(checkout.Path) || checkout.FetchDepth < 0 {
		return errors.New("runtime: secondary checkout evidence is not exact validated impact input")
	}
	remote, err := m.remote(checkout.Repository)
	if err != nil {
		return fmt.Errorf("runtime: secondary checkout remote: %w", err)
	}
	target, err := prepareSecondaryCheckoutTarget(repoDir, checkout.Path)
	if err != nil {
		return err
	}
	if err := m.runGit(ctx, env, "init", "--quiet", target); err != nil {
		return fmt.Errorf("runtime: initialize secondary checkout workspace: %w", err)
	}
	if err := m.runGit(ctx, env, "-C", target, "remote", "add", "origin", remote); err != nil {
		return fmt.Errorf("runtime: configure secondary checkout remote: %w", err)
	}
	if err := m.fetchExactCommit(ctx, env, target, checkout.HeadSHA, checkout.FetchDepth); err != nil {
		return fmt.Errorf("runtime: fetch secondary checkout exact head: %w", err)
	}
	if err := m.runGit(ctx, env, "-C", target, "checkout", "--quiet", "--detach", checkout.HeadSHA); err != nil {
		return fmt.Errorf("runtime: checkout secondary exact head: %w", err)
	}
	return m.verifyCheckedOutTree(ctx, env, target, checkout.HeadSHA, checkout.TreeSHA, "secondary ")
}

func (m *ExactRepoMaterializer) materializeSecondaryCheckouts(ctx context.Context, workspace, repoDir string, checkouts []domain.ImpactSecondaryCheckout) error {
	if len(checkouts) == 0 {
		return nil
	}
	env, err := m.gitEnv(workspace, "")
	if err != nil {
		return fmt.Errorf("runtime: prepare secondary git environment: %w", err)
	}
	for _, checkout := range checkouts {
		if err := m.materializeSecondaryCheckout(ctx, env, repoDir, checkout); err != nil {
			return err
		}
	}
	return nil
}

func (m *ExactRepoMaterializer) verifyCheckedOutTree(ctx context.Context, env []string, repoDir, wantHead, wantTree, label string) error {
	object := "checked-out"
	suffix := "impact head"
	if label != "" {
		object = "secondary checkout"
		suffix = "impact evidence"
	}
	head, err := m.gitOutput(ctx, env, "-C", repoDir, "rev-parse", "HEAD")
	if err != nil {
		return fmt.Errorf("runtime: resolve %s head: %w", object, err)
	}
	if head != wantHead {
		return fmt.Errorf("runtime: %s head does not match %s", object, suffix)
	}
	tree, err := m.gitOutput(ctx, env, "-C", repoDir, "rev-parse", "HEAD^{tree}")
	if err != nil {
		return fmt.Errorf("runtime: resolve %s tree: %w", object, err)
	}
	if tree != wantTree {
		return fmt.Errorf("runtime: %s tree does not match %s", object, strings.Replace(suffix, "head", "tree", 1))
	}
	return nil
}

func prepareSecondaryCheckoutTarget(repoDir, checkoutPath string) (string, error) {
	target := filepath.Join(repoDir, filepath.FromSlash(checkoutPath))
	rel, err := filepath.Rel(repoDir, target)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", errors.New("runtime: secondary checkout path escapes the primary workspace")
	}
	current := repoDir
	segments := strings.Split(checkoutPath, "/")
	for _, segment := range segments[:len(segments)-1] {
		current = filepath.Join(current, segment)
		info, err := os.Lstat(current)
		switch {
		case os.IsNotExist(err):
			if err := os.Mkdir(current, 0o700); err != nil {
				return "", fmt.Errorf("runtime: create secondary checkout parent: %w", err)
			}
		case err != nil:
			return "", fmt.Errorf("runtime: inspect secondary checkout parent: %w", err)
		case info.Mode()&os.ModeSymlink != 0 || !info.IsDir():
			return "", errors.New("runtime: secondary checkout parent is not a real directory")
		}
	}
	if _, err := os.Lstat(target); err == nil {
		return "", errors.New("runtime: secondary checkout target already exists in the primary workspace")
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("runtime: inspect secondary checkout target: %w", err)
	}
	if err := os.Mkdir(target, 0o700); err != nil {
		return "", fmt.Errorf("runtime: create secondary checkout target: %w", err)
	}
	return target, nil
}

func (m *ExactRepoMaterializer) fetchExactCommit(ctx context.Context, env []string, repoDir, headSHA string, depth int64) error {
	if depth == 0 {
		if err := m.runGit(ctx, env, "-C", repoDir, "fetch", "--quiet", "origin", headSHA); err != nil {
			return err
		}
		return m.runGit(ctx, env, "-C", repoDir, "fetch", "--quiet", "--tags", "origin", "+refs/heads/*:refs/remotes/origin/*")
	}
	return m.runGit(ctx, env, "-C", repoDir, "fetch", "--quiet", "--no-tags", "--depth="+strconv.FormatInt(depth, 10), "origin", headSHA)
}
