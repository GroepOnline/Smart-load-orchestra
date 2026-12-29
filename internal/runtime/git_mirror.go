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
)

// GitMirrorStore maintains host-local bare git mirrors under a root directory
// so repeated attempts seed checkouts locally and fetch only missing commits.
// Per-repository mutexes serialize mirror updates safely across concurrent
// multi-slot daemon workers without writing credentials to mirror git config.
type GitMirrorStore struct {
	root    string
	locksMu sync.Mutex
	locks   map[string]*sync.Mutex
}

// NewGitMirrorStore validates root and returns a host-local bare mirror store.
func NewGitMirrorStore(root string) (*GitMirrorStore, error) {
	if !filepath.IsAbs(root) {
		return nil, errors.New("runtime: git mirror root must be an absolute path")
	}
	if strings.ContainsAny(root, "\x00\r\n") {
		return nil, errors.New("runtime: git mirror root contains a control character")
	}
	cleaned, err := filepath.Abs(filepath.Clean(root))
	if err != nil {
		return nil, fmt.Errorf("runtime: normalize git mirror root: %w", err)
	}
	return &GitMirrorStore{
		root:  cleaned,
		locks: make(map[string]*sync.Mutex),
	}, nil
}

// Root returns the cleaned bare mirror root directory.
func (s *GitMirrorStore) Root() string {
	if s == nil {
		return ""
	}
	return s.root
}

func (s *GitMirrorStore) repoLock(repo string) *sync.Mutex {
	s.locksMu.Lock()
	defer s.locksMu.Unlock()
	mu, ok := s.locks[repo]
	if !ok {
		mu = &sync.Mutex{}
		s.locks[repo] = mu
	}
	return mu
}

// MirrorPath returns the deterministic bare repository path for owner/repo.
func (s *GitMirrorStore) MirrorPath(repo string) (string, error) {
	if s == nil {
		return "", errors.New("runtime: nil git mirror store")
	}
	if !validRepoSlug(repo) {
		return "", fmt.Errorf("runtime: invalid repository slug %q", repo)
	}
	parts := strings.Split(repo, "/")
	return filepath.Join(s.root, parts[0], parts[1]+".git"), nil
}

// EnsureCommit ensures that the bare mirror for repo contains headSHA (and
// full branch/tag history when depth == 0), fetching from remote only when the
// commit is not already present locally. Returns the mirror path and whether a
// remote fetch was performed.
func (s *GitMirrorStore) EnsureCommit(ctx context.Context, m *ExactRepoMaterializer, env []string, repo, remote, headSHA string, depth int64) (string, bool, error) {
	mirrorDir, err := s.MirrorPath(repo)
	if err != nil {
		return "", false, err
	}
	mu := s.repoLock(repo)
	mu.Lock()
	defer mu.Unlock()

	if err := s.ensureBareRepo(ctx, m, env, mirrorDir, remote); err != nil {
		return "", false, err
	}
	if depth != 0 && s.hasCommit(ctx, m, env, mirrorDir, headSHA) {
		return mirrorDir, false, nil
	}
	if err := s.fetchIntoMirror(ctx, m, env, mirrorDir, remote, headSHA, depth); err != nil {
		return "", true, err
	}
	return mirrorDir, true, nil
}

func (s *GitMirrorStore) ensureBareRepo(ctx context.Context, m *ExactRepoMaterializer, env []string, mirrorDir, remote string) error {
	if _, err := os.Stat(filepath.Join(mirrorDir, "HEAD")); err == nil {
		_ = m.runGit(ctx, env, "-C", mirrorDir, "remote", "set-url", "origin", remote)
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(mirrorDir), 0o700); err != nil {
		return fmt.Errorf("runtime: create git mirror parent: %w", err)
	}
	if err := m.runGit(ctx, env, "init", "--bare", "--quiet", mirrorDir); err != nil {
		return fmt.Errorf("runtime: init bare git mirror: %w", err)
	}
	if err := m.runGit(ctx, env, "-C", mirrorDir, "remote", "add", "origin", remote); err != nil {
		return fmt.Errorf("runtime: configure bare git mirror remote: %w", err)
	}
	return nil
}

func (s *GitMirrorStore) hasCommit(ctx context.Context, m *ExactRepoMaterializer, env []string, mirrorDir, headSHA string) bool {
	return m.runGit(ctx, env, "-C", mirrorDir, "cat-file", "-e", headSHA+"^{commit}") == nil
}

func (s *GitMirrorStore) fetchIntoMirror(ctx context.Context, m *ExactRepoMaterializer, env []string, mirrorDir, remote, headSHA string, depth int64) error {
	if depth == 0 {
		isShallow := false
		if _, err := os.Stat(filepath.Join(mirrorDir, "shallow")); err == nil {
			isShallow = true
		}
		headArgs := []string{"-C", mirrorDir, "fetch", "--quiet"}
		if isShallow {
			headArgs = append(headArgs, "--unshallow")
		}
		headArgs = append(headArgs, remote, headSHA)
		if err := m.runGit(ctx, env, headArgs...); err != nil {
			return fmt.Errorf("runtime: mirror fetch exact head full history: %w", err)
		}
		if err := m.runGit(ctx, env, "-C", mirrorDir, "fetch", "--quiet", "--tags", remote, "+refs/heads/*:refs/heads/*"); err != nil {
			return fmt.Errorf("runtime: mirror fetch full branch and tag history: %w", err)
		}
		return nil
	}
	if err := m.runGit(ctx, env, "-C", mirrorDir, "fetch", "--quiet", "--no-tags", "--depth="+strconv.FormatInt(depth, 10), remote, headSHA); err != nil {
		return fmt.Errorf("runtime: mirror fetch exact head: %w", err)
	}
	return nil
}

// SeedWorktree copies only the required commit from mirrorDir into repoDir and
// detaches HEAD at headSHA without contacting the remote.
func (s *GitMirrorStore) SeedWorktree(ctx context.Context, m *ExactRepoMaterializer, env []string, mirrorDir, repoDir, headSHA string, depth int64) error {
	if err := m.runGit(ctx, env, "init", "--quiet", repoDir); err != nil {
		return fmt.Errorf("runtime: initialize repository workspace: %w", err)
	}
	if err := m.runGit(ctx, env, "-C", repoDir, "remote", "add", "origin", mirrorDir); err != nil {
		return fmt.Errorf("runtime: configure local mirror remote: %w", err)
	}
	if depth == 0 {
		if err := m.runGit(ctx, env, "-C", repoDir, "fetch", "--quiet", "origin", headSHA); err != nil {
			return fmt.Errorf("runtime: seed exact head from mirror: %w", err)
		}
		if err := m.runGit(ctx, env, "-C", repoDir, "fetch", "--quiet", "--tags", "origin", "+refs/heads/*:refs/remotes/origin/*"); err != nil {
			return fmt.Errorf("runtime: seed branch history from mirror: %w", err)
		}
		return nil
	}
	if err := m.runGit(ctx, env, "-C", repoDir, "fetch", "--quiet", "--no-tags", "--depth="+strconv.FormatInt(depth, 10), "origin", headSHA); err != nil {
		return fmt.Errorf("runtime: seed exact head from mirror: %w", err)
	}
	return nil
}
