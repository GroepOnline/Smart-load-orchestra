package runtime

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ExactRepoMaterializerConfig carries the Class-C local repository source and
// workspace inputs needed to materialize an exact commit tree. GitToken is a
// Class-B secret value read by the CLI boundary; it is never written to the
// checkout or to git config.
type ExactRepoMaterializerConfig struct {
	WorkspaceRoot      string
	RemoteBase         string
	GitToken           string
	GitCAFile          string
	MaterializeTimeout time.Duration
}

// ExactRepoMaterializer materializes one exact commit tree into a fresh
// per-attempt workspace. No repository, module cache or artifact directory is
// shared with another attempt.
type ExactRepoMaterializer struct {
	workspaceRoot string
	remoteBase    string
	gitToken      string
	gitCAFile     string
	timeout       time.Duration
}

type ExactRepoCheckout struct {
	Workspace string
	Dir       string
	cleanup   func() error
}

func (c *ExactRepoCheckout) Cleanup() error {
	if c == nil || c.cleanup == nil {
		return nil
	}
	return c.cleanup()
}

func NewExactRepoMaterializer(cfg ExactRepoMaterializerConfig) (*ExactRepoMaterializer, error) {
	if !filepath.IsAbs(cfg.WorkspaceRoot) {
		return nil, errors.New("runtime: workspace root must be an absolute path")
	}
	if strings.ContainsAny(cfg.WorkspaceRoot, "\x00\r\n") {
		return nil, errors.New("runtime: workspace root contains a control character")
	}
	if err := validateRemoteBase(cfg.RemoteBase); err != nil {
		return nil, err
	}
	if strings.ContainsAny(cfg.GitToken, "\x00\r\n\t ") {
		return nil, errors.New("runtime: git token contains whitespace or a control character")
	}
	if cfg.GitToken != "" && !strings.HasPrefix(strings.ToLower(cfg.RemoteBase), "https://") {
		return nil, errors.New("runtime: git token requires an https remote base")
	}
	if err := validateGitCAFile(cfg.GitCAFile, cfg.RemoteBase); err != nil {
		return nil, err
	}
	if cfg.MaterializeTimeout <= 0 {
		return nil, errors.New("runtime: repository materialize timeout must be positive")
	}
	return &ExactRepoMaterializer{
		workspaceRoot: cfg.WorkspaceRoot,
		remoteBase:    strings.TrimSuffix(cfg.RemoteBase, "/"),
		gitToken:      cfg.GitToken,
		gitCAFile:     cfg.GitCAFile,
		timeout:       cfg.MaterializeTimeout,
	}, nil
}

func validateGitCAFile(path, remoteBase string) error {
	if path == "" {
		return nil
	}
	for _, r := range path {
		if r < 32 || r == 127 {
			return errors.New("runtime: git CA file contains a control character")
		}
	}
	if !filepath.IsAbs(path) {
		return errors.New("runtime: git CA file must be an absolute path")
	}
	if !strings.HasPrefix(strings.ToLower(remoteBase), "https://") {
		return errors.New("runtime: git CA file requires an https remote base")
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("runtime: stat git CA file: %w", err)
	}
	if info.IsDir() {
		return errors.New("runtime: git CA file must be a file")
	}
	return nil
}

func validateRemoteBase(raw string) error {
	if raw == "" {
		return errors.New("runtime: git remote base is required")
	}
	if strings.ContainsAny(raw, " \t\r\n\x00") {
		return errors.New("runtime: git remote base contains whitespace or a control character")
	}
	if strings.Contains(raw, "://") {
		return validateRemoteBaseURL(raw)
	}
	if !filepath.IsAbs(raw) {
		return errors.New("runtime: local git remote base must be an absolute path")
	}
	return nil
}

func validateRemoteBaseURL(raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme == "" || (parsed.Scheme != "file" && parsed.Host == "") {
		return errors.New("runtime: git remote base is not a valid URL")
	}
	if parsed.Scheme != "https" && parsed.Scheme != "file" {
		return errors.New("runtime: git remote base must use https, file, or an absolute local path")
	}
	if parsed.Scheme == "file" && parsed.Host != "" && parsed.Host != "localhost" {
		return errors.New("runtime: file git remote base must be local")
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return errors.New("runtime: git remote base must not carry credentials, query, or fragment")
	}
	return nil
}

func validExactSHA(sha string) bool {
	if len(sha) != 40 {
		return false
	}
	for _, r := range sha {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func validRepoSlug(repo string) bool {
	parts := strings.Split(repo, "/")
	return len(parts) == 2 && validRepoSlugPart(parts[0]) && validRepoSlugPart(parts[1])
}

func validRepoSlugPart(part string) bool {
	if part == "" || part == "." || part == ".." || len(part) > 100 {
		return false
	}
	for _, r := range part {
		if !validRepoSlugRune(r) {
			return false
		}
	}
	return true
}

func validRepoSlugRune(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.'
}

func (m *ExactRepoMaterializer) remote(repo string) (string, error) {
	if !validRepoSlug(repo) {
		return "", fmt.Errorf("runtime: invalid repository slug %q", repo)
	}
	return strings.TrimSuffix(m.remoteBase, "/") + "/" + repo, nil
}

func workspacePrefix(attemptID string) string {
	var b strings.Builder
	for _, r := range attemptID {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "attempt-"
	}
	return b.String() + "-"
}

// RequiresHTTPSAuth reports whether the materializer's remote base uses HTTPS
// and therefore expects per-attempt dynamic git credentials from Plane 2.
func (m *ExactRepoMaterializer) RequiresHTTPSAuth() bool {
	return strings.HasPrefix(strings.ToLower(m.remoteBase), "https://")
}

func (m *ExactRepoMaterializer) gitEnv(workspace, token string) ([]string, error) {
	home := filepath.Join(workspace, "home")
	tmp := filepath.Join(workspace, "tmp")
	if err := os.MkdirAll(home, 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(tmp, 0o700); err != nil {
		return nil, err
	}
	emptyConfig := filepath.Join(workspace, "gitconfig")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		return nil, err
	}
	env := make([]string, 0, 8)
	if path, ok := os.LookupEnv("PATH"); ok {
		env = append(env, "PATH="+path)
	}
	env = append(env,
		"HOME="+home,
		"TMPDIR="+tmp,
		"GIT_CONFIG_NOSYSTEM=1",
		"GIT_CONFIG_GLOBAL="+emptyConfig,
		"GIT_TERMINAL_PROMPT=0",
	)
	type gitConfigEntry struct{ key, value string }
	entries := make([]gitConfigEntry, 0, 2)
	if token != "" {
		basic := base64.StdEncoding.EncodeToString([]byte("x-access-token:" + token))
		entries = append(entries, gitConfigEntry{key: "http." + m.remoteBase + ".extraheader", value: "AUTHORIZATION: basic " + basic})
	}
	if m.gitCAFile != "" {
		entries = append(entries, gitConfigEntry{key: "http." + m.remoteBase + ".sslcainfo", value: m.gitCAFile})
	}
	if len(entries) != 0 {
		env = append(env, "GIT_CONFIG_COUNT="+strconv.Itoa(len(entries)))
		for i, entry := range entries {
			env = append(env,
				"GIT_CONFIG_KEY_"+strconv.Itoa(i)+"="+entry.key,
				"GIT_CONFIG_VALUE_"+strconv.Itoa(i)+"="+entry.value,
			)
		}
	}
	return env, nil
}

var errMaterializeDeadline = errors.New("repository materialization deadline exceeded")

// Record whether exec asked the OS to kill Git. Looking only at ctx.Err
// can mislabel an unrelated SIGKILL when a deadline expires later.
func observedGitCommand(ctx context.Context, args ...string) (*exec.Cmd, *atomic.Bool) {
	cmd := exec.CommandContext(ctx, "git", args...)
	configureProcessGroup(cmd)
	var cancelAccepted atomic.Bool
	cmd.Cancel = func() error {
		err := killProcessGroup(cmd)
		if cancelKillAccepted(err) {
			cancelAccepted.Store(true)
		}
		return err
	}
	return cmd, &cancelAccepted
}

// Preserve both the Git failure and the cancellation category without exposing
// arbitrary parent causes, command arguments, or collected process output.
func gitInterruption(ctx context.Context, err error, elapsed time.Duration, cancelAccepted bool) error {
	if ctx.Err() == nil || (!cancelAccepted && !errors.Is(err, ctx.Err())) {
		return nil
	}
	// A kill request can succeed for an exited child that has not been
	// reaped. An ordinary process exit still carries the Git failure.
	var exit *exec.ExitError
	if errors.As(err, &exit) && exit.Exited() {
		return nil
	}
	if errors.Is(context.Cause(ctx), errMaterializeDeadline) {
		return fmt.Errorf("%w (git elapsed %s): %w: %w", errMaterializeDeadline, elapsed, ctx.Err(), err)
	}
	return fmt.Errorf("parent context (git elapsed %s): %w: %w", elapsed, ctx.Err(), err)
}

func (m *ExactRepoMaterializer) runGit(ctx context.Context, env []string, args ...string) error {
	cmd, observed := observedGitCommand(ctx, args...)
	cmd.Env = env
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	started := time.Now()
	if err := cmd.Run(); err != nil {
		if interrupted := gitInterruption(ctx, err, time.Since(started), observed.Load()); interrupted != nil {
			return interrupted
		}
		text := strings.TrimSpace(output.String())
		if len(text) > 512 {
			text = text[:512]
		}
		if text == "" {
			return fmt.Errorf("git %s: %w", args[0], err)
		}
		return fmt.Errorf("git %s: %w: %s", args[0], err, text)
	}
	return nil
}

func (m *ExactRepoMaterializer) gitOutput(ctx context.Context, env []string, args ...string) (string, error) {
	cmd, observed := observedGitCommand(ctx, args...)
	cmd.Env = env
	started := time.Now()
	out, err := cmd.Output()
	if err != nil {
		if interrupted := gitInterruption(ctx, err, time.Since(started), observed.Load()); interrupted != nil {
			return "", interrupted
		}
		return "", fmt.Errorf("git %s: %w", args[0], err)
	}
	return strings.TrimSpace(string(out)), nil
}

func (m *ExactRepoMaterializer) prepareWorkspace(attemptID string) (string, string, error) {
	if err := os.MkdirAll(m.workspaceRoot, 0o700); err != nil {
		return "", "", fmt.Errorf("runtime: create workspace root: %w", err)
	}
	workspace, err := os.MkdirTemp(m.workspaceRoot, workspacePrefix(attemptID))
	if err != nil {
		return "", "", fmt.Errorf("runtime: create attempt workspace: %w", err)
	}
	repoDir := filepath.Join(workspace, "repo")
	if err := os.Mkdir(repoDir, 0o700); err != nil {
		_ = os.RemoveAll(workspace)
		return "", "", fmt.Errorf("runtime: create repository workspace: %w", err)
	}
	return workspace, repoDir, nil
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
	workspace, repoDir, err := m.prepareWorkspace(attemptID)
	if err != nil {
		return nil, err
	}
	checkout := &ExactRepoCheckout{Workspace: workspace, Dir: repoDir, cleanup: func() error { return os.RemoveAll(workspace) }}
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
	if err := m.runGit(ctx, env, "init", "--quiet", repoDir); err != nil {
		return fail(fmt.Errorf("runtime: initialize repository workspace: %w", err))
	}
	if err := m.runGit(ctx, env, "-C", repoDir, "remote", "add", "origin", remote); err != nil {
		return fail(fmt.Errorf("runtime: configure repository remote: %w", err))
	}
	if err := m.fetchExactHead(ctx, env, repoDir, impact); err != nil {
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
