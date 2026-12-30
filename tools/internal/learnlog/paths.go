package learnlog

import (
	"encoding/json"
	"fmt"
	"github.com/GroepOnline/Smart-load-orchestra/internal/clock"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// Layers lists the supported learn-log layers.
var Layers = []string{"repo", "org"}

func expandHome(p string) string {
	if strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, p[2:])
		}
	}
	return p
}

func isDir(p string) bool {
	info, err := os.Stat(p) //nolint:gosec // internal tool operates on caller-specified workspace path
	return err == nil && info.IsDir()
}

// RepoRoot resolves the target repository root for the repo layer.
func RepoRoot() string {
	if env := os.Getenv("CHEF_LEARN_REPO_ROOT"); env != "" {
		abs, err := filepath.Abs(expandHome(env))
		if err == nil {
			return abs
		}
		return env
	}
	cur, err := os.Getwd()
	if err != nil {
		return "."
	}
	dir := cur
	for {
		if (isDir(filepath.Join(dir, ".agents")) || isDir(filepath.Join(dir, ".cursor"))) && isDir(filepath.Join(dir, "scripts")) {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return cur
		}
		dir = parent
	}
}

// RepoSlug returns the repository directory basename.
func RepoSlug() string {
	base := strings.TrimSpace(filepath.Base(RepoRoot()))
	if base == "" || base == "." || base == string(filepath.Separator) {
		return "repo"
	}
	return base
}

// RuntimeRoot resolves the runtime state directory for operations.log and webhook queues.
func RuntimeRoot() string {
	if env := os.Getenv("CHEF_LEARN_RUNTIME_ROOT"); env != "" {
		abs, err := filepath.Abs(expandHome(env))
		if err == nil {
			return abs
		}
		return env
	}
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "share", "chefgroep", "learn")
}

// TrackedOrgDir returns the optional tracked org directory if present.
func TrackedOrgDir() string {
	if env := os.Getenv("CHEF_LEARN_ORG_TRACKED"); env != "" {
		abs, err := filepath.Abs(expandHome(env))
		if err == nil && isDir(abs) {
			return abs
		}
		return ""
	}
	sibling := filepath.Join(filepath.Dir(RepoRoot()), "chefgroep-skills", "skills", "continual-learn", "org")
	if isDir(sibling) {
		return sibling
	}
	return ""
}

// LayerMDDir returns the markdown directory for layer ("repo" or "org").
func LayerMDDir(layer string) (string, error) {
	switch layer {
	case "repo":
		root := RepoRoot()
		agents := filepath.Join(root, ".agents", "learn")
		if isDir(agents) {
			return agents, nil
		}
		legacy := filepath.Join(root, ".cursor", "learn")
		if isDir(legacy) {
			return legacy, nil
		}
		return agents, nil
	case "org":
		if env := os.Getenv("CHEF_LEARN_ORG_ROOT"); env != "" {
			abs, err := filepath.Abs(expandHome(env))
			if err == nil {
				return abs, nil
			}
			return env, nil
		}
		return filepath.Join(RuntimeRoot(), "org"), nil
	default:
		return "", fmt.Errorf("cloud-agent-learn: unknown layer %q", layer)
	}
}

// OpsPath returns the operations.log path for layer.
func OpsPath(layer string) (string, error) {
	switch layer {
	case "repo":
		return filepath.Join(RuntimeRoot(), "repo", RepoSlug(), "operations.log"), nil
	case "org":
		return filepath.Join(RuntimeRoot(), "org", "operations.log"), nil
	default:
		return "", fmt.Errorf("cloud-agent-learn: unknown layer %q", layer)
	}
}

// ExternalQueueDir returns the directory for queued external webhook payloads.
func ExternalQueueDir() string {
	return filepath.Join(RuntimeRoot(), "external-queue")
}

// ExternalDeadDir returns the dead-letter directory for non-retryable 4xx webhook payloads.
func ExternalDeadDir() string {
	return filepath.Join(RuntimeRoot(), "external-dead-letter")
}

// HookPlatform identifies the calling agent platform from environment variables.
func HookPlatform() string {
	if explicit := strings.TrimSpace(os.Getenv("CHEF_LEARN_AGENT_PLATFORM")); explicit != "" {
		if len(explicit) > 40 {
			return explicit[:40]
		}
		return explicit
	}
	if os.Getenv("CURSOR_PROJECT_DIR") != "" || os.Getenv("CURSOR_AGENT_ID") != "" {
		return "cursor"
	}
	if os.Getenv("CLAUDE_PROJECT_DIR") != "" || os.Getenv("CLAUDE_CODE") != "" {
		return "claude-code"
	}
	return "unknown"
}

// WithLockedDir acquires an exclusive flock on dir for the duration of fn.
func WithLockedDir(dir string, fn func() error) error {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	f, err := os.Open(dir) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	defer func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN) }()
	return fn()
}

// AtomicWrite writes text to path via a temporary file in path's parent directory.
func AtomicWrite(path, text string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".learn-tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.WriteString(text); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if info, err := os.Stat(path); err == nil {
		_ = os.Chmod(tmpName, info.Mode().Perm())
	} else {
		_ = os.Chmod(tmpName, 0o600)
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func todayISO() string {
	return clock.Now().Format("2006-01-02")
}

func nowISO() string {
	return clock.NowUTC().Format("2006-01-02T15:04:05Z")
}

// RunInit creates missing CHANGELOG.md / LEARNED.md skeletons for the given layer(s).
func RunInit(layer string, stdout, stderr io.Writer) int {
	layers := resolveLayers(layer)
	for _, l := range layers {
		md, err := LayerMDDir(l)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		err = WithLockedDir(md, func() error {
			tracked := ""
			if l == "org" {
				tracked = TrackedOrgDir()
			}
			for _, item := range []struct {
				name string
				skel string
			}{
				{"CHANGELOG.md", ChangelogSkeleton(l)},
				{"LEARNED.md", LearnedSkeleton(l)},
			} {
				p := filepath.Join(md, item.name)
				if _, statErr := os.Stat(p); statErr == nil {
					continue
				}
				content := item.skel
				if tracked != "" {
					if raw, rErr := os.ReadFile(filepath.Join(tracked, item.name)); rErr == nil {
						content = string(raw)
					}
				}
				if wErr := AtomicWrite(p, content); wErr != nil {
					return wErr
				}
			}
			op, opErr := OpsPath(l)
			if opErr != nil {
				return opErr
			}
			if mkErr := os.MkdirAll(filepath.Dir(op), 0o750); mkErr != nil {
				return mkErr
			}
			_, _ = fmt.Fprintf(stdout, "init %s: md=%s ops=%s\n", l, md, op)
			return nil
		})
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
	}
	return 0
}

// RunPaths prints resolved learn-log layer paths as text or JSON.
func RunPaths(asJSON bool, stdout, stderr io.Writer) int {
	layerMap := make(map[string]map[string]string, len(Layers))
	for _, l := range Layers {
		md, err := LayerMDDir(l)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		op, err := OpsPath(l)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		layerMap[l] = map[string]string{
			"md":            md,
			"changelog":     filepath.Join(md, "CHANGELOG.md"),
			"learned":       filepath.Join(md, "LEARNED.md"),
			"operationsLog": op,
		}
	}
	payload := map[string]any{
		"repoRoot":    RepoRoot(),
		"runtimeRoot": RuntimeRoot(),
		"trackedOrg":  TrackedOrgDir(),
		"layers":      layerMap,
	}
	if asJSON {
		raw, _ := json.MarshalIndent(payload, "", "  ")
		_, _ = fmt.Fprintln(stdout, string(raw))
		return 0
	}
	tracked := TrackedOrgDir()
	if tracked == "" {
		tracked = "(none)"
	}
	_, _ = fmt.Fprintf(stdout, "repoRoot=%s\nruntimeRoot=%s\ntrackedOrg=%s\n", RepoRoot(), RuntimeRoot(), tracked)
	for _, l := range Layers {
		info := layerMap[l]
		_, _ = fmt.Fprintf(stdout, "%s: md=%s ops=%s\n", l, info["md"], info["operationsLog"])
	}
	return 0
}

func resolveLayers(layer string) []string {
	if layer == "all" {
		return Layers
	}
	return []string{layer}
}
