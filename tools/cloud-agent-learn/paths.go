package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

var validLayers = []string{"repo", "org"}

func expandHome(p string) string {
	if p == "~" || strings.HasPrefix(p, "~/") {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, strings.TrimPrefix(p, "~"))
		}
	}
	return p
}

func resolveAbs(p string) string {
	abs, err := filepath.Abs(expandHome(p))
	if err != nil {
		return p
	}
	return abs
}

func isDir(p string) bool {
	info, err := os.Stat(p)
	return err == nil && info.IsDir()
}

func isFile(p string) bool {
	info, err := os.Stat(p)
	return err == nil && !info.IsDir()
}

func repoRoot() string {
	if env := os.Getenv("CHEF_LEARN_REPO_ROOT"); env != "" {
		return resolveAbs(env)
	}
	if cwd, err := os.Getwd(); err == nil {
		for cur := cwd; ; cur = filepath.Dir(cur) {
			if (isDir(filepath.Join(cur, ".agents")) || isDir(filepath.Join(cur, ".cursor"))) &&
				(isDir(filepath.Join(cur, "tools")) || isDir(filepath.Join(cur, "scripts"))) {
				return cur
			}
			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
		}
		return cwd
	}
	return "."
}

func repoSlug() string {
	name := strings.TrimSpace(filepath.Base(repoRoot()))
	if name == "" || name == "." || name == "/" {
		return "repo"
	}
	return name
}

func runtimeRoot() string {
	if env := os.Getenv("CHEF_LEARN_RUNTIME_ROOT"); env != "" {
		return resolveAbs(env)
	}
	home, err := os.UserHomeDir()
	if err != nil {
		home = "."
	}
	return filepath.Join(home, ".local", "share", "chefgroep", "learn")
}

func trackedOrgDir() string {
	if env := os.Getenv("CHEF_LEARN_ORG_TRACKED"); env != "" {
		p := resolveAbs(env)
		if isDir(p) {
			return p
		}
		return ""
	}
	sibling := filepath.Join(filepath.Dir(repoRoot()), "chefgroep-skills", "skills", "continual-learn", "org")
	if isDir(sibling) {
		return sibling
	}
	return ""
}

func layerMDDir(layer string) (string, error) {
	switch layer {
	case "repo":
		root := repoRoot()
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
			return resolveAbs(env), nil
		}
		return filepath.Join(runtimeRoot(), "org"), nil
	default:
		return "", fmt.Errorf("cloud-agent-learn: unknown layer %q", layer)
	}
}

func opsPath(layer string) (string, error) {
	switch layer {
	case "repo":
		return filepath.Join(runtimeRoot(), "repo", repoSlug(), "operations.log"), nil
	case "org":
		return filepath.Join(runtimeRoot(), "org", "operations.log"), nil
	default:
		return "", fmt.Errorf("cloud-agent-learn: unknown layer %q", layer)
	}
}

func externalQueueDir() string {
	return filepath.Join(runtimeRoot(), "external-queue")
}

func externalDeadDir() string {
	return filepath.Join(runtimeRoot(), "external-dead-letter")
}

func hookPlatform() string {
	if explicit := strings.TrimSpace(os.Getenv("CHEF_LEARN_AGENT_PLATFORM")); explicit != "" {
		return truncateStr(explicit, 40)
	}
	if os.Getenv("CURSOR_PROJECT_DIR") != "" || os.Getenv("CURSOR_AGENT_ID") != "" {
		return "cursor"
	}
	if os.Getenv("CLAUDE_PROJECT_DIR") != "" || os.Getenv("CLAUDE_CODE") != "" {
		return "claude-code"
	}
	return "unknown"
}

func truncateStr(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen]
}

func withLockedDir(dir string, fn func() int) int {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return 1
	}
	fd, err := syscall.Open(dir, syscall.O_RDONLY|syscall.O_DIRECTORY, 0)
	if err != nil {
		return 1
	}
	defer func() { _ = syscall.Close(fd) }()
	if err := syscall.Flock(fd, syscall.LOCK_EX); err != nil {
		return 1
	}
	defer func() { _ = syscall.Flock(fd, syscall.LOCK_UN) }()
	return fn()
}

var renameFileFn = os.Rename

func atomicWrite(path, text string) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".learn-*")
	if err != nil {
		return err
	}
	tmpName := f.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := f.WriteString(text); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if info, err := os.Stat(path); err == nil {
		_ = os.Chmod(tmpName, info.Mode().Perm())
	}
	if err := renameFileFn(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}
