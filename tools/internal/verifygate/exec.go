package verifygate

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strings"
)

func resolveGitMetadata(root string) (string, string, string, error) {
	headSHA, err := gitOutput(root, "rev-parse", "HEAD")
	if err != nil {
		return "", "", "", errors.New("cannot resolve HEAD (commit changes first)")
	}
	treeSHA, err := gitOutput(root, "rev-parse", "HEAD^{tree}")
	if err != nil {
		return "", "", "", errors.New("cannot resolve HEAD^{tree}")
	}
	branch, err := gitOutput(root, "symbolic-ref", "--short", "HEAD")
	if err != nil || branch == "" {
		branch = "detached"
	}
	return headSHA, treeSHA, branch, nil
}

func dockerReachable(env []string) bool {
	if _, err := exec.LookPath("docker"); err != nil {
		return false
	}
	cmd := exec.CommandContext(context.Background(), "docker", "info")
	cmd.Env = env
	return cmd.Run() == nil
}

func envWithTmpdir(safeTmp string) []string {
	if safeTmp == "" {
		return os.Environ()
	}
	base := os.Environ()
	out := make([]string, 0, len(base)+1)
	for _, entry := range base {
		if !strings.HasPrefix(entry, "TMPDIR=") {
			out = append(out, entry)
		}
	}
	return append(out, "TMPDIR="+safeTmp)
}

func gitOutput(dir string, args ...string) (string, error) {
	raw, err := gitOutputRaw(dir, args...)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(raw)), nil
}

func gitOutputRaw(dir string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(context.Background(), "git", args...) //nolint:gosec // internal developer tool invokes controlled subprocess
	if dir != "" {
		cmd.Dir = dir
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("%w: %s", err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

func runStreaming(dir string, env []string, stdout, stderr io.Writer, name string, args ...string) error {
	cmd := exec.CommandContext(context.Background(), name, args...) //nolint:gosec // internal developer tool invokes controlled subprocess
	cmd.Dir = dir
	cmd.Env = env
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	return cmd.Run()
}

func splitNullSeparated(raw []byte) []string {
	parts := bytes.Split(raw, []byte{0})
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if len(p) > 0 {
			out = append(out, string(p))
		}
	}
	return out
}

func isExecutable(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir() && info.Mode()&0o111 != 0
}

func isFilePath(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func isDirPath(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.IsDir()
}

func makefileHasTarget(makefilePath, target string) bool {
	raw, err := os.ReadFile(makefilePath) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return false
	}
	for line := range strings.SplitSeq(string(raw), "\n") {
		if strings.HasPrefix(line, "\t") {
			continue
		}
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		targets, after, ok := strings.Cut(trimmed, ":")
		if !ok || strings.ContainsAny(targets, "=#") {
			continue
		}
		if strings.HasPrefix(after, "=") || strings.HasPrefix(after, ":=") || strings.HasPrefix(after, "::=") {
			continue
		}
		if slices.Contains(strings.Fields(targets), target) {
			return true
		}
	}
	return false
}
