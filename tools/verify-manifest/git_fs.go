package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
)

func resolveRepoRoot(repoDir string) (string, error) {
	dir := repoDir
	if dir == "" {
		var err error
		dir, err = os.Getwd()
		if err != nil {
			return "", err
		}
	}
	out, err := gitRun(dir, "rev-parse", "--show-toplevel")
	if err != nil {
		return "", fmt.Errorf("not inside a git repository: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

func resolveBaseMetadata(root, baseRef, targetRef string) (string, string, error) {
	mbOut, err := gitRun(root, "merge-base", baseRef, targetRef)
	if err != nil {
		return "", "", fmt.Errorf("resolve merge-base(%s, %s): %w", baseRef, targetRef, err)
	}
	baseSHA := strings.TrimSpace(string(mbOut))
	if !isHexLen(baseSHA, 40) {
		return "", "", fmt.Errorf("unexpected merge-base SHA %q", baseSHA)
	}
	treeOut, err := gitRun(root, "rev-parse", baseSHA+"^{tree}")
	if err != nil {
		return "", "", fmt.Errorf("resolve base tree SHA for %s: %w", baseSHA, err)
	}
	baseTreeSHA := strings.TrimSpace(string(treeOut))
	if !isHexLen(baseTreeSHA, 40) {
		return "", "", fmt.Errorf("unexpected base tree SHA %q", baseTreeSHA)
	}
	return baseSHA, baseTreeSHA, nil
}

func ensureCleanExcept(root, ignoreRel string) error {
	out, err := gitRun(root, "status", "--porcelain", "--untracked-files=all", "-z")
	if err != nil {
		return fmt.Errorf("check git status: %w", err)
	}
	var dirty []string
	for _, entry := range splitNUL(out) {
		if len(entry) < 4 {
			continue
		}
		p := filepath.ToSlash(entry[3:])
		if p == ignoreRel {
			continue
		}
		dirty = append(dirty, entry)
	}
	if len(dirty) > 0 {
		return fmt.Errorf("working tree is not clean (%d dirty path(s): %s)", len(dirty), strings.Join(dirty, ", "))
	}
	return nil
}

func ensureNoUntrackedExcept(root, ignoreRel string) error {
	out, err := gitRun(root, "ls-files", "--others", "--exclude-standard", "-z")
	if err != nil {
		return fmt.Errorf("list untracked files: %w", err)
	}
	var untracked []string
	for _, p := range splitNUL(out) {
		p = filepath.ToSlash(p)
		if p == "" || p == ignoreRel {
			continue
		}
		untracked = append(untracked, p)
	}
	if len(untracked) > 0 {
		slices.Sort(untracked)
		return fmt.Errorf("uncovered untracked file(s) not in manifest: %s", strings.Join(untracked, ", "))
	}
	return nil
}

func listChangedFiles(root, baseSHA, targetRef, excludeRel string, commitRange bool) ([]FileEntry, error) {
	args := []string{"diff", "--name-status", "--no-renames", "-z"}
	if commitRange {
		args = append(args, baseSHA+"..."+targetRef)
	} else {
		args = append(args, baseSHA)
	}
	out, err := gitRun(root, args...)
	if err != nil {
		return nil, fmt.Errorf("git diff %s: %w", strings.Join(args, " "), err)
	}
	tokens := splitNUL(out)
	if len(tokens)%2 != 0 {
		return nil, fmt.Errorf("unexpected git diff --name-status -z output length %d", len(tokens))
	}
	entries := make([]FileEntry, 0, len(tokens)/2)
	for i := 0; i < len(tokens); i += 2 {
		status := tokens[i]
		p := filepath.ToSlash(tokens[i+1])
		if p == excludeRel {
			continue
		}
		entries = append(entries, FileEntry{Path: p, Status: status})
	}
	slices.SortFunc(entries, func(a, b FileEntry) int {
		return cmp.Compare(a.Path, b.Path)
	})
	return entries, nil
}

func readSourceBytes(root, gitRef, rel string) ([]byte, error) {
	cleanRel, err := validateStrictRelPath(rel)
	if err != nil {
		return nil, err
	}
	if gitRef == "" {
		return readRepoFile(root, cleanRel)
	}
	return gitRun(root, "show", gitRef+":"+cleanRel)
}

func sourceFileExists(root, gitRef, rel string) (bool, error) {
	cleanRel, err := validateStrictRelPath(rel)
	if err != nil {
		return false, err
	}
	if gitRef == "" {
		return repoFileExists(root, cleanRel)
	}
	cmd := exec.CommandContext(context.Background(), "git", "cat-file", "-e", gitRef+":"+cleanRel) //nolint:gosec // internal developer tool invokes controlled subprocess
	cmd.Dir = root
	err = cmd.Run()
	return err == nil, nil
}

func readRepoFile(root, rel string) ([]byte, error) {
	cleanRoot, cleanRel, _, err := resolveContainedPath(root, rel)
	if err != nil {
		return nil, err
	}
	repoRoot, err := os.OpenRoot(cleanRoot)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = repoRoot.Close()
	}()
	f, err := repoRoot.Open(cleanRel)
	if err != nil {
		return nil, err
	}
	defer func() {
		_ = f.Close()
	}()
	return io.ReadAll(f)
}

func repoFileExists(root, rel string) (bool, error) {
	cleanRoot, cleanRel, _, err := resolveContainedPath(root, rel)
	if err != nil {
		return false, err
	}
	repoRoot, err := os.OpenRoot(cleanRoot)
	if err != nil {
		return false, err
	}
	defer func() {
		_ = repoRoot.Close()
	}()
	_, err = repoRoot.Stat(cleanRel)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, err
}

func gitRun(dir string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(context.Background(), "git", args...) //nolint:gosec // internal developer tool invokes controlled subprocess
	cmd.Dir = dir
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %s", err, msg)
	}
	return stdout.Bytes(), nil
}

func marshalManifest(m *Manifest) ([]byte, error) {
	if m.Checks == nil {
		m.Checks = []string{}
	}
	if m.ChangedFiles == nil {
		m.ChangedFiles = []FileEntry{}
	}
	if m.ProofArtifacts == nil {
		m.ProofArtifacts = []ProofArtifact{}
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(data, '\n'), nil
}

func writeFileAtomic(dst string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(dst), ".verified-manifest-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return os.Rename(tmpName, dst)
}

func hashRepoFile(root, rel string) (string, error) {
	data, err := readRepoFile(root, rel)
	if err != nil {
		return "", err
	}
	return sha256Hex(data), nil
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func splitNUL(data []byte) []string {
	if len(data) == 0 {
		return nil
	}
	raw := bytes.Split(data, []byte{0})
	if len(raw) > 0 && len(raw[len(raw)-1]) == 0 {
		raw = raw[:len(raw)-1]
	}
	out := make([]string, 0, len(raw))
	for _, b := range raw {
		out = append(out, string(b))
	}
	return out
}

func splitSortedUnique(csv string) []string {
	if strings.TrimSpace(csv) == "" {
		return nil
	}
	seen := make(map[string]struct{})
	var out []string
	for part := range strings.SplitSeq(csv, ",") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}

func normalizeRelPath(p string) (string, error) {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" || filepath.IsAbs(trimmed) || strings.HasPrefix(trimmed, "/") || strings.Contains(trimmed, "\\") {
		return "", fmt.Errorf("path must be repository-relative: %q", p)
	}
	clean := filepath.ToSlash(filepath.Clean(trimmed))
	if clean == "" || clean == "." || strings.HasPrefix(clean, "/") || strings.HasPrefix(clean, "../") || clean == ".." {
		return "", fmt.Errorf("path must be repository-relative: %q", p)
	}
	return clean, nil
}

func validateStrictRelPath(raw string) (string, error) {
	norm, err := normalizeRelPath(raw)
	if err != nil {
		return "", err
	}
	if norm != raw {
		return "", fmt.Errorf("path must be normalized repository-relative: %q", raw)
	}
	return norm, nil
}

func resolveContainedPath(root, rel string) (string, string, string, error) {
	cleanRel, err := validateStrictRelPath(rel)
	if err != nil {
		return "", "", "", err
	}
	cleanRoot, err := filepath.Abs(filepath.Clean(root))
	if err != nil {
		return "", "", "", fmt.Errorf("resolve repository root %q: %w", root, err)
	}
	target := filepath.Join(cleanRoot, filepath.FromSlash(cleanRel))
	relCheck, err := filepath.Rel(cleanRoot, target)
	if err != nil {
		return "", "", "", fmt.Errorf("verify containment for %q: %w", rel, err)
	}
	relSlash := filepath.ToSlash(relCheck)
	if relSlash == "." || relSlash == ".." || strings.HasPrefix(relSlash, "../") || filepath.IsAbs(relCheck) {
		return "", "", "", fmt.Errorf("path escapes repository root: %q", rel)
	}
	return cleanRoot, cleanRel, target, nil
}

func isHexLen(s string, want int) bool {
	if len(s) != want {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
