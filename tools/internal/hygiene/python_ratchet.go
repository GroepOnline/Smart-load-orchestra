package hygiene

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
)

// PythonRatchetManifest records the shrink-only allowlist of remaining legacy Python files.
type PythonRatchetManifest struct {
	SchemaVersion int      `json:"schema_version"`
	MaxFiles      int      `json:"max_files"`
	AllowedFiles  []string `json:"allowed_files"`
}

// PythonRatchetOptions configures a no-new-Python ratchet check.
type PythonRatchetOptions struct {
	RepoRoot     string
	ManifestPath string
	BaseRef      string
	Staged       bool
}

var workflowPythonRe = regexp.MustCompile(
	`(?i)(^|[^A-Za-z0-9_.-])python3?(\s|$)|shell\s*:\s*["']?python3?\b|actions/setup-python|astral-sh/setup-uv`,
)

var docPythonDriftRe = regexp.MustCompile(
	`(?i)(\.py\b|requirements\.txt\b|\bpip[0-9]*\s+install\b|\bruff\b)`,
)

var excludedPythonDriftDocs = map[string]struct{}{
	".agents/learn/CHANGELOG.md": {},
	".agents/learn/LEARNED.md":   {},
}

// CheckNoNewPython enforces the no-new-Python ratchet across tracked files and git diffs.
func CheckNoNewPython(opts PythonRatchetOptions, stderr io.Writer) int {
	root := opts.RepoRoot
	if root == "" {
		root = "."
	}
	manifestPath := opts.ManifestPath
	if manifestPath == "" {
		manifestPath = filepath.Join(root, "configs", "python-ratchet.json")
	}

	var problems []string
	if opts.Staged {
		problems = append(problems, checkGitDiffRatchet(root, "", true)...)
	} else {
		problems = append(problems, checkTrackedManifestRatchet(root, manifestPath)...)
		if opts.BaseRef != "" {
			problems = append(problems, checkGitDiffRatchet(root, opts.BaseRef, false)...)
		} else if hasMergeBase(root, "origin/main", "HEAD") {
			problems = append(problems, checkGitDiffRatchet(root, "origin/main", false)...)
		}
	}

	if len(problems) > 0 {
		for _, p := range problems {
			_, _ = fmt.Fprintf(stderr, "FAIL: %s\n", p)
		}
		return 1
	}
	return 0
}

func checkTrackedManifestRatchet(root, manifestPath string) []string {
	raw, err := os.ReadFile(manifestPath) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		return []string{fmt.Sprintf("cannot read python ratchet manifest %s: %v", manifestPath, err)}
	}
	var manifest PythonRatchetManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return []string{fmt.Sprintf("invalid python ratchet manifest %s: %v", manifestPath, err)}
	}
	if manifest.SchemaVersion != 1 {
		return []string{fmt.Sprintf("python ratchet manifest schema_version must be 1 (got %d)", manifest.SchemaVersion)}
	}
	if manifest.MaxFiles < len(manifest.AllowedFiles) {
		return []string{fmt.Sprintf("python ratchet manifest max_files (%d) < allowed_files (%d)", manifest.MaxFiles, len(manifest.AllowedFiles))}
	}

	tracked, err := listTrackedPythonFiles(root)
	if err != nil {
		return []string{fmt.Sprintf("cannot list tracked .py files: %v", err)}
	}

	allowed := make(map[string]struct{}, len(manifest.AllowedFiles))
	for _, path := range manifest.AllowedFiles {
		allowed[path] = struct{}{}
	}

	var problems []string
	if len(tracked) > manifest.MaxFiles {
		problems = append(problems, fmt.Sprintf(
			"tracked .py file count %d exceeds ratchet ceiling %d",
			len(tracked), manifest.MaxFiles,
		))
	}
	for _, path := range tracked {
		if _, ok := allowed[path]; !ok {
			problems = append(problems, fmt.Sprintf(
				"new or unallowlisted Python file tracked: %s (no-new-Python ratchet forbids adding .py files; use Go in tools/cmd/slo-tool)",
				path,
			))
		}
	}
	if manifest.MaxFiles == 0 {
		problems = append(problems, checkDocsNoPythonDrift(root)...)
	}
	return problems
}

func checkDocsNoPythonDrift(root string) []string {
	docs, err := listTrackedDocFiles(root)
	if err != nil {
		return []string{fmt.Sprintf("cannot list tracked markdown docs: %v", err)}
	}
	var problems []string
	for _, rel := range docs {
		if _, excluded := excludedPythonDriftDocs[filepath.ToSlash(rel)]; excluded {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(root, rel)) //nolint:gosec // internal tool reads workspace file path
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			problems = append(problems, fmt.Sprintf("cannot read doc %s: %v", rel, err))
			continue
		}
		problems = append(problems, scanDocForPythonDrift(rel, string(raw))...)
	}
	return problems
}

func listTrackedDocFiles(root string) ([]string, error) {
	out, err := runGit(root, "ls-files", "-z", "--", "README.md", "docs/*.md", ".agents/*.md")
	if err != nil {
		return nil, err
	}
	var files []string
	for part := range bytes.SplitSeq(out, []byte{0}) {
		if len(part) == 0 {
			continue
		}
		files = append(files, string(part))
	}
	slices.Sort(files)
	return files, nil
}

func scanDocForPythonDrift(rel, content string) []string {
	var problems []string
	for idx, line := range strings.Split(content, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		if docPythonDriftRe.MatchString(trimmed) {
			problems = append(problems, fmt.Sprintf(
				"stale Python tooling reference in %s:%d: %s (Python tooling was retired; use Go slo-tool)",
				rel, idx+1, trimmed,
			))
		}
	}
	return problems
}

func listTrackedPythonFiles(root string) ([]string, error) {
	out, err := runGit(root, "ls-files", "-z", "--", "*.py")
	if err != nil {
		return nil, err
	}
	var files []string
	for part := range bytes.SplitSeq(out, []byte{0}) {
		if len(part) == 0 {
			continue
		}
		rel := string(part)
		if _, err := os.Stat(filepath.Join(root, rel)); err != nil {
			continue
		}
		files = append(files, rel)
	}
	slices.Sort(files)
	return files, nil
}

func checkGitDiffRatchet(root, baseRef string, staged bool) []string {
	var problems []string

	addedPy, err := diffAddedPythonFiles(root, baseRef, staged)
	if err != nil {
		return []string{fmt.Sprintf("failed to inspect added .py files: %v", err)}
	}
	for _, path := range addedPy {
		problems = append(problems, fmt.Sprintf(
			"new Python file added: %s (no-new-Python ratchet forbids adding .py files; use Go in tools/cmd/slo-tool)",
			path,
		))
	}

	wfHits, err := diffAddedWorkflowPythonLines(root, baseRef, staged)
	if err != nil {
		return append(problems, fmt.Sprintf("failed to inspect workflow diff for python3: %v", err))
	}
	for _, hit := range wfHits {
		problems = append(problems, fmt.Sprintf(
			"new Python workflow invocation in %s: %s (use Go slo-tool or jq instead)",
			hit.File, hit.Line,
		))
	}
	return problems
}

func diffAddedPythonFiles(root, baseRef string, staged bool) ([]string, error) {
	args := []string{"diff", "--no-renames", "--name-only", "--diff-filter=A", "-z"}
	if staged {
		args = append(args, "--cached")
	} else {
		args = append(args, baseRef+"...HEAD")
	}
	args = append(args, "--", "*.py")

	out, err := runGit(root, args...)
	if err != nil {
		return nil, err
	}
	var added []string
	for part := range bytes.SplitSeq(out, []byte{0}) {
		if len(part) == 0 {
			continue
		}
		added = append(added, string(part))
	}
	slices.Sort(added)
	return added, nil
}

type workflowPythonHit struct {
	File string
	Line string
}

func diffAddedWorkflowPythonLines(root, baseRef string, staged bool) ([]workflowPythonHit, error) {
	args := []string{
		"diff", "--no-color", "--no-ext-diff", "--no-textconv",
		"--no-renames", "--no-relative", "-U0",
	}
	if staged {
		args = append(args, "--cached")
	} else {
		args = append(args, baseRef+"...HEAD")
	}
	args = append(args, "--", ".github/workflows/*.yml", ".github/workflows/*.yaml")

	out, err := runGit(root, args...)
	if err != nil {
		return nil, err
	}
	return scanWorkflowDiffForPython(string(out)), nil
}

// scanWorkflowDiffForPython scans unified diff output for newly added lines that invoke Python.
func scanWorkflowDiffForPython(diffText string) []workflowPythonHit {
	var hits []workflowPythonHit
	currentFile := ""
	inHunk := false
	for line := range strings.SplitSeq(diffText, "\n") {
		if strings.HasPrefix(line, "diff --git ") {
			inHunk = false
			currentFile = extractDiffPath(line)
			continue
		}
		if strings.HasPrefix(line, "@@ ") {
			inHunk = true
			continue
		}
		if !inHunk || !strings.HasPrefix(line, "+") {
			continue
		}
		added := strings.TrimSpace(line[1:])
		if added == "" || strings.HasPrefix(added, "#") {
			continue
		}
		if workflowPythonRe.MatchString(added) {
			hits = append(hits, workflowPythonHit{File: currentFile, Line: added})
		}
	}
	return hits
}

func extractDiffPath(header string) string {
	_, after, ok := strings.CutLast(header, " b/")
	if !ok {
		return header
	}
	return after
}

func hasMergeBase(root, baseRef, headRef string) bool {
	_, err := runGit(root, "merge-base", baseRef, headRef)
	return err == nil
}

func runGit(root string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(context.Background(), "git", args...) //nolint:gosec // internal developer tool invokes controlled subprocess
	cmd.Dir = root
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg == "" {
			return nil, err
		}
		return nil, errors.New(msg)
	}
	return stdout.Bytes(), nil
}
