package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const defaultMaxLines = 500

var scanRoots = []string{"cmd", "internal", "tools"}

type baselineManifest struct {
	SchemaVersion int            `json:"schema_version"`
	MaxLines      int            `json:"max_lines"`
	Files         map[string]int `json:"files"`
}

func countLines(data []byte) int {
	if len(data) == 0 {
		return 0
	}
	n := bytes.Count(data, []byte("\n"))
	if data[len(data)-1] != '\n' {
		n++
	}
	return n
}

func isIncludedGoFile(relPath string) bool {
	if !strings.HasSuffix(relPath, ".go") {
		return false
	}
	if strings.HasSuffix(relPath, "_test.go") || strings.HasSuffix(relPath, ".gen.go") {
		return false
	}
	if relPath == "tests" || strings.HasPrefix(relPath, "tests/") {
		return false
	}
	return true
}

func scanProductionGoFiles(root string) (map[string]int, error) {
	counts := make(map[string]int)
	for _, dir := range scanRoots {
		fullDir := filepath.Join(root, dir)
		if _, err := os.Stat(fullDir); os.IsNotExist(err) {
			continue
		} else if err != nil {
			return nil, fmt.Errorf("stat %s: %w", dir, err)
		}
		err := filepath.WalkDir(fullDir, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() {
				if entry.Name() == "tests" {
					return filepath.SkipDir
				}
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			relSlash := filepath.ToSlash(rel)
			if !isIncludedGoFile(relSlash) {
				return nil
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return fmt.Errorf("read %s: %w", relSlash, err)
			}
			counts[relSlash] = countLines(data)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return counts, nil
}

func loadBaseline(path string) (baselineManifest, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return baselineManifest{}, fmt.Errorf("read baseline %s: %w", path, err)
	}
	var manifest baselineManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return baselineManifest{}, fmt.Errorf("parse baseline %s: %w", path, err)
	}
	if manifest.SchemaVersion != 1 {
		return baselineManifest{}, fmt.Errorf("baseline %s: unsupported schema_version %d", path, manifest.SchemaVersion)
	}
	if manifest.Files == nil {
		manifest.Files = map[string]int{}
	}
	return manifest, nil
}

func writeBaseline(path string, counts map[string]int, maxLines int) error {
	files := make(map[string]int)
	for rel, lines := range counts {
		if lines > maxLines {
			files[rel] = lines
		}
	}
	manifest := baselineManifest{
		SchemaVersion: 1,
		MaxLines:      maxLines,
		Files:         files,
	}
	encoded, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("encode baseline: %w", err)
	}
	encoded = append(encoded, '\n')
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("mkdir baseline dir: %w", err)
	}
	return os.WriteFile(path, encoded, 0o644)
}

func evaluate(counts map[string]int, baseline baselineManifest, maxLines int) []string {
	var violations []string
	if baseline.MaxLines != maxLines {
		violations = append(violations, fmt.Sprintf("baseline max_lines=%d does not match configured limit %d", baseline.MaxLines, maxLines))
	}
	baselinePaths := make([]string, 0, len(baseline.Files))
	for rel := range baseline.Files {
		baselinePaths = append(baselinePaths, rel)
	}
	sort.Strings(baselinePaths)
	for _, rel := range baselinePaths {
		limit := baseline.Files[rel]
		if limit <= maxLines {
			violations = append(violations, fmt.Sprintf("baseline entry %s=%d must exceed %d lines", rel, limit, maxLines))
		}
	}

	paths := make([]string, 0, len(counts))
	for rel := range counts {
		paths = append(paths, rel)
	}
	sort.Strings(paths)
	for _, rel := range paths {
		lines := counts[rel]
		if limit, ok := baseline.Files[rel]; ok {
			if lines > limit {
				violations = append(violations, fmt.Sprintf("%s: %d lines exceeds ratcheted baseline %d (shrink or refactor; do not grow)", rel, lines, limit))
			}
			continue
		}
		if lines > maxLines {
			violations = append(violations, fmt.Sprintf("%s: %d lines exceeds %d-line budget", rel, lines, maxLines))
		}
	}
	return violations
}

func run(args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("check-file-sizes", flag.ContinueOnError)
	fs.SetOutput(stderr)
	root := fs.String("root", ".", "repository root directory")
	maxLines := fs.Int("max-lines", defaultMaxLines, "maximum lines for non-baselined production Go files")
	baselinePath := fs.String("baseline", "tools/check-file-sizes/baseline.json", "exact-ratchet baseline manifest path")
	writeFlag := fs.Bool("write-baseline", false, "write baseline manifest from current files over max-lines")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 || *maxLines <= 0 {
		return fmt.Errorf("expected no positional arguments and --max-lines > 0")
	}

	counts, err := scanProductionGoFiles(*root)
	if err != nil {
		return err
	}
	resolvedBaseline := *baselinePath
	if !filepath.IsAbs(resolvedBaseline) {
		resolvedBaseline = filepath.Join(*root, resolvedBaseline)
	}
	if *writeFlag {
		if err := writeBaseline(resolvedBaseline, counts, *maxLines); err != nil {
			return err
		}
		_, err := fmt.Fprintf(stdout, "Wrote baseline manifest %s (%d files scanned)\n", resolvedBaseline, len(counts))
		return err
	}

	manifest, err := loadBaseline(resolvedBaseline)
	if err != nil {
		return err
	}
	violations := evaluate(counts, manifest, *maxLines)
	if len(violations) > 0 {
		for _, v := range violations {
			if _, err := fmt.Fprintf(stderr, "FAIL: %s\n", v); err != nil {
				return err
			}
		}
		return fmt.Errorf("go file-size line budget check failed with %d violation(s)", len(violations))
	}
	_, err = fmt.Fprintf(stdout, "OK: %d production Go files within %d-line budget (%d ratcheted)\n", len(counts), *maxLines, len(manifest.Files))
	return err
}

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		_, _ = fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
