package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const (
	defaultMaxLines     = 500
	defaultBaselinePath = "tools/check-file-sizes/baseline.json"
)

var scanRoots = []string{"cmd", "internal", "tools"}

// Baseline holds the exact-ratchet line counts for pre-existing oversized Go files.
type Baseline struct {
	MaxLines int            `json:"max_lines"`
	Files    map[string]int `json:"files"`
}

func countFileLines(path string) (int, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	if len(data) == 0 {
		return 0, nil
	}
	lines := bytes.Count(data, []byte("\n"))
	if data[len(data)-1] != '\n' {
		lines++
	}
	return lines, nil
}

func shouldCheckGoFile(relPath string) bool {
	if !strings.HasSuffix(relPath, ".go") {
		return false
	}
	if strings.HasSuffix(relPath, "_test.go") || strings.HasSuffix(relPath, ".gen.go") {
		return false
	}
	return relPath != "tests" && !strings.HasPrefix(relPath, "tests/") && !strings.Contains(relPath, "/tests/")
}

func scanGoFiles(root string) (map[string]int, error) {
	counts := map[string]int{}
	for _, dir := range scanRoots {
		start := filepath.Join(root, dir)
		info, err := os.Stat(start)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			continue
		}
		if err := walkGoDir(root, start, counts); err != nil {
			return nil, err
		}
	}
	return counts, nil
}

func walkGoDir(root, start string, counts map[string]int) error {
	return filepath.WalkDir(start, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if entry.IsDir() {
			if entry.Name() == "tests" || strings.HasPrefix(entry.Name(), ".") {
				return filepath.SkipDir
			}
			return nil
		}
		if !entry.Type().IsRegular() || !shouldCheckGoFile(rel) {
			return nil
		}
		lines, err := countFileLines(path)
		if err != nil {
			return err
		}
		counts[rel] = lines
		return nil
	})
}

func loadBaseline(path string) (Baseline, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Baseline{}, fmt.Errorf("read baseline %s: %w", path, err)
	}
	var b Baseline
	if err := json.Unmarshal(data, &b); err != nil {
		return Baseline{}, fmt.Errorf("parse baseline %s: %w", path, err)
	}
	if b.Files == nil {
		b.Files = map[string]int{}
	}
	return b, nil
}

func writeBaseline(path string, maxLines int, counts map[string]int) error {
	oversized := map[string]int{}
	for rel, lines := range counts {
		if lines > maxLines {
			oversized[rel] = lines
		}
	}
	payload := Baseline{
		MaxLines: maxLines,
		Files:    oversized,
	}
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}

func validate(counts map[string]int, baseline Baseline, maxLines int) []string {
	var violations []string
	if baseline.MaxLines != maxLines {
		violations = append(violations, fmt.Sprintf("baseline max_lines (%d) does not match --max-lines (%d)", baseline.MaxLines, maxLines))
	}

	paths := sortedKeys(counts)
	for _, rel := range paths {
		lines := counts[rel]
		allowed, inBaseline := baseline.Files[rel]
		if lines <= maxLines {
			if inBaseline {
				violations = append(violations, fmt.Sprintf("%s is now %d lines (<= %d); remove it from baseline", rel, lines, maxLines))
			}
			continue
		}
		if !inBaseline {
			violations = append(violations, fmt.Sprintf("%s has %d lines, exceeding the %d-line budget; split the file", rel, lines, maxLines))
			continue
		}
		if lines < allowed {
			violations = append(violations, fmt.Sprintf("%s shrank to %d lines; lower its baseline from %d", rel, lines, allowed))
		} else if lines > allowed {
			violations = append(violations, fmt.Sprintf("%s grew from %d to %d lines (ratchet ceiling %d)", rel, allowed, lines, allowed))
		}
	}

	for _, rel := range sortedKeys(baseline.Files) {
		allowed := baseline.Files[rel]
		if allowed <= maxLines {
			violations = append(violations, fmt.Sprintf("baseline entry %s has limit %d <= %d; remove it from baseline", rel, allowed, maxLines))
		}
		if _, exists := counts[rel]; !exists {
			violations = append(violations, fmt.Sprintf("baseline entry %s no longer exists; remove it from baseline", rel))
		}
	}
	return violations
}

func sortedKeys(m map[string]int) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func run(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("check-file-sizes", flag.ContinueOnError)
	flags.SetOutput(out)
	root := flags.String("root", ".", "repository root directory")
	maxLines := flags.Int("max-lines", defaultMaxLines, "maximum line count for non-baselined Go production files")
	baselinePath := flags.String("baseline", defaultBaselinePath, "path to exact-ratchet baseline JSON manifest")
	update := flags.Bool("update", false, "write current oversized files to baseline manifest")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *maxLines <= 0 {
		return fmt.Errorf("expected positive --max-lines and no positional arguments")
	}

	resolvedBaseline := *baselinePath
	if !filepath.IsAbs(resolvedBaseline) {
		resolvedBaseline = filepath.Join(*root, resolvedBaseline)
	}

	counts, err := scanGoFiles(*root)
	if err != nil {
		return err
	}
	if *update {
		if err := writeBaseline(resolvedBaseline, *maxLines, counts); err != nil {
			return err
		}
		_, err := fmt.Fprintf(out, "UPDATED: %s (%d files scanned)\n", resolvedBaseline, len(counts))
		return err
	}

	baseline, err := loadBaseline(resolvedBaseline)
	if err != nil {
		return err
	}
	violations := validate(counts, baseline, *maxLines)
	if len(violations) > 0 {
		for _, v := range violations {
			if _, err := fmt.Fprintf(out, "FAIL: %s\n", v); err != nil {
				return err
			}
		}
		return fmt.Errorf("file-size ratchet failed with %d violation(s)", len(violations))
	}
	_, err = fmt.Fprintf(out, "OK: %d Go production files within %d-line budget (%d ratcheted)\n", len(counts), *maxLines, len(baseline.Files))
	return err
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
