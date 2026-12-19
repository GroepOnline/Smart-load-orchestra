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
	defaultDirs         = "cmd,internal,tools"
	defaultBaselinePath = "tools/check-file-sizes/baseline.json"
)

type baseline struct {
	MaxLines int            `json:"max_lines"`
	Ratchet  map[string]int `json:"ratchet"`
}

func countLines(path string) (int, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	if len(data) == 0 {
		return 0, nil
	}
	lines := bytes.Count(data, []byte{'\n'})
	if data[len(data)-1] != '\n' {
		lines++
	}
	return lines, nil
}

func isIncludedGoFile(relPath string) bool {
	if !strings.HasSuffix(relPath, ".go") {
		return false
	}
	if strings.HasSuffix(relPath, "_test.go") || strings.HasSuffix(relPath, ".gen.go") {
		return false
	}
	for _, segment := range strings.Split(relPath, "/") {
		if segment == "tests" {
			return false
		}
	}
	return true
}

func collectLineCounts(root string, dirs []string) (map[string]int, error) {
	counts := map[string]int{}
	for _, dir := range dirs {
		dir = strings.TrimSpace(dir)
		if dir == "" {
			continue
		}
		absDir := filepath.Join(root, dir)
		if _, err := os.Stat(absDir); errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err := walkGoDir(root, absDir, counts); err != nil {
			return nil, err
		}
	}
	return counts, nil
}

func walkGoDir(root, absDir string, counts map[string]int) error {
	return filepath.WalkDir(absDir, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if entry.Name() == "tests" {
				return filepath.SkipDir
			}
			return nil
		}
		if entry.Type()&fs.ModeSymlink != 0 {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if !isIncludedGoFile(rel) {
			return nil
		}
		lines, err := countLines(path)
		if err != nil {
			return err
		}
		counts[rel] = lines
		return nil
	})
}

func loadBaseline(path string, maxLines int, overrideMax bool) (baseline, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return baseline{}, err
	}
	var cfg baseline
	if err := json.Unmarshal(data, &cfg); err != nil {
		return baseline{}, fmt.Errorf("parse baseline %s: %w", path, err)
	}
	if overrideMax || cfg.MaxLines <= 0 {
		cfg.MaxLines = maxLines
	}
	if cfg.Ratchet == nil {
		cfg.Ratchet = map[string]int{}
	}
	return cfg, nil
}

func writeBaseline(path string, maxLines int, counts map[string]int) error {
	ratchet := map[string]int{}
	for file, lines := range counts {
		if lines > maxLines {
			ratchet[file] = lines
		}
	}
	payload, err := json.MarshalIndent(baseline{MaxLines: maxLines, Ratchet: ratchet}, "", "  ")
	if err != nil {
		return err
	}
	payload = append(payload, '\n')
	return os.WriteFile(path, payload, 0o600)
}

func checkCounts(out io.Writer, counts map[string]int, cfg baseline) error {
	files := sortedKeys(counts)
	var violations []string
	for _, file := range files {
		lines := counts[file]
		limit, ratcheted := cfg.Ratchet[file]
		if !ratcheted {
			if lines > cfg.MaxLines {
				violations = append(violations, fmt.Sprintf("%s: %d lines exceeds %d-line budget", file, lines, cfg.MaxLines))
			}
			continue
		}
		if lines > limit {
			violations = append(violations, fmt.Sprintf("%s: %d lines exceeds ratcheted baseline of %d lines", file, lines, limit))
		} else if lines < limit {
			if _, err := fmt.Fprintf(out, "INFO: %s shrank to %d lines (baseline %d); consider running --update-baseline\n", file, lines, limit); err != nil {
				return err
			}
		}
	}
	for _, file := range sortedKeys(cfg.Ratchet) {
		if _, ok := counts[file]; !ok {
			violations = append(violations, fmt.Sprintf("%s: stale baseline entry (file removed or excluded)", file))
		}
	}
	if len(violations) > 0 {
		for _, msg := range violations {
			if _, err := fmt.Fprintf(out, "FAIL: %s\n", msg); err != nil {
				return err
			}
		}
		return fmt.Errorf("%d Go file line-budget violation(s)", len(violations))
	}
	_, err := fmt.Fprintf(out, "OK: %d Go production files within %d-line budget (%d ratcheted)\n", len(counts), cfg.MaxLines, len(cfg.Ratchet))
	return err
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
	dirsRaw := flags.String("dirs", defaultDirs, "comma-separated directories to scan")
	baselinePath := flags.String("baseline", defaultBaselinePath, "path to JSON ratchet baseline")
	maxLines := flags.Int("max-lines", defaultMaxLines, "maximum line count for non-ratcheted Go production files")
	update := flags.Bool("update-baseline", false, "write current oversized files to the baseline file")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *maxLines <= 0 {
		return fmt.Errorf("expected no positional arguments and --max-lines > 0")
	}
	counts, err := collectLineCounts(*root, strings.Split(*dirsRaw, ","))
	if err != nil {
		return err
	}
	resolvedBaseline := *baselinePath
	if !filepath.IsAbs(resolvedBaseline) {
		resolvedBaseline = filepath.Join(*root, resolvedBaseline)
	}
	if *update {
		if err := writeBaseline(resolvedBaseline, *maxLines, counts); err != nil {
			return err
		}
		_, err := fmt.Fprintf(out, "UPDATED: %s\n", resolvedBaseline)
		return err
	}
	maxLinesExplicit := false
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "max-lines" {
			maxLinesExplicit = true
		}
	})
	cfg, err := loadBaseline(resolvedBaseline, *maxLines, maxLinesExplicit)
	if err != nil {
		return err
	}
	return checkCounts(out, counts, cfg)
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
