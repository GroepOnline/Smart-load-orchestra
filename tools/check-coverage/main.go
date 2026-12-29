package main

import (
	"bytes"
	"cmp"
	"flag"
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"strings"

	"golang.org/x/tools/cover"
)

type totals struct{ covered, statements int }

type blockKey struct {
	startLine, startCol int
	endLine, endCol     int
}

func mergeProfiles(inputPaths []string) (string, []*cover.Profile, error) {
	if len(inputPaths) == 0 {
		return "", nil, fmt.Errorf("merge requires at least one input profile")
	}
	mode := "set"
	files := map[string]map[blockKey]cover.ProfileBlock{}
	for _, inputPath := range inputPaths {
		parsed, err := cover.ParseProfiles(inputPath)
		if err != nil {
			return "", nil, err
		}
		for _, p := range parsed {
			mode = promoteMode(mode, p.Mode)
			blocks := files[p.FileName]
			if blocks == nil {
				blocks = map[blockKey]cover.ProfileBlock{}
				files[p.FileName] = blocks
			}
			for _, b := range p.Blocks {
				key := blockKey{b.StartLine, b.StartCol, b.EndLine, b.EndCol}
				if existing, ok := blocks[key]; ok {
					if existing.NumStmt != b.NumStmt {
						return "", nil, fmt.Errorf("conflicting statement count for %s:%d.%d,%d.%d (%d vs %d)",
							p.FileName, b.StartLine, b.StartCol, b.EndLine, b.EndCol, existing.NumStmt, b.NumStmt)
					}
					existing.Count += b.Count
					blocks[key] = existing
				} else {
					blocks[key] = b
				}
			}
		}
	}
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	slices.Sort(names)
	merged := make([]*cover.Profile, 0, len(names))
	for _, name := range names {
		blocks := make([]cover.ProfileBlock, 0, len(files[name]))
		for _, b := range files[name] {
			blocks = append(blocks, b)
		}
		slices.SortFunc(blocks, func(a, b cover.ProfileBlock) int {
			return cmp.Or(
				cmp.Compare(a.StartLine, b.StartLine),
				cmp.Compare(a.StartCol, b.StartCol),
				cmp.Compare(a.EndLine, b.EndLine),
				cmp.Compare(a.EndCol, b.EndCol),
			)
		})
		merged = append(merged, &cover.Profile{FileName: name, Mode: mode, Blocks: blocks})
	}
	return mode, merged, nil
}

func promoteMode(current, next string) string {
	if current == "atomic" || next == "atomic" {
		return "atomic"
	}
	if current == "count" || next == "count" {
		return "count"
	}
	return "set"
}

func writeProfiles(outPath, mode string, profiles []*cover.Profile) error {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "mode: %s\n", mode)
	for _, p := range profiles {
		for _, b := range p.Blocks {
			fmt.Fprintf(&buf, "%s:%d.%d,%d.%d %d %d\n",
				p.FileName, b.StartLine, b.StartCol, b.EndLine, b.EndCol, b.NumStmt, b.Count)
		}
	}
	return os.WriteFile(outPath, buf.Bytes(), 0o600)
}

func validate(out io.Writer, profiles []*cover.Profile, coreMin, pkgMin int, skipEmpty bool) error {
	packages := map[string]totals{}
	for _, profile := range profiles {
		pkg := path.Dir(profile.FileName)
		total := packages[pkg]
		for _, block := range profile.Blocks {
			total.statements += block.NumStmt
			if block.Count > 0 {
				total.covered += block.NumStmt
			}
		}
		packages[pkg] = total
	}
	if len(packages) == 0 {
		return fmt.Errorf("coverage profile contains no packages")
	}
	names := make([]string, 0, len(packages))
	for name := range packages {
		names = append(names, name)
	}
	slices.Sort(names)
	var failed []string
	for _, name := range names {
		total := packages[name]
		if total.statements == 0 {
			if !skipEmpty {
				failed = append(failed, name+" (no statements)")
			}
			continue
		}
		minimum := pkgMin
		for _, core := range []string{"/internal/domain", "/internal/ilb", "/internal/redisstore"} {
			if strings.HasSuffix(name, core) || strings.Contains(name, core+"/") {
				minimum = coreMin
			}
		}
		percentage := float64(total.covered) * 100 / float64(total.statements)
		if _, err := fmt.Fprintf(out, "%s: %.1f%% (%d/%d; minimum %d%%)\n", name, percentage, total.covered, total.statements, minimum); err != nil {
			return err
		}
		if total.covered*100 < total.statements*minimum {
			failed = append(failed, name)
		}
	}
	if len(failed) != 0 {
		return fmt.Errorf("coverage threshold not met: %s", strings.Join(failed, ", "))
	}
	return nil
}

func run(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("check-coverage", flag.ContinueOnError)
	flags.SetOutput(out)
	profile := flags.String("profile", "", "Go coverage profile")
	mergeOut := flags.String("merge", "", "merge input coverage profiles into output path without double-counting blocks")
	coreMin := flags.Int("core-min", 85, "minimum for core packages")
	pkgMin := flags.Int("pkg-min", 80, "minimum for other packages")
	skipEmpty := flags.Bool("skip-empty", false, "ignore packages with zero statements")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *mergeOut != "" {
		if *profile != "" || flags.NArg() == 0 {
			return fmt.Errorf("expected --merge=<output> with one or more input profiles")
		}
		mode, merged, err := mergeProfiles(flags.Args())
		if err != nil {
			return err
		}
		return writeProfiles(*mergeOut, mode, merged)
	}
	if *profile == "" || flags.NArg() != 0 || *coreMin < 0 || *coreMin > 100 || *pkgMin < 0 || *pkgMin > 100 {
		return fmt.Errorf("expected --profile and percentage thresholds between 0 and 100")
	}
	profiles, err := cover.ParseProfiles(*profile)
	if err != nil {
		return err
	}
	return validate(out, profiles, *coreMin, *pkgMin, *skipEmpty)
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
