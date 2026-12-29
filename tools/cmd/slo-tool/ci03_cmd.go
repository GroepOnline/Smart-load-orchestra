package main

import (
	"io"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/bench"
	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/ci03"
	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/hygiene"
)

func runCheckNoNewPython(args []string, stderr io.Writer) int {
	fs := newFlagSet("check-no-new-python", stderr)
	root := fs.String("root", ".", "Repository root directory")
	manifest := fs.String("manifest", "", "Path to python-ratchet.json manifest")
	base := fs.String("base", "", "Optional git base ref for diff comparison")
	staged := fs.Bool("staged", false, "Check staged git index changes only")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return hygiene.CheckNoNewPython(hygiene.PythonRatchetOptions{
		RepoRoot:     *root,
		ManifestPath: *manifest,
		BaseRef:      *base,
		Staged:       *staged,
	}, stderr)
}

func runCheckCurlHygiene(args []string, stderr io.Writer) int {
	fs := newFlagSet("check-curl-hygiene", stderr)
	root := fs.String("root", ".", "Repository root directory")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return hygiene.CheckCurlHygiene(hygiene.CurlHygieneOptions{
		RepoRoot: *root,
	}, stderr)
}

func runCheckCI03ShadowCanary(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("check-ci03-shadow-canary", stderr)
	cohort := fs.String("cohort", "docs/ci03/shadow-cohort.json", "Path to CI-03 shadow cohort manifest")
	policy := fs.String("policy", "configs/canary/chefgroep-status.json", "Path to canary policy JSON")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return ci03.CheckShadowCanary(*cohort, *policy, stdout, stderr)
}

func runCheckCI03ShadowCoverage(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("check-ci03-shadow-coverage", stderr)
	cohort := fs.String("cohort", "docs/ci03/shadow-cohort.json", "Path to CI-03 shadow cohort manifest")
	incumbent := fs.String("incumbent", "docs/ci03/shadow-fixture/incumbent.jsonl", "Path to incumbent JSONL")
	orchestrator := fs.String("orchestrator", "docs/ci03/shadow-fixture/orchestrator.jsonl", "Path to orchestrator JSONL")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return ci03.CheckShadowCoverage(*cohort, *incumbent, *orchestrator, stdout, stderr)
}

func runGenerateCI03ShadowFixtures(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("generate-ci03-shadow-fixtures", stderr)
	root := fs.String("root", ".", "Repository root directory")
	write := fs.Bool("write", false, "Rewrite the deterministic fixture files")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return ci03.GenerateShadowFixtures(*root, *write, stdout, stderr)
}

func runBenchDispatchTruncated(args []string, stdout, stderr io.Writer) int {
	fs := newFlagSet("bench-dispatch-truncated", stderr)
	samples := fs.Int("samples", 3, "Number of timing samples to collect")
	if rc, ok := parseFlags(fs, args); !ok {
		return rc
	}
	return bench.RunDispatchTruncated(bench.DispatchTruncatedConfig{Samples: *samples}, stdout, stderr)
}
