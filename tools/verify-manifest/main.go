package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
)

const (
	defaultBaseRef      = "origin/main"
	defaultManifestPath = ".stitch/verified-manifest.json"
	manifestSchemaVer   = 1
)

// FileEntry represents one changed file vs base_sha with its status and SHA-256 digest.
type FileEntry struct {
	Path   string `json:"path"`
	Status string `json:"status"`
	SHA256 string `json:"sha256"`
}

// ProofArtifact represents a verified deterministic proof or generated artifact.
type ProofArtifact struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

// Manifest is the deterministic committed verification receipt stored at .stitch/verified-manifest.json.
type Manifest struct {
	SchemaVersion    int             `json:"schema_version"`
	Status           string          `json:"status"`
	Failures         int             `json:"failures"`
	Skipped          int             `json:"skipped"`
	CleanTree        bool            `json:"clean_tree"`
	BaseRef          string          `json:"base_ref"`
	BaseSHA          string          `json:"base_sha"`
	BaseTreeSHA      string          `json:"base_tree_sha"`
	DiffDigestSHA256 string          `json:"diff_digest_sha256"`
	Checks           []string        `json:"checks"`
	ChangedFiles     []FileEntry     `json:"changed_files"`
	ProofArtifacts   []ProofArtifact `json:"proof_artifacts"`
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "BLOCKED: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: verify-manifest <generate|verify> [flags]")
	}
	switch args[0] {
	case "generate":
		return runGenerate(args[1:], out)
	case "verify":
		return runVerify(args[1:], out)
	default:
		return fmt.Errorf("unknown subcommand %q (expected generate or verify)", args[0])
	}
}

func runGenerate(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("generate", flag.ContinueOnError)
	fs.SetOutput(out)
	repoDir := fs.String("repo", "", "git repository directory (defaults to current working directory)")
	baseRef := fs.String("base", defaultBaseRef, "base git ref to diff against")
	outputPath := fs.String("output", defaultManifestPath, "output manifest path relative to repo root")
	checksCSV := fs.String("checks", "", "comma-separated list of passing verification checks")
	proofCSV := fs.String("proof-artifacts", "", "comma-separated list of extra proof artifact paths")
	allowDirty := fs.Bool("allow-dirty", false, "allow uncommitted changes (not recommended)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}

	root, err := resolveRepoRoot(*repoDir)
	if err != nil {
		return err
	}
	manifestRel, err := normalizeRelPath(*outputPath)
	if err != nil {
		return fmt.Errorf("invalid --output path: %w", err)
	}
	if !*allowDirty {
		if err := ensureCleanExcept(root, manifestRel); err != nil {
			return err
		}
	}

	checks := splitSortedUnique(*checksCSV)
	if len(checks) == 0 {
		checks = []string{"verify-gate"}
	}

	manifest, err := buildManifest(root, *baseRef, manifestRel, checks, splitSortedUnique(*proofCSV))
	if err != nil {
		return err
	}

	encoded, err := marshalManifest(manifest)
	if err != nil {
		return err
	}
	_, _, dstPath, err := resolveContainedPath(root, manifestRel)
	if err != nil {
		return fmt.Errorf("resolve manifest output path: %w", err)
	}
	if err := writeFileAtomic(dstPath, encoded); err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "OK: wrote deterministic verification manifest %s (changed=%d proof=%d base=%s)\n",
		manifestRel, len(manifest.ChangedFiles), len(manifest.ProofArtifacts), manifest.BaseSHA)
	return err
}

func runVerify(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	fs.SetOutput(out)
	repoDir := fs.String("repo", "", "git repository directory (defaults to current working directory)")
	baseRef := fs.String("base", defaultBaseRef, "base git ref to diff against")
	manifestPath := fs.String("manifest", defaultManifestPath, "manifest path relative to repo root")
	gitRef := fs.String("ref", "", "optional commit SHA/ref to verify via git objects instead of working tree")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}

	root, err := resolveRepoRoot(*repoDir)
	if err != nil {
		return err
	}
	manifestRel, err := normalizeRelPath(*manifestPath)
	if err != nil {
		return fmt.Errorf("invalid --manifest path: %w", err)
	}

	manifest, err := verifyManifest(root, *baseRef, manifestRel, strings.TrimSpace(*gitRef))
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "OK: verified manifest %s (changed=%d proof=%d base=%s digest=%s)\n",
		manifestRel, len(manifest.ChangedFiles), len(manifest.ProofArtifacts), manifest.BaseSHA, manifest.DiffDigestSHA256[:12])
	return err
}
