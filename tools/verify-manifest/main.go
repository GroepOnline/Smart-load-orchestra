package main

import (
	"bytes"
	"encoding/json"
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

func buildManifest(root, baseRef, manifestRel string, checks, extraProofs []string) (*Manifest, error) {
	baseSHA, baseTreeSHA, err := resolveBaseMetadata(root, baseRef, "HEAD")
	if err != nil {
		return nil, err
	}

	diffEntries, err := listChangedFiles(root, baseSHA, "HEAD", manifestRel, true)
	if err != nil {
		return nil, err
	}
	changed := make([]FileEntry, 0, len(diffEntries))
	for _, entry := range diffEntries {
		hash := ""
		if entry.Status != "D" {
			hash, err = hashRepoFile(root, entry.Path)
			if err != nil {
				return nil, fmt.Errorf("hash changed file %s: %w", entry.Path, err)
			}
		}
		changed = append(changed, FileEntry{
			Path:   entry.Path,
			Status: entry.Status,
			SHA256: hash,
		})
	}

	proofPaths, err := collectProofPaths(root, changed, extraProofs)
	if err != nil {
		return nil, err
	}
	proofs := make([]ProofArtifact, 0, len(proofPaths))
	for _, p := range proofPaths {
		hash, err := hashRepoFile(root, p)
		if err != nil {
			return nil, fmt.Errorf("hash proof artifact %s: %w", p, err)
		}
		proofs = append(proofs, ProofArtifact{Path: p, SHA256: hash})
	}

	m := &Manifest{
		SchemaVersion:    manifestSchemaVer,
		Status:           "PASS",
		Failures:         0,
		Skipped:          0,
		CleanTree:        true,
		BaseRef:          baseRef,
		BaseSHA:          baseSHA,
		BaseTreeSHA:      baseTreeSHA,
		DiffDigestSHA256: computeDiffDigest(baseSHA, baseTreeSHA, changed, proofs),
		Checks:           checks,
		ChangedFiles:     changed,
		ProofArtifacts:   proofs,
	}
	return m, nil
}

func verifyManifest(root, baseRef, manifestRel, gitRef string) (*Manifest, error) {
	raw, err := readSourceBytes(root, gitRef, manifestRel)
	if err != nil {
		return nil, fmt.Errorf("read verification manifest %s: %w", manifestRel, err)
	}
	manifest, err := parseManifest(raw)
	if err != nil {
		return nil, err
	}
	if err := validateManifestHeader(manifest, baseRef); err != nil {
		return nil, err
	}

	targetRef := gitRef
	if targetRef == "" {
		targetRef = "HEAD"
	}
	baseSHA, baseTreeSHA, err := resolveBaseMetadata(root, baseRef, targetRef)
	if err != nil {
		return nil, err
	}
	if manifest.BaseSHA != baseSHA {
		return nil, fmt.Errorf("stale manifest base_sha=%s != actual merge-base %s", manifest.BaseSHA, baseSHA)
	}
	if manifest.BaseTreeSHA != baseTreeSHA {
		return nil, fmt.Errorf("stale manifest base_tree_sha=%s != actual base tree %s", manifest.BaseTreeSHA, baseTreeSHA)
	}

	if gitRef == "" {
		if err := ensureNoUntrackedExcept(root, manifestRel); err != nil {
			return nil, err
		}
	}

	actualChanged, err := listChangedFiles(root, baseSHA, gitRef, manifestRel, gitRef != "")
	if err != nil {
		return nil, err
	}
	if err := verifyChangedFiles(root, gitRef, manifestRel, manifest.ChangedFiles, actualChanged); err != nil {
		return nil, err
	}
	if err := verifyProofArtifacts(root, gitRef, manifest.ProofArtifacts); err != nil {
		return nil, err
	}

	expectedDigest := computeDiffDigest(baseSHA, baseTreeSHA, manifest.ChangedFiles, manifest.ProofArtifacts)
	if manifest.DiffDigestSHA256 != expectedDigest {
		return nil, fmt.Errorf("diff_digest_sha256 mismatch: manifest=%s actual=%s", manifest.DiffDigestSHA256, expectedDigest)
	}
	return manifest, nil
}

func parseManifest(raw []byte) (*Manifest, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, errors.New("verification manifest is empty")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var m Manifest
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("parse verification manifest JSON: %w", err)
	}
	return &m, nil
}

func validateManifestHeader(m *Manifest, expectedBaseRef string) error {
	if m.SchemaVersion != manifestSchemaVer {
		return fmt.Errorf("unsupported schema_version=%d (want %d)", m.SchemaVersion, manifestSchemaVer)
	}
	if m.Status != "PASS" {
		return fmt.Errorf("manifest status is %q (want PASS)", m.Status)
	}
	if m.Failures != 0 {
		return fmt.Errorf("manifest records failures=%d (want 0)", m.Failures)
	}
	if m.Skipped != 0 {
		return fmt.Errorf("manifest records skipped=%d (want 0)", m.Skipped)
	}
	if !m.CleanTree {
		return errors.New("manifest clean_tree is false (want true)")
	}
	if len(m.Checks) == 0 {
		return errors.New("manifest checks list is empty")
	}
	if m.BaseRef != expectedBaseRef {
		return fmt.Errorf("manifest base_ref=%q != expected %q", m.BaseRef, expectedBaseRef)
	}
	if !isHexLen(m.BaseSHA, 40) || !isHexLen(m.BaseTreeSHA, 40) {
		return errors.New("manifest has malformed base_sha or base_tree_sha")
	}
	if !isHexLen(m.DiffDigestSHA256, 64) {
		return errors.New("manifest has malformed diff_digest_sha256")
	}
	return nil
}
