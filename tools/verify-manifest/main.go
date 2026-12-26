package main

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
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

func verifyChangedFiles(root, gitRef, manifestRel string, declared, actual []FileEntry) error {
	actualByPath := make(map[string]string, len(actual))
	for _, entry := range actual {
		actualByPath[entry.Path] = entry.Status
	}

	seen := make(map[string]struct{}, len(declared))
	prevPath := ""
	for _, entry := range declared {
		normPath, err := validateStrictRelPath(entry.Path)
		if err != nil {
			return fmt.Errorf("invalid changed_files entry path %q: %w", entry.Path, err)
		}
		if normPath == manifestRel {
			return fmt.Errorf("invalid changed_files entry path %q", entry.Path)
		}
		if prevPath != "" && entry.Path < prevPath {
			return fmt.Errorf("changed_files is not sorted at %s", entry.Path)
		}
		prevPath = entry.Path
		if _, dup := seen[entry.Path]; dup {
			return fmt.Errorf("duplicate changed_files entry %s", entry.Path)
		}
		seen[entry.Path] = struct{}{}

		actualStatus, ok := actualByPath[entry.Path]
		if !ok {
			return fmt.Errorf("manifest lists unchanged/extra file %s", entry.Path)
		}
		if entry.Status != actualStatus {
			return fmt.Errorf("status mismatch for %s: manifest=%s actual=%s", entry.Path, entry.Status, actualStatus)
		}
		if err := verifyFileDigest(root, gitRef, entry); err != nil {
			return err
		}
	}

	for _, entry := range actual {
		if _, ok := seen[entry.Path]; !ok {
			return fmt.Errorf("uncovered changed file not present in manifest: %s", entry.Path)
		}
	}
	return nil
}

func verifyFileDigest(root, gitRef string, entry FileEntry) error {
	if entry.Status == "D" {
		if entry.SHA256 != "" {
			return fmt.Errorf("deleted file %s must have empty sha256", entry.Path)
		}
		exists, err := sourceFileExists(root, gitRef, entry.Path)
		if err != nil {
			return err
		}
		if exists {
			return fmt.Errorf("deleted file %s still exists", entry.Path)
		}
		return nil
	}
	if !isHexLen(entry.SHA256, 64) {
		return fmt.Errorf("malformed sha256 for %s", entry.Path)
	}
	data, err := readSourceBytes(root, gitRef, entry.Path)
	if err != nil {
		return fmt.Errorf("read changed file %s: %w", entry.Path, err)
	}
	actualHash := sha256Hex(data)
	if actualHash != entry.SHA256 {
		return fmt.Errorf("sha256 mismatch for %s: manifest=%s actual=%s", entry.Path, entry.SHA256, actualHash)
	}
	return nil
}

func verifyProofArtifacts(root, gitRef string, proofs []ProofArtifact) error {
	seen := make(map[string]struct{}, len(proofs))
	prevPath := ""
	for _, artifact := range proofs {
		if _, err := validateStrictRelPath(artifact.Path); err != nil {
			return fmt.Errorf("invalid proof_artifacts entry path %q: %w", artifact.Path, err)
		}
		if prevPath != "" && artifact.Path < prevPath {
			return fmt.Errorf("proof_artifacts is not sorted at %s", artifact.Path)
		}
		prevPath = artifact.Path
		if _, dup := seen[artifact.Path]; dup {
			return fmt.Errorf("duplicate proof_artifacts entry %s", artifact.Path)
		}
		seen[artifact.Path] = struct{}{}
		if !isHexLen(artifact.SHA256, 64) {
			return fmt.Errorf("malformed sha256 for proof artifact %s", artifact.Path)
		}
		data, err := readSourceBytes(root, gitRef, artifact.Path)
		if err != nil {
			return fmt.Errorf("read proof artifact %s: %w", artifact.Path, err)
		}
		actualHash := sha256Hex(data)
		if actualHash != artifact.SHA256 {
			return fmt.Errorf("sha256 mismatch for proof artifact %s: manifest=%s actual=%s", artifact.Path, artifact.SHA256, actualHash)
		}
	}
	return nil
}

func collectProofPaths(root string, changed []FileEntry, extraProofs []string) ([]string, error) {
	set := make(map[string]struct{})
	for _, entry := range changed {
		if entry.Status != "D" && isProofArtifactPath(entry.Path) {
			set[entry.Path] = struct{}{}
		}
	}
	trackedGolden, err := gitRun(root, "ls-files", "-z", "--", "internal/bootstrap/testdata/*.json")
	if err == nil {
		for _, tok := range splitNUL(trackedGolden) {
			if tok != "" {
				set[tok] = struct{}{}
			}
		}
	}
	for _, p := range extraProofs {
		norm, err := normalizeRelPath(p)
		if err != nil {
			return nil, fmt.Errorf("invalid proof artifact path %q: %w", p, err)
		}
		set[norm] = struct{}{}
	}
	out := make([]string, 0, len(set))
	for p := range set {
		out = append(out, p)
	}
	slices.Sort(out)
	return out, nil
}

func isProofArtifactPath(p string) bool {
	if strings.HasSuffix(p, ".gen.go") || strings.HasSuffix(p, "_gen.go") {
		return true
	}
	for _, prefix := range []string{"internal/bootstrap/testdata/", "tests/testdata/", "configs/bootstrap/", "schemas/", "api/openapi/"} {
		if strings.HasPrefix(p, prefix) {
			return true
		}
	}
	return false
}

func computeDiffDigest(baseSHA, baseTreeSHA string, changed []FileEntry, proofs []ProofArtifact) string {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "base_sha=%s\n", baseSHA)
	fmt.Fprintf(&buf, "base_tree_sha=%s\n", baseTreeSHA)
	for _, c := range changed {
		fmt.Fprintf(&buf, "changed\t%s\t%s\t%s\n", c.Status, c.Path, c.SHA256)
	}
	for _, p := range proofs {
		fmt.Fprintf(&buf, "proof\t%s\t%s\n", p.Path, p.SHA256)
	}
	return sha256Hex(buf.Bytes())
}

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
	slices.SortFunc(entries, func(a, b FileEntry) int { return cmp.Compare(a.Path, b.Path) })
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
	cmd := exec.Command("git", "cat-file", "-e", gitRef+":"+cleanRel)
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
	cmd := exec.Command("git", args...)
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
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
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
	for _, part := range strings.Split(csv, ",") {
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
