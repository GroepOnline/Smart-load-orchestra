package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
)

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
	sort.Strings(out)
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
