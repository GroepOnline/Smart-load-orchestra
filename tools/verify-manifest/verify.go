package main

import (
	"bytes"
	"fmt"
	"sort"
	"strings"
)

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
