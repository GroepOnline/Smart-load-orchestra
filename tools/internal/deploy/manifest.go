package deploy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/release"
)

// AttestationVerifier verifies SLSA provenance for a batch of OCI image digests.
type AttestationVerifier func(ctx context.Context, cfg release.AttestationConfig, stderr io.Writer) int

// AssembleManifestFromDir reads per-service ServiceDigestRecord JSON files from inputDir,
// verifies all five required services are present and consistent, and returns an ImageManifest.
func AssembleManifestFromDir(inputDir, repo, expectedTag, expectedVersion, expectedSHA string) (ImageManifest, error) {
	entries, err := os.ReadDir(inputDir)
	if err != nil {
		return ImageManifest{}, fmt.Errorf("read digest directory %q: %w", inputDir, err)
	}
	records := make([]ServiceDigestRecord, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(inputDir, entry.Name())
		raw, err := os.ReadFile(path) //nolint:gosec // reads workflow artifact directory
		if err != nil {
			return ImageManifest{}, fmt.Errorf("read digest file %q: %w", path, err)
		}
		var rec ServiceDigestRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			return ImageManifest{}, fmt.Errorf("decode digest file %q: %w", path, err)
		}
		records = append(records, rec)
	}
	return AssembleManifest(records, repo, expectedTag, expectedVersion, expectedSHA)
}

// AssembleManifest validates and builds a canonical five-service ImageManifest.
func AssembleManifest(records []ServiceDigestRecord, repo, expectedTag, expectedVersion, expectedSHA string) (ImageManifest, error) {
	if strings.TrimSpace(repo) == "" {
		return ImageManifest{}, errors.New("repository is required")
	}
	expectedSHA = strings.ToLower(strings.TrimSpace(expectedSHA))
	if !isValidHexSHA(expectedSHA, 40) {
		return ImageManifest{}, fmt.Errorf("invalid target_sha %q", expectedSHA)
	}
	images := make(map[string]ImageRef, len(AllServices))
	for _, rec := range records {
		svc := strings.TrimSpace(rec.Service)
		if !slices.Contains(AllServices, svc) {
			return ImageManifest{}, fmt.Errorf("unexpected OCI service %q", svc)
		}
		if _, dup := images[svc]; dup {
			return ImageManifest{}, fmt.Errorf("duplicate digest record for service %q", svc)
		}
		if expectedTag != "" && rec.Tag != expectedTag {
			return ImageManifest{}, fmt.Errorf("service %q tag %q != expected %q", svc, rec.Tag, expectedTag)
		}
		if expectedVersion != "" && rec.Version != expectedVersion {
			return ImageManifest{}, fmt.Errorf("service %q version %q != expected %q", svc, rec.Version, expectedVersion)
		}
		recSHA := strings.ToLower(strings.TrimSpace(rec.TargetSHA))
		if recSHA != expectedSHA {
			return ImageManifest{}, fmt.Errorf("service %q target_sha %q != expected %q", svc, recSHA, expectedSHA)
		}
		digest := strings.ToLower(strings.TrimSpace(rec.ImageDigest))
		if !isValidSHA256Digest(digest) {
			return ImageManifest{}, fmt.Errorf("service %q has invalid digest %q", svc, rec.ImageDigest)
		}
		if strings.TrimSpace(rec.ImageName) == "" {
			return ImageManifest{}, fmt.Errorf("service %q missing image_name", svc)
		}
		images[svc] = ImageRef{
			Image:  strings.TrimSpace(rec.ImageName),
			Digest: digest,
			Built:  rec.Built,
		}
	}
	for _, svc := range AllServices {
		if _, ok := images[svc]; !ok {
			return ImageManifest{}, fmt.Errorf("manifest missing required service %q", svc)
		}
	}
	return ImageManifest{
		SchemaVersion: ImageManifestSchemaVersion,
		Kind:          ImageManifestKind,
		Repository:    strings.TrimSpace(repo),
		Tag:           strings.TrimSpace(expectedTag),
		Version:       strings.TrimSpace(expectedVersion),
		TargetSHA:     expectedSHA,
		Images:        images,
	}, nil
}

// ValidateManifest validates a loaded ImageManifest has all five services and valid immutable digests.
func ValidateManifest(m ImageManifest) error {
	if m.SchemaVersion != ImageManifestSchemaVersion {
		return fmt.Errorf("unsupported manifest schema_version %d (want %d)", m.SchemaVersion, ImageManifestSchemaVersion)
	}
	if m.Kind != ImageManifestKind {
		return fmt.Errorf("unexpected manifest kind %q (want %q)", m.Kind, ImageManifestKind)
	}
	if strings.TrimSpace(m.Repository) == "" || strings.TrimSpace(m.Tag) == "" || strings.TrimSpace(m.Version) == "" {
		return errors.New("manifest requires repository, tag, and version")
	}
	if !isValidHexSHA(strings.ToLower(strings.TrimSpace(m.TargetSHA)), 40) {
		return fmt.Errorf("manifest has invalid target_sha %q", m.TargetSHA)
	}
	for _, svc := range AllServices {
		ref, ok := m.Images[svc]
		if !ok {
			return fmt.Errorf("manifest missing required service %q", svc)
		}
		if strings.TrimSpace(ref.Image) == "" {
			return fmt.Errorf("manifest service %q missing image name", svc)
		}
		if !isValidSHA256Digest(strings.ToLower(strings.TrimSpace(ref.Digest))) {
			return fmt.Errorf("manifest service %q has invalid digest %q", svc, ref.Digest)
		}
	}
	return nil
}

// LoadManifest reads and validates an ImageManifest JSON file.
func LoadManifest(path string) (ImageManifest, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // operator-provided manifest path
	if err != nil {
		return ImageManifest{}, fmt.Errorf("read manifest %q: %w", path, err)
	}
	var m ImageManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return ImageManifest{}, fmt.Errorf("decode manifest %q: %w", path, err)
	}
	if err := ValidateManifest(m); err != nil {
		return ImageManifest{}, err
	}
	return m, nil
}

// WriteManifest validates and writes a canonical ImageManifest JSON file.
func WriteManifest(path string, m ImageManifest) error {
	if err := ValidateManifest(m); err != nil {
		return err
	}
	return writeJSONFile(path, m)
}

// VerifyManifestAttestations verifies SLSA provenance and immutable sha256 digests for all five
// OCI images in the manifest before any container pull or start.
func VerifyManifestAttestations(
	ctx context.Context,
	m ImageManifest,
	baseCfg release.AttestationConfig,
	verifier AttestationVerifier,
	stderr io.Writer,
) error {
	if err := ValidateManifest(m); err != nil {
		return err
	}
	if verifier == nil {
		verifier = release.CheckAttestations
	}
	digests := make([]string, 0, len(AllServices))
	for _, svc := range AllServices {
		digests = append(digests, strings.ToLower(strings.TrimSpace(m.Images[svc].Digest)))
	}
	cfg := baseCfg
	if cfg.Repo == "" {
		cfg.Repo = m.Repository
	}
	if cfg.Tag == "" {
		cfg.Tag = m.Tag
	}
	if cfg.SourceSHA == "" {
		cfg.SourceSHA = m.TargetSHA
	}
	cfg.Digests = digests
	if rc := verifier(ctx, cfg, stderr); rc != 0 {
		return fmt.Errorf("SLSA attestation verification failed for release %s (exit %d)", m.Tag, rc)
	}
	return nil
}

func writeJSONFile(path string, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal json: %w", err)
	}
	raw = append(raw, '\n')
	dir := filepath.Dir(path)
	if dir == "" {
		dir = "."
	}
	if dir != "." {
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return fmt.Errorf("create directory %q: %w", dir, err)
		}
	}
	tmp, err := os.CreateTemp(dir, ".slo-json-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp file for %q: %w", path, err)
	}
	tmpPath := tmp.Name()
	renamed := false
	defer func() {
		if !renamed {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp file for %q: %w", path, err)
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp file for %q: %w", path, err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temp file for %q: %w", path, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp file for %q: %w", path, err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rename temp file to %q: %w", path, err)
	}
	renamed = true
	return nil
}

func isValidSHA256Digest(d string) bool {
	if !strings.HasPrefix(d, "sha256:") {
		return false
	}
	return isValidHexSHA(strings.TrimPrefix(d, "sha256:"), 64)
}

func isValidHexSHA(s string, wantLen int) bool {
	if len(s) != wantLen {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
