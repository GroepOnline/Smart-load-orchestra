package deploy

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/tools/internal/release"
)

func sampleManifest() ImageManifest {
	return ImageManifest{
		SchemaVersion: ImageManifestSchemaVersion,
		Kind:          ImageManifestKind,
		Repository:    "GroepOnline/Smart-load-orchestra",
		Tag:           "v0.40.0-m4",
		Version:       "0.40.0-m4",
		TargetSHA:     "1111111111111111111111111111111111111111",
		Images: map[string]ImageRef{
			ServiceServer:      {Image: "ghcr.io/groeponline/chef-server", Digest: "sha256:" + strings.Repeat("a", 64), Built: true},
			ServiceRelay:       {Image: "ghcr.io/groeponline/chef-relay", Digest: "sha256:" + strings.Repeat("b", 64), Built: true},
			ServiceRunner:      {Image: "ghcr.io/groeponline/chef-runner", Digest: "sha256:" + strings.Repeat("c", 64), Built: true},
			ServiceBridge:      {Image: "ghcr.io/groeponline/chef-bridge", Digest: "sha256:" + strings.Repeat("d", 64), Built: true},
			ServiceOTLPGateway: {Image: "ghcr.io/groeponline/chef-otlp-gateway", Digest: "sha256:" + strings.Repeat("e", 64), Built: true},
		},
	}
}

func TestAssembleWriteAndLoadManifest(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	want := sampleManifest()
	for _, svc := range AllServices {
		ref := want.Images[svc]
		rec := ServiceDigestRecord{
			Service:     svc,
			ImageName:   ref.Image,
			ImageDigest: ref.Digest,
			Built:       ref.Built,
			Tag:         want.Tag,
			Version:     want.Version,
			TargetSHA:   want.TargetSHA,
		}
		if err := writeJSONFile(filepath.Join(dir, svc+".json"), rec); err != nil {
			t.Fatalf("write record %s: %v", svc, err)
		}
	}

	assembled, err := AssembleManifestFromDir(dir, want.Repository, want.Tag, want.Version, want.TargetSHA)
	if err != nil {
		t.Fatalf("AssembleManifestFromDir: %v", err)
	}
	manifestPath := filepath.Join(t.TempDir(), "oci-images-manifest.json")
	if err := WriteManifest(manifestPath, assembled); err != nil {
		t.Fatalf("WriteManifest: %v", err)
	}
	loaded, err := LoadManifest(manifestPath)
	if err != nil {
		t.Fatalf("LoadManifest: %v", err)
	}
	for _, svc := range AllServices {
		if loaded.Images[svc].PinnedRef() != want.Images[svc].PinnedRef() {
			t.Errorf("service %s pinned ref=%q, want %q", svc, loaded.Images[svc].PinnedRef(), want.Images[svc].PinnedRef())
		}
	}
}

func TestAssembleManifestRejectsIncompleteOrInvalidRecords(t *testing.T) {
	t.Parallel()
	want := sampleManifest()
	partial := []ServiceDigestRecord{
		{
			Service:     ServiceServer,
			ImageName:   want.Images[ServiceServer].Image,
			ImageDigest: want.Images[ServiceServer].Digest,
			Tag:         want.Tag,
			Version:     want.Version,
			TargetSHA:   want.TargetSHA,
		},
	}
	if _, err := AssembleManifest(partial, want.Repository, want.Tag, want.Version, want.TargetSHA); err == nil {
		t.Error("expected error when manifest is missing services")
	}

	badDigest := []ServiceDigestRecord{
		{
			Service:     ServiceServer,
			ImageName:   want.Images[ServiceServer].Image,
			ImageDigest: "sha256:not-valid",
			Tag:         want.Tag,
			Version:     want.Version,
			TargetSHA:   want.TargetSHA,
		},
	}
	if _, err := AssembleManifest(badDigest, want.Repository, want.Tag, want.Version, want.TargetSHA); err == nil {
		t.Error("expected error for invalid sha256 digest")
	}
}

func TestVerifyManifestAttestationsChecksAllFiveDigests(t *testing.T) {
	t.Parallel()
	m := sampleManifest()
	var gotDigests []string
	var gotSHA string
	okVerifier := func(_ context.Context, cfg release.AttestationConfig, _ io.Writer) int {
		gotDigests = append([]string(nil), cfg.Digests...)
		gotSHA = cfg.SourceSHA
		return 0
	}
	if err := VerifyManifestAttestations(context.Background(), m, release.AttestationConfig{}, okVerifier, &bytes.Buffer{}); err != nil {
		t.Fatalf("VerifyManifestAttestations(ok): %v", err)
	}
	if gotSHA != m.TargetSHA {
		t.Errorf("source SHA=%q, want %q", gotSHA, m.TargetSHA)
	}
	for _, svc := range AllServices {
		if !slices.Contains(gotDigests, m.Images[svc].Digest) {
			t.Errorf("verifier did not receive digest for %s (%s)", svc, m.Images[svc].Digest)
		}
	}

	failVerifier := func(_ context.Context, _ release.AttestationConfig, _ io.Writer) int { return 1 }
	if err := VerifyManifestAttestations(context.Background(), m, release.AttestationConfig{}, failVerifier, &bytes.Buffer{}); err == nil {
		t.Error("expected VerifyManifestAttestations to fail closed when verifier returns non-zero")
	}
}

func TestWriteManifestAtomicAndEnforces0600(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	manifestPath := filepath.Join(dir, "oci-images-manifest.json")
	if err := os.WriteFile(manifestPath, []byte(`{"stale":true}`), 0o644); err != nil {
		t.Fatalf("seed stale manifest: %v", err)
	}
	if err := os.Chmod(manifestPath, 0o644); err != nil {
		t.Fatalf("chmod stale manifest: %v", err)
	}

	want := sampleManifest()
	if err := WriteManifest(manifestPath, want); err != nil {
		t.Fatalf("WriteManifest overwrite: %v", err)
	}
	info, err := os.Stat(manifestPath)
	if err != nil {
		t.Fatalf("stat manifest: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("manifest permissions=%#o, want 0o600", perm)
	}
	loaded, err := LoadManifest(manifestPath)
	if err != nil {
		t.Fatalf("LoadManifest after overwrite: %v", err)
	}
	if loaded.Tag != want.Tag || loaded.TargetSHA != want.TargetSHA {
		t.Errorf("reloaded manifest=%+v, want tag=%s sha=%s", loaded, want.Tag, want.TargetSHA)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("readdir: %v", err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".slo-json-") {
			t.Errorf("unexpected leftover temp file %q", entry.Name())
		}
	}
}
