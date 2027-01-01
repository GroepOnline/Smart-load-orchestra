package runtime

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestSweepOrphanSecretDirsZeroesFilesAndRespectsSiblingLocks(t *testing.T) {
	tmpfsRoot := filepath.Join(t.TempDir(), "shm")
	if err := os.MkdirAll(tmpfsRoot, 0o700); err != nil {
		t.Fatal(err)
	}

	// 1. Active sibling secret dir (created via materializeRuntimeSecrets, lock still held).
	activePrepared, err := materializeRuntimeSecrets("att_active", tmpfsRoot, "file", []RuntimeSecret{
		{SecretRef: "sec_live", Name: "live.key", Value: "live-secret-material", Delivery: "file"},
	})
	if err != nil {
		t.Fatalf("materializeRuntimeSecrets active: %v", err)
	}
	defer func() { _ = activePrepared.cleanup() }()

	// 2. Orphaned secret dir (simulates crashed runner whose process died and released flock).
	orphanDir, err := os.MkdirTemp(tmpfsRoot, secretDirPrefix+"att_dead-")
	if err != nil {
		t.Fatal(err)
	}
	orphanLock, err := acquireDirLock(orphanDir, secretLockFileName)
	if err != nil {
		t.Fatal(err)
	}
	_ = orphanLock.Close() // Simulate process exit releasing flock while leaving lock file behind.

	orphanSecretPath := filepath.Join(orphanDir, "db.password")
	secretPayload := []byte("super-sensitive-plaintext-secret-1234567890")
	if err := writeSecretFile0600(orphanSecretPath, secretPayload); err != nil {
		t.Fatal(err)
	}
	// Hard-link the secret file into a separate witness directory so we can
	// inspect the exact inode bytes after zeroAndRemoveSecretDir unlinks orphanDir.
	witnessPath := filepath.Join(t.TempDir(), "witness.bin")
	if err := os.Link(orphanSecretPath, witnessPath); err != nil {
		t.Fatal(err)
	}

	// 3. Unrelated host directory and symlink must never be touched.
	unrelatedDir := filepath.Join(tmpfsRoot, "not-chef-secrets")
	if err := os.MkdirAll(unrelatedDir, 0o700); err != nil {
		t.Fatal(err)
	}
	outsideDir := filepath.Join(t.TempDir(), "outside-secrets")
	if err := os.MkdirAll(outsideDir, 0o700); err != nil {
		t.Fatal(err)
	}
	symlinkDir := filepath.Join(tmpfsRoot, secretDirPrefix+"symlink-escape")
	if err := os.Symlink(outsideDir, symlinkDir); err != nil {
		t.Fatal(err)
	}

	report, err := SweepOrphanSecretDirs(tmpfsRoot)
	if err != nil {
		t.Fatalf("SweepOrphanSecretDirs unexpected error: %v", err)
	}
	if report.Reaped != 1 {
		t.Fatalf("reaped=%d, want 1", report.Reaped)
	}
	if report.Skipped != 1 {
		t.Fatalf("skipped=%d, want 1 (active locked sibling)", report.Skipped)
	}
	if report.Failed != 0 {
		t.Fatalf("failed=%d, want 0", report.Failed)
	}

	// Orphan dir must be gone and its secret file bytes must have been zeroed before removal.
	if _, statErr := os.Stat(orphanDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected orphan secret dir removed, stat err=%v", statErr)
	}
	witnessData, err := os.ReadFile(witnessPath)
	if err != nil {
		t.Fatalf("read witness inode: %v", err)
	}
	if len(witnessData) != len(secretPayload) {
		t.Fatalf("witness len=%d, want %d", len(witnessData), len(secretPayload))
	}
	if !bytes.Equal(witnessData, make([]byte, len(secretPayload))) {
		t.Fatalf("orphan secret file was not overwritten with zero bytes before removal: %q", string(witnessData))
	}

	// Active sibling secret dir, unrelated dir, and symlink target must remain intact.
	if _, statErr := os.Stat(filepath.Join(activePrepared.secretDir, "live.key")); statErr != nil {
		t.Fatalf("active sibling secret file removed: %v", statErr)
	}
	if _, statErr := os.Stat(unrelatedDir); statErr != nil {
		t.Fatalf("unrelated dir removed: %v", statErr)
	}
	if _, statErr := os.Stat(outsideDir); statErr != nil {
		t.Fatalf("symlink target dir removed: %v", statErr)
	}
}

func TestValidateSecretFileNameRejectsLockFile(t *testing.T) {
	if err := validateSecretFileName(secretLockFileName); err == nil {
		t.Fatal("expected lock file name to be rejected")
	}
	if err := validateSecretFileName(secretLockFileName + ".pending"); err == nil {
		t.Fatal("expected pending lock file name to be rejected")
	}
}
