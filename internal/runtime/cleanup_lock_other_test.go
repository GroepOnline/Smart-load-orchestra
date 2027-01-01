//go:build !unix

package runtime

import (
	"os"
	"path/filepath"
	"testing"
)

func TestTryLockOrphanDirFailsClosedOnNonUnix(t *testing.T) {
	tmpfsRoot := filepath.Join(t.TempDir(), "shm")
	if err := os.MkdirAll(tmpfsRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	activePrepared, err := materializeRuntimeSecrets("att_active_nonunix", tmpfsRoot, "file", []RuntimeSecret{
		{SecretRef: "sec_live", Name: "live.key", Value: "live-secret", Delivery: "file"},
	})
	if err != nil {
		t.Fatalf("materializeRuntimeSecrets: %v", err)
	}
	defer func() { _ = activePrepared.cleanup() }()

	if lock, ok := tryLockOrphanDir(activePrepared.secretDir, secretLockFileName); ok || lock != nil {
		t.Fatalf("expected tryLockOrphanDir to fail closed on non-Unix, got lock=%v ok=%v", lock, ok)
	}

	report, err := SweepOrphanSecretDirs(tmpfsRoot)
	if err != nil {
		t.Fatalf("SweepOrphanSecretDirs: %v", err)
	}
	if report.Reaped != 0 || report.Skipped != 1 {
		t.Fatalf("expected active secret dir skipped on non-Unix, got report=%+v", report)
	}
	if _, err := os.Stat(filepath.Join(activePrepared.secretDir, "live.key")); err != nil {
		t.Fatalf("active secret file was removed on non-Unix: %v", err)
	}
}
