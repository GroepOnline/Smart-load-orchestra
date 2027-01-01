package cliapp

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/metagate"
)

func TestSignalExitCodeFallback(t *testing.T) {
	if got := metagate.SignalExitCode(nil); got != 1 {
		t.Fatalf("SignalExitCode(nil) = %d; want 1", got)
	}
	if got := metagate.SignalExitCode(&exec.ExitError{}); got != 1 {
		t.Fatalf("SignalExitCode(empty ExitError) = %d; want 1", got)
	}
}

func writeFakeMetaGate(t *testing.T, versionLine string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "meta-gate")
	script := "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then printf '%s\n' '" + versionLine + "'; exit 0; fi\nprintf 'ran:%s\n' \"$*\"\n"
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return bin
}

func TestMetaCommandVersionGate(t *testing.T) {
	t.Setenv(envMetaGateMinVersion, "")

	t.Run("accepts exact minimum version", func(t *testing.T) {
		t.Setenv(envMetaGateBin, writeFakeMetaGate(t, "meta-gate v0.7.10"))
		stdout, _, err := runCLI(t, []string{"meta", "workflow-check"}, "")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !strings.Contains(stdout, "ran:workflow-check") {
			t.Fatalf("stdout = %q; want forwarded command", stdout)
		}
	})

	t.Run("accepts newer version", func(t *testing.T) {
		t.Setenv(envMetaGateBin, writeFakeMetaGate(t, "meta-gate v0.7.12"))
		stdout, _, err := runCLI(t, []string{"meta", "status"}, "")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !strings.Contains(stdout, "ran:status") {
			t.Fatalf("stdout = %q; want forwarded command", stdout)
		}
	})

	t.Run("rejects outdated version fail-closed", func(t *testing.T) {
		t.Setenv(envMetaGateBin, writeFakeMetaGate(t, "meta-gate v0.7.9"))
		stdout, _, err := runCLI(t, []string{"meta", "workflow-check"}, "")
		if err == nil || !strings.Contains(err.Error(), "below minimum required v0.7.10") || !strings.Contains(err.Error(), "GroepOnline/chefgroep-meta-harness") {
			t.Fatalf("got %v; want outdated version rejection with upgrade hint", err)
		}
		if strings.Contains(stdout, "ran:") {
			t.Fatalf("stdout = %q; rejected command must not execute", stdout)
		}
	})

	t.Run("rejects prerelease of minimum version fail-closed", func(t *testing.T) {
		t.Setenv(envMetaGateBin, writeFakeMetaGate(t, "meta-gate v0.7.10-rc.1"))
		stdout, _, err := runCLI(t, []string{"meta", "workflow-check"}, "")
		if err == nil || !strings.Contains(err.Error(), "below minimum required v0.7.10") {
			t.Fatalf("got %v; want prerelease rejection below v0.7.10", err)
		}
		if strings.Contains(stdout, "ran:") {
			t.Fatalf("stdout = %q; rejected command must not execute", stdout)
		}
	})

	t.Run("rejects unparseable version output fail-closed", func(t *testing.T) {
		t.Setenv(envMetaGateBin, writeFakeMetaGate(t, "meta-gate dev-snapshot"))
		stdout, _, err := runCLI(t, []string{"meta", "status"}, "")
		if err == nil || !strings.Contains(err.Error(), "parse meta-gate version") {
			t.Fatalf("got %v; want parse version error", err)
		}
		if strings.Contains(stdout, "ran:") {
			t.Fatalf("stdout = %q; rejected command must not execute", stdout)
		}
	})

	t.Run("allows introspection commands on outdated binary", func(t *testing.T) {
		t.Setenv(envMetaGateBin, writeFakeMetaGate(t, "meta-gate v0.7.9"))
		for _, args := range [][]string{{"meta", "--version"}, {"meta", "version"}, {"meta", "--help"}} {
			if _, _, err := runCLI(t, args, ""); err != nil {
				t.Fatalf("args %v returned unexpected error: %v", args, err)
			}
		}
	})

	t.Run("honors CHEF_META_GATE_MIN_VERSION override", func(t *testing.T) {
		t.Setenv(envMetaGateBin, writeFakeMetaGate(t, "meta-gate v0.7.10"))
		t.Setenv(envMetaGateMinVersion, "v0.7.12")
		stdout, _, err := runCLI(t, []string{"meta", "workflow-check"}, "")
		if err == nil || !strings.Contains(err.Error(), "below minimum required v0.7.12") {
			t.Fatalf("got %v; want rejection against overridden v0.7.12 floor", err)
		}
		if strings.Contains(stdout, "ran:") {
			t.Fatalf("stdout = %q; rejected command must not execute", stdout)
		}
	})
}
