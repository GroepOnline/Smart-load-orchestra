package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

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
		if stdout != "" {
			t.Fatalf("rejected command ran: %q", stdout)
		}
		if err == nil || !strings.Contains(err.Error(), "below minimum required v0.7.10") || !strings.Contains(err.Error(), "GroepOnline/chefgroep-meta-harness") {
			t.Fatalf("got %v; want outdated version rejection with upgrade hint", err)
		}
	})

	t.Run("rejects unparseable version output fail-closed", func(t *testing.T) {
		t.Setenv(envMetaGateBin, writeFakeMetaGate(t, "meta-gate dev-snapshot"))
		stdout, _, err := runCLI(t, []string{"meta", "status"}, "")
		if stdout != "" {
			t.Fatalf("rejected command ran: %q", stdout)
		}
		if err == nil || !strings.Contains(err.Error(), "parse meta-gate version") {
			t.Fatalf("got %v; want parse version error", err)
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
		if stdout != "" {
			t.Fatalf("rejected command ran: %q", stdout)
		}
		if err == nil || !strings.Contains(err.Error(), "below minimum required v0.7.12") {
			t.Fatalf("got %v; want rejection against overridden v0.7.12 floor", err)
		}
	})
}

func TestMetaCommandForwardsToMetaGate(t *testing.T) {
	t.Setenv(envMetaGateMinVersion, "")
	dir := t.TempDir()
	bin := filepath.Join(dir, "meta-gate")
	script := "#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then printf 'meta-gate v0.7.12\\n'; exit 0; fi\nprintf 'args:%s\\n' \"$*\"\nprintf 'err:%s\\n' \"$*\" >&2\n"
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv(envMetaGateBin, bin)
	stdout, stderr, err := runCLI(t, []string{"meta", "profile", "--repo", "/tmp/x"}, "")
	if err != nil {
		t.Fatalf("meta command = %v", err)
	}
	if !strings.Contains(stdout, "args:profile --repo /tmp/x") {
		t.Errorf("stdout = %q", stdout)
	}
	if !strings.Contains(stderr, "err:profile --repo /tmp/x") {
		t.Errorf("stderr = %q", stderr)
	}
}

func TestMetaCommandErrorDiagnostics(t *testing.T) {
	t.Setenv(envMetaGateMinVersion, "")
	t.Run("not found on PATH", func(t *testing.T) {
		t.Setenv(envMetaGateBin, "")
		t.Setenv("PATH", t.TempDir())
		_, _, err := runCLI(t, []string{"meta", "status"}, "")
		if err == nil || !strings.Contains(err.Error(), "meta-gate not found on PATH") || !strings.Contains(err.Error(), envMetaGateBin) {
			t.Fatalf("got %v; want not-found installation hint", err)
		}
	})

	t.Run("relative PATH ErrDot surfaces real cause", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "meta-gate"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		wd, err := os.Getwd()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Chdir(dir); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chdir(wd) })
		t.Setenv(envMetaGateBin, "")
		t.Setenv("PATH", ".")
		_, _, err = runCLI(t, []string{"meta", "status"}, "")
		if !errors.Is(err, exec.ErrDot) || strings.Contains(err.Error(), "not found on PATH") {
			t.Fatalf("got %v; want wrapped exec.ErrDot without false not-found message", err)
		}
	})

	t.Run("missing binary override includes installation hint", func(t *testing.T) {
		t.Setenv(envMetaGateBin, filepath.Join(t.TempDir(), "missing-meta-gate"))
		_, _, err := runCLI(t, []string{"meta", "status"}, "")
		if !errors.Is(err, os.ErrNotExist) || !strings.Contains(err.Error(), "install GroepOnline/chefgroep-meta-harness") {
			t.Fatalf("got %v; want wrapped os.ErrNotExist with installation hint", err)
		}
	})

	t.Run("nonzero exit status and signal termination", func(t *testing.T) {
		dir := t.TempDir()
		exitBin := filepath.Join(dir, "meta-exit")
		if err := os.WriteFile(exitBin, []byte("#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then printf 'meta-gate v0.7.12\\n'; exit 0; fi\nexit 7\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv(envMetaGateBin, exitBin)
		_, _, err := runCLI(t, []string{"meta", "status"}, "")
		var exitErr *exitCodeError
		if !errors.As(err, &exitErr) || exitErr.code != 7 || !exitErr.silent || err.Error() != "meta-gate exited with status 7" {
			t.Fatalf("got %v (%#v); want silent exitCodeError with code 7", err, exitErr)
		}

		sigBin := filepath.Join(dir, "meta-sig")
		if err := os.WriteFile(sigBin, []byte("#!/bin/sh\nif [ \"$1\" = \"--version\" ]; then printf 'meta-gate v0.7.12\\n'; exit 0; fi\nkill -KILL $$\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		t.Setenv(envMetaGateBin, sigBin)
		_, _, err = runCLI(t, []string{"meta", "status"}, "")
		exitErr = nil
		wantSigCode := 128 + int(syscall.SIGKILL)
		if !errors.As(err, &exitErr) || exitErr.code != wantSigCode || exitErr.silent || !strings.Contains(err.Error(), "meta-gate terminated:") || strings.Contains(err.Error(), "status -1") {
			t.Fatalf("got %v (%#v); want non-silent exitCodeError with code %d and signal termination diagnostic", err, exitErr, wantSigCode)
		}
	})
}
