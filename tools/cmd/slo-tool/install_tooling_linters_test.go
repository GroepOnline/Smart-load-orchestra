package main

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestInstallToolingLintersVerifiesCachedArchives(t *testing.T) {
	t.Parallel()
	action := loadWorkflowMap(t, ".github/actions/install-tooling-linters/action.yml")
	runs, _ := action["runs"].(map[string]any)
	steps, _ := runs["steps"].([]any)
	runScript, _ := steps[0].(map[string]any)["run"].(string)
	for _, want := range []string{"fetch_verified_archive", `bin_dir="${RUNNER_TEMP}/bin"`, "trap cleanup EXIT", `rm -f "${staged_file}"`} {
		if !strings.Contains(runScript, want) {
			t.Errorf("install-tooling-linters missing %q", want)
		}
	}
	before, _, ok := strings.Cut(runScript, "fetch_verified_archive \\")
	if !ok {
		t.Fatal("could not locate fetch_verified_archive invocation")
	}
	helpers := before

	tmp := t.TempDir()
	runnerTemp := filepath.Join(tmp, "runner-temp")
	_ = os.MkdirAll(runnerTemp, 0o755)
	shared := filepath.Join(tmp, "shared")
	goodPayload := filepath.Join(tmp, "good.tar.gz")
	_ = os.WriteFile(goodPayload, []byte("trusted-archive-bytes"), 0o644)
	sum := sha256.Sum256([]byte("trusted-archive-bytes"))
	goodSHA := hex.EncodeToString(sum[:])

	fakeBin := filepath.Join(tmp, "bin")
	_ = os.MkdirAll(fakeBin, 0o755)
	curlLog := filepath.Join(tmp, "curl.log")
	curlScript := "#!/usr/bin/env bash\nif [ \"$1\" = '--help' ]; then echo '--retry-all-errors'; exit 0; fi\necho \"$*\" >> '" + curlLog + "'\nwhile [ $# -gt 0 ]; do if [ \"$1\" = '-o' ]; then cp '" + goodPayload + "' \"$2\"; exit 0; fi; shift; done\nexit 1\n"
	writeExecutableFile(t, filepath.Join(fakeBin, "curl"), []byte(curlScript))
	writeExecutableFile(t, filepath.Join(fakeBin, "uname"), []byte("#!/usr/bin/env bash\necho x86_64\n"))

	cacheName := "tool_1.0_amd64_" + goodSHA + ".tar.gz"
	cachedPath := filepath.Join(shared, "amd64", "tooling-linters", "archives", cacheName)
	_ = os.MkdirAll(filepath.Dir(cachedPath), 0o755)
	_ = os.WriteFile(cachedPath, []byte("tampered-payload"), 0o644)

	probe := helpers + "\n" +
		`fetch_verified_archive "https://example.invalid/tool.tar.gz" "` + goodSHA + `" "` + cacheName + `" "${tmpdir}/out.tar.gz"` + "\n" +
		`fetch_verified_archive "https://example.invalid/tool.tar.gz" "` + goodSHA + `" "` + cacheName + `" "${tmpdir}/out2.tar.gz"` + "\n"
	cmd := exec.Command("bash", "-euo", "pipefail", "-c", probe)
	cmd.Env = []string{
		"PATH=" + fakeBin + ":/usr/bin:/bin",
		"RUNNER_ENVIRONMENT=self-hosted",
		"RUNNER_TEMP=" + runnerTemp,
		"SLO_SHARED_CACHE_DIR=" + shared,
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("install-tooling-linters probe failed: %v\n%s", err, out)
	}
	rawCurl, _ := os.ReadFile(curlLog)
	lines := strings.Split(strings.TrimSpace(string(rawCurl)), "\n")
	if len(lines) != 1 {
		t.Fatalf("expected 1 curl call (tampered cache rejected, second call hit cache), got %d", len(lines))
	}
	for _, wantFlag := range []string{"--retry 5", "--retry-delay 2", "--connect-timeout 15", "--max-time 120", "--retry-all-errors"} {
		if !strings.Contains(lines[0], wantFlag) {
			t.Fatalf("expected curl download args to contain %q, got: %q", wantFlag, lines[0])
		}
	}
	gotCached, _ := os.ReadFile(cachedPath)
	if string(gotCached) != "trusted-archive-bytes" {
		t.Fatalf("cached archive not replaced with verified bytes: %q", string(gotCached))
	}
}
