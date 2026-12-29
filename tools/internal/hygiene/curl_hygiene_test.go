package hygiene

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckCurlHygienePassesOnRepository(t *testing.T) {
	t.Parallel()
	root := hygieneRepoRoot(t)
	var stderr bytes.Buffer
	if rc := CheckCurlHygiene(CurlHygieneOptions{RepoRoot: root}, &stderr); rc != 0 {
		t.Fatalf("CheckCurlHygiene failed on repository (rc=%d):\n%s", rc, stderr.String())
	}
}

func TestHardenedDownloadsRetainSHA256AndPortableRetryAllErrors(t *testing.T) {
	t.Parallel()
	root := hygieneRepoRoot(t)
	files := []string{
		"GNUmakefile",
		".github/actions/install-tooling-linters/action.yml",
		"tools/check-hygiene.sh",
		"tools/ensure-gh.sh",
	}
	for _, rel := range files {
		raw, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		text := string(raw)
		for _, want := range []string{
			"--retry 5",
			"--retry-delay 2",
			"--connect-timeout 15",
			"--max-time 120",
			"curl --help all 2>/dev/null | grep -q -- '--retry-all-errors'",
			"sha256sum -c -",
		} {
			if !strings.Contains(text, want) {
				t.Errorf("%s missing expected hardened download snippet %q", rel, want)
			}
		}
	}
}

func TestCheckCurlHygieneRejectsBareCurlAcrossTargetLocations(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		relPath string
		content string
		wantErr string
	}{
		{
			name:    "gnumakefile_bare_curl",
			relPath: "GNUmakefile",
			content: "bin:\n\t@set -eu; \\\n\t  curl -fsSL \"https://example.invalid/tool.tar.gz\" -o out.tar.gz\n",
			wantErr: "GNUmakefile:2 invokes curl without required --retry and --max-time flag(s)",
		},
		{
			name:    "action_missing_max_time",
			relPath: ".github/actions/install-foo/action.yml",
			content: "runs:\n  using: composite\n  steps:\n    - run: |\n        curl -fsSL --retry 5 https://example.invalid/foo.tgz -o foo.tgz\n",
			wantErr: ".github/actions/install-foo/action.yml:5 invokes curl without required --max-time flag(s)",
		},
		{
			name:    "workflow_missing_retry",
			relPath: ".github/workflows/ci.yml",
			content: "jobs:\n  build:\n    steps:\n      - run: curl -fsSL --max-time 60 https://example.invalid/x -o x\n",
			wantErr: ".github/workflows/ci.yml:4 invokes curl without required --retry flag(s)",
		},
		{
			name:    "tools_script_command_substitution",
			relPath: "tools/fetch.sh",
			content: "#!/usr/bin/env bash\nver=\"$(curl -fsSL https://example.invalid/ver)\"\n",
			wantErr: "tools/fetch.sh:2 invokes curl without required --retry and --max-time flag(s)",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			full := filepath.Join(dir, tc.relPath)
			if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
				t.Fatalf("mkdir: %v", err)
			}
			if err := os.WriteFile(full, []byte(tc.content), 0o644); err != nil {
				t.Fatalf("write: %v", err)
			}
			var stderr bytes.Buffer
			if rc := CheckCurlHygiene(CurlHygieneOptions{RepoRoot: dir}, &stderr); rc != 1 {
				t.Fatalf("expected rc=1, got %d (stderr=%q)", rc, stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.wantErr) {
				t.Fatalf("expected stderr to contain %q, got:\n%s", tc.wantErr, stderr.String())
			}
		})
	}
}

func TestScanCurlHygieneHandlesExemptionsAndContinuations(t *testing.T) {
	t.Parallel()

	content := strings.Join([]string{
		"# curl -fsSL https://example.invalid/commented-out",
		`command -v curl >/dev/null 2>&1 || exit 1`,
		`echo "curl -fsSL https://example.invalid/quoted"`,
		`if curl --help all 2>/dev/null | grep -q -- '--retry-all-errors'; then`,
		`  flags=(--retry-all-errors)`,
		`fi`,
		`curl --version`,
		`FOO=bar curl -fsSL \`,
		`  --retry=5 \`,
		`  --max-time=120 \`,
		`  "https://example.invalid/ok.tar.gz" -o ok.tar.gz # inline comment curl -fsSL`,
	}, "\n")

	if got := ScanCurlHygiene("tools/ok.sh", content); len(got) != 0 {
		t.Fatalf("expected zero violations for hardened/exempt curl usages, got: %v", got)
	}
}
