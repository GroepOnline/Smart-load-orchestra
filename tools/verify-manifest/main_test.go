package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

type manifestTestRepo struct {
	t   *testing.T
	dir string
}

func newManifestTestRepo(t *testing.T) *manifestTestRepo {
	t.Helper()
	r := &manifestTestRepo{t: t, dir: t.TempDir()}
	r.git("init", "-b", "main")
	r.git("config", "user.name", "Test Bot")
	r.git("config", "user.email", "test@example.invalid")

	r.write("README.md", "initial\n")
	r.write("keep.txt", "keep\n")
	r.write("delete_me.txt", "gone soon\n")
	r.write("internal/bootstrap/testdata/golden.json", "{\"golden\":true}\n")
	r.git("add", ".")
	r.git("commit", "-m", "base commit")

	baseSHA := r.git("rev-parse", "HEAD")
	r.git("update-ref", "refs/remotes/origin/main", baseSHA)
	r.git("checkout", "-b", "stitch/test-manifest")
	return r
}

func (r *manifestTestRepo) git(args ...string) string {
	r.t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = r.dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		r.t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
	}
	return strings.TrimSpace(string(out))
}

func (r *manifestTestRepo) write(rel, content string) {
	r.t.Helper()
	full := filepath.Join(r.dir, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		r.t.Fatalf("mkdir %s: %v", full, err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		r.t.Fatalf("write %s: %v", full, err)
	}
}

func (r *manifestTestRepo) read(rel string) []byte {
	r.t.Helper()
	data, err := os.ReadFile(filepath.Join(r.dir, filepath.FromSlash(rel)))
	if err != nil {
		r.t.Fatalf("read %s: %v", rel, err)
	}
	return data
}

func TestGenerateAndVerifyDeterministic(t *testing.T) {
	r := newManifestTestRepo(t)
	r.write("README.md", "updated\n")
	r.write("added.go", "package demo\n")
	r.write("internal/httpapi/api.gen.go", "package httpapi\n")
	r.git("rm", "delete_me.txt")
	r.git("add", ".")
	r.git("commit", "-m", "feature changes")

	var out1 bytes.Buffer
	if err := run([]string{
		"generate",
		"--repo", r.dir,
		"--checks", "verify-lint,gofmt,domain-proof,gofmt",
		"--proof-artifacts", "keep.txt",
	}, &out1); err != nil {
		t.Fatalf("generate #1 failed: %v", err)
	}
	first := r.read(defaultManifestPath)

	var out2 bytes.Buffer
	if err := run([]string{
		"generate",
		"--repo", r.dir,
		"--checks", "domain-proof,gofmt,verify-lint",
		"--proof-artifacts", "keep.txt",
	}, &out2); err != nil {
		t.Fatalf("generate #2 failed: %v", err)
	}
	second := r.read(defaultManifestPath)
	if !bytes.Equal(first, second) {
		t.Fatalf("manifest generation is not deterministic:\n--- first ---\n%s\n--- second ---\n%s", first, second)
	}

	// Verify before committing manifest (working tree mode).
	var vout bytes.Buffer
	if err := run([]string{"verify", "--repo", r.dir}, &vout); err != nil {
		t.Fatalf("verify before commit failed: %v", err)
	}

	// Commit manifest and verify both working-tree mode and --ref mode.
	r.git("add", defaultManifestPath)
	r.git("commit", "-m", "commit verification manifest")
	headSHA := r.git("rev-parse", "HEAD")

	vout.Reset()
	if err := run([]string{"verify", "--repo", r.dir}, &vout); err != nil {
		t.Fatalf("verify after commit failed: %v", err)
	}
	vout.Reset()
	if err := run([]string{"verify", "--repo", r.dir, "--ref", headSHA}, &vout); err != nil {
		t.Fatalf("verify --ref failed: %v", err)
	}
}

func TestVerifyFailClosedCases(t *testing.T) {
	t.Run("missing manifest fails closed", func(t *testing.T) {
		r := newManifestTestRepo(t)
		r.write("README.md", "changed\n")
		r.git("add", ".")
		r.git("commit", "-m", "change without manifest")

		var out bytes.Buffer
		err := run([]string{"verify", "--repo", r.dir}, &out)
		if err == nil || !strings.Contains(err.Error(), "read verification manifest") {
			t.Fatalf("expected missing manifest error, got %v", err)
		}
	})

	t.Run("tampered changed file fails closed", func(t *testing.T) {
		r := newManifestTestRepo(t)
		r.write("README.md", "verified content\n")
		r.git("add", ".")
		r.git("commit", "-m", "verified")

		var out bytes.Buffer
		if err := run([]string{"generate", "--repo", r.dir}, &out); err != nil {
			t.Fatalf("generate failed: %v", err)
		}
		r.git("add", defaultManifestPath)
		r.git("commit", "-m", "add manifest")

		r.write("README.md", "tampered content\n")
		err := run([]string{"verify", "--repo", r.dir}, &out)
		if err == nil || !strings.Contains(err.Error(), "sha256 mismatch") {
			t.Fatalf("expected sha256 mismatch error, got %v", err)
		}
	})

	t.Run("uncovered committed and untracked files fail closed", func(t *testing.T) {
		r := newManifestTestRepo(t)
		r.write("README.md", "v1\n")
		r.git("add", ".")
		r.git("commit", "-m", "v1")

		var out bytes.Buffer
		if err := run([]string{"generate", "--repo", r.dir}, &out); err != nil {
			t.Fatalf("generate failed: %v", err)
		}
		r.git("add", defaultManifestPath)
		r.git("commit", "-m", "add manifest")

		// Untracked file fails closed in working tree verify.
		r.write("sneaky.go", "package main\n")
		err := run([]string{"verify", "--repo", r.dir}, &out)
		if err == nil || !strings.Contains(err.Error(), "uncovered untracked") {
			t.Fatalf("expected uncovered untracked error, got %v", err)
		}

		// Committed new file without updating manifest fails closed in both modes.
		r.git("add", "sneaky.go")
		r.git("commit", "-m", "uncovered file")
		headSHA := r.git("rev-parse", "HEAD")

		err = run([]string{"verify", "--repo", r.dir}, &out)
		if err == nil || !strings.Contains(err.Error(), "uncovered changed file") {
			t.Fatalf("expected uncovered changed file error, got %v", err)
		}
		err = run([]string{"verify", "--repo", r.dir, "--ref", headSHA}, &out)
		if err == nil || !strings.Contains(err.Error(), "uncovered changed file") {
			t.Fatalf("expected uncovered changed file error with --ref, got %v", err)
		}
	})

	t.Run("tampered manifest fields fail closed", func(t *testing.T) {
		r := newManifestTestRepo(t)
		r.write("README.md", "v1\n")
		r.git("add", ".")
		r.git("commit", "-m", "v1")

		var out bytes.Buffer
		if err := run([]string{"generate", "--repo", r.dir}, &out); err != nil {
			t.Fatalf("generate failed: %v", err)
		}
		origBytes := r.read(defaultManifestPath)
		var orig Manifest
		if err := json.Unmarshal(origBytes, &orig); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}

		cases := []struct {
			name   string
			mutate func(*Manifest)
			want   string
		}{
			{"non-pass status", func(m *Manifest) { m.Status = "FAIL" }, "manifest status"},
			{"nonzero failures", func(m *Manifest) { m.Failures = 1 }, "failures=1"},
			{"nonzero skipped", func(m *Manifest) { m.Skipped = 1 }, "skipped=1"},
			{"clean_tree false", func(m *Manifest) { m.CleanTree = false }, "clean_tree is false"},
			{"empty checks", func(m *Manifest) { m.Checks = nil }, "checks list is empty"},
			{"wrong base_ref", func(m *Manifest) { m.BaseRef = "origin/dev" }, "base_ref"},
			{"stale base_sha", func(m *Manifest) { m.BaseSHA = strings.Repeat("a", 40) }, "stale manifest base_sha"},
			{"stale base_tree_sha", func(m *Manifest) { m.BaseTreeSHA = strings.Repeat("b", 40) }, "stale manifest base_tree_sha"},
			{"tampered digest", func(m *Manifest) { m.DiffDigestSHA256 = strings.Repeat("c", 64) }, "diff_digest_sha256 mismatch"},
			{"tampered proof hash", func(m *Manifest) { m.ProofArtifacts[0].SHA256 = strings.Repeat("d", 64) }, "sha256 mismatch for proof artifact"},
			{"extra file in manifest", func(m *Manifest) {
				m.ChangedFiles = append(m.ChangedFiles, FileEntry{Path: "zz_ghost.go", Status: "A", SHA256: strings.Repeat("e", 64)})
			}, "unchanged/extra file"},
			{"status mismatch", func(m *Manifest) { m.ChangedFiles[0].Status = "A" }, "status mismatch"},
			{"proof artifact traversal", func(m *Manifest) {
				m.ProofArtifacts[0].Path = "../outside.txt"
			}, "invalid proof_artifacts entry path"},
			{"proof artifact absolute path", func(m *Manifest) {
				m.ProofArtifacts[0].Path = "/etc/passwd"
			}, "invalid proof_artifacts entry path"},
			{"proof artifact non-normalized path", func(m *Manifest) {
				m.ProofArtifacts[0].Path = "internal/bootstrap/testdata/../testdata/golden.json"
			}, "path must be normalized"},
			{"changed file traversal", func(m *Manifest) {
				m.ChangedFiles[0].Path = "../escape.go"
			}, "invalid changed_files entry path"},
			{"changed file absolute path", func(m *Manifest) {
				m.ChangedFiles[0].Path = "/etc/passwd"
			}, "invalid changed_files entry path"},
			{"changed file non-normalized path", func(m *Manifest) {
				m.ChangedFiles[0].Path = "./README.md"
			}, "path must be normalized"},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cp := orig
				cp.Checks = append([]string(nil), orig.Checks...)
				cp.ChangedFiles = append([]FileEntry(nil), orig.ChangedFiles...)
				cp.ProofArtifacts = append([]ProofArtifact(nil), orig.ProofArtifacts...)
				tc.mutate(&cp)
				data, err := marshalManifest(&cp)
				if err != nil {
					t.Fatal(err)
				}
				r.write(defaultManifestPath, string(data))
				err = run([]string{"verify", "--repo", r.dir}, &out)
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("case %s: expected error containing %q, got %v", tc.name, tc.want, err)
				}
			})
		}
	})

	t.Run("generate fails closed on dirty working tree", func(t *testing.T) {
		r := newManifestTestRepo(t)
		r.write("README.md", "dirty\n")
		var out bytes.Buffer
		err := run([]string{"generate", "--repo", r.dir}, &out)
		if err == nil || !strings.Contains(err.Error(), "working tree is not clean") {
			t.Fatalf("expected dirty tree error, got %v", err)
		}
	})

	t.Run("cli usage and invalid arguments fail closed", func(t *testing.T) {
		var out bytes.Buffer
		if err := run(nil, &out); err == nil {
			t.Fatal("expected error with no args")
		}
		if err := run([]string{"bogus"}, &out); err == nil {
			t.Fatal("expected error with unknown subcommand")
		}
		if err := run([]string{"generate", "--output", "../escape.json"}, &out); err == nil {
			t.Fatal("expected error with escaping --output")
		}
		if err := run([]string{"verify", "--manifest", "/abs/path.json"}, &out); err == nil {
			t.Fatal("expected error with absolute --manifest")
		}
	})

	t.Run("readSourceBytes and sourceFileExists reject traversal and escapes", func(t *testing.T) {
		r := newManifestTestRepo(t)
		outside := filepath.Join(filepath.Dir(r.dir), "outside-secret.txt")
		if err := os.WriteFile(outside, []byte("secret\n"), 0o600); err != nil {
			t.Fatalf("write outside file: %v", err)
		}
		if err := os.Symlink(outside, filepath.Join(r.dir, "escape_link.txt")); err != nil {
			t.Fatalf("create escape symlink: %v", err)
		}

		badPaths := []string{
			"",
			".",
			"..",
			"../outside-secret.txt",
			"sub/../../outside-secret.txt",
			"/etc/passwd",
			"./README.md",
			"a/../README.md",
			"a\\b.txt",
			" README.md ",
		}
		for _, p := range badPaths {
			if _, err := readSourceBytes(r.dir, "", p); err == nil {
				t.Fatalf("readSourceBytes(%q) unexpectedly succeeded", p)
			}
			if _, err := readSourceBytes(r.dir, "HEAD", p); err == nil {
				t.Fatalf("readSourceBytes(HEAD, %q) unexpectedly succeeded", p)
			}
			if _, err := sourceFileExists(r.dir, "", p); err == nil {
				t.Fatalf("sourceFileExists(%q) unexpectedly succeeded", p)
			}
			if _, err := sourceFileExists(r.dir, "HEAD", p); err == nil {
				t.Fatalf("sourceFileExists(HEAD, %q) unexpectedly succeeded", p)
			}
		}

		// Symlink escaping repository root must fail closed via os.OpenRoot.
		if _, err := readSourceBytes(r.dir, "", "escape_link.txt"); err == nil {
			t.Fatal("readSourceBytes unexpectedly followed symlink escaping repo root")
		}
		if _, err := sourceFileExists(r.dir, "", "escape_link.txt"); err == nil {
			t.Fatal("sourceFileExists unexpectedly followed symlink escaping repo root")
		}

		// Valid repository-relative paths succeed.
		data, err := readSourceBytes(r.dir, "", "README.md")
		if err != nil || string(data) != "initial\n" {
			t.Fatalf("readSourceBytes valid file failed: data=%q err=%v", string(data), err)
		}
		exists, err := sourceFileExists(r.dir, "", "README.md")
		if err != nil || !exists {
			t.Fatalf("sourceFileExists valid file failed: exists=%v err=%v", exists, err)
		}
		exists, err = sourceFileExists(r.dir, "", "does-not-exist.txt")
		if err != nil || exists {
			t.Fatalf("sourceFileExists missing file failed: exists=%v err=%v", exists, err)
		}
	})
}
