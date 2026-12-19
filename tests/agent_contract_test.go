package tests

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func repoRootDir(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Clean(filepath.Join(wd, ".."))
}

func TestAgentSkillIndexAndMetadata(t *testing.T) {
	root := repoRootDir(t)
	indexBytes, err := os.ReadFile(filepath.Join(root, "AGENTS.md"))
	if err != nil {
		t.Fatal(err)
	}
	index := string(indexBytes)

	skillLinkRE := regexp.MustCompile(`\]\(([^)]+/SKILL\.md)\)`)
	for _, m := range skillLinkRE.FindAllStringSubmatch(index, -1) {
		p := filepath.Join(root, m[1])
		info, err := os.Stat(p)
		if err != nil || info.IsDir() {
			t.Errorf("AGENTS.md references missing skill: %s", m[1])
		}
	}

	mdLinkRE := regexp.MustCompile(`\]\(([^)]+)\)`)
	oldVerifyRE := regexp.MustCompile(`VERIFY_PROFILE=m\d+\s+make verify`)

	for _, folder := range []string{".agents", ".cursor"} {
		matches, err := filepath.Glob(filepath.Join(root, folder, "skills", "*", "SKILL.md"))
		if err != nil {
			t.Fatal(err)
		}
		if len(matches) == 0 {
			t.Fatalf("no skills found under %s/skills", folder)
		}
		for _, path := range matches {
			rel, _ := filepath.Rel(root, path)
			t.Run(rel, func(t *testing.T) {
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				text := string(raw)
				parts := strings.SplitN(text, "---", 3)
				if len(parts) < 3 {
					t.Fatalf("missing YAML frontmatter in %s", rel)
				}
				var meta struct {
					Name        string `yaml:"name"`
					Description string `yaml:"description"`
					Chains      struct {
						Skills []string `yaml:"skills"`
					} `yaml:"chains"`
				}
				if err := yaml.Unmarshal([]byte(parts[1]), &meta); err != nil {
					t.Fatalf("invalid YAML frontmatter in %s: %v", rel, err)
				}
				wantName := filepath.Base(filepath.Dir(path))
				if meta.Name != wantName {
					t.Errorf("skill name %q != dir %q", meta.Name, wantName)
				}
				if strings.TrimSpace(meta.Description) == "" {
					t.Errorf("skill %s has empty description", rel)
				}
				for _, chained := range meta.Chains.Skills {
					if chained == meta.Name {
						t.Errorf("skill %s chains to itself", meta.Name)
					}
				}
				if !strings.Contains(index, "("+filepath.ToSlash(rel)+")") {
					t.Errorf("skill %s not indexed in AGENTS.md", rel)
				}
				if oldVerifyRE.MatchString(text) {
					t.Errorf("skill %s references deprecated VERIFY_PROFILE=mN", rel)
				}
				for _, m := range mdLinkRE.FindAllStringSubmatch(text, -1) {
					link := m[1]
					if strings.Contains(link, "://") {
						continue
					}
					target := strings.SplitN(link, "#", 2)[0]
					if _, err := os.Stat(filepath.Join(filepath.Dir(path), target)); err != nil {
						t.Errorf("broken relative link %q in %s", link, rel)
					}
				}
			})
		}
	}
}

func runCandidateVerify(t *testing.T, recipe, build string, dirty bool) (int, string) {
	t.Helper()
	root := repoRootDir(t)
	tmp := t.TempDir()
	repo := filepath.Join(tmp, "repo")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	var env []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "GIT_") || strings.HasPrefix(kv, "MAKE") {
			continue
		}
		env = append(env, kv)
	}
	env = append(env, "TMPDIR="+tmp, "VERIFY_PROFILE=old", "MAKEFLAGS=-n")

	gitRun := func(args ...string) {
		cmdArgs := append([]string{
			"-c", "user.name=Test",
			"-c", "user.email=test@example.org",
			"-c", "commit.gpgsign=false",
			"-c", "core.hooksPath=/dev/null",
		}, args...)
		cmd := exec.Command("git", cmdArgs...)
		cmd.Dir = repo
		cmd.Env = env
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
	}
	gitRun("init", "--quiet")

	makefile := "VERIFY_PROFILE ?= active\nbuild:\n\t@" + build + "\nverify:\n\t@test \"$(VERIFY_PROFILE)\" = active\n\t@" + recipe + "\n"
	if err := os.WriteFile(filepath.Join(repo, "GNUmakefile"), []byte(makefile), 0o600); err != nil {
		t.Fatal(err)
	}
	gitRun("add", "GNUmakefile")
	gitRun("commit", "-m", "fixture")
	if dirty {
		if err := os.WriteFile(filepath.Join(repo, "untracked"), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	script := filepath.Join(root, "tools", "verify-candidate.sh")
	cmd := exec.Command("bash", "-c", `export FIXTURE_PID=$$; exec "$1"`, "fixture", script)
	cmd.Dir = repo
	cmd.Env = env
	outBytes, err := cmd.Output()
	exitCode := 0
	if err != nil {
		var exitErr *exec.ExitError
		if ok := strings.Contains(err.Error(), "exit status"); ok {
			if ee, ok := err.(*exec.ExitError); ok {
				exitErr = ee
			}
		}
		if exitErr != nil {
			exitCode = exitErr.ExitCode()
		} else {
			t.Fatalf("verify-candidate.sh error: %v", err)
		}
	}
	evidenceDir := strings.TrimPrefix(strings.TrimSpace(string(outBytes)), "Evidence: ")
	statusRaw, err := os.ReadFile(filepath.Join(evidenceDir, "status"))
	if err != nil {
		t.Fatalf("read status in %q: %v", evidenceDir, err)
	}
	recordedStatus, err := strconv.Atoi(strings.TrimSpace(string(statusRaw)))
	if err != nil {
		t.Fatal(err)
	}
	if recordedStatus != exitCode {
		t.Fatalf("recorded status %d != exit code %d", recordedStatus, exitCode)
	}
	receiptBytes, err := os.ReadFile(filepath.Join(evidenceDir, "receipt"))
	if err != nil {
		t.Fatal(err)
	}
	return exitCode, string(receiptBytes)
}

func TestVerifyCandidateContract(t *testing.T) {
	t.Run("default_profile_and_clean_checkout", func(t *testing.T) {
		code, receipt := runCandidateVerify(t, "true", "echo built", false)
		if code != 0 {
			t.Fatalf("expected exit 0, got %d:\n%s", code, receipt)
		}
		if !strings.Contains(receipt, "profile=active") || !strings.Contains(receipt, "verify exit=0") || strings.Count(receipt, "clean=") != 3 {
			t.Fatalf("unexpected receipt:\n%s", receipt)
		}
	})

	t.Run("dirty_input_stops_before_build", func(t *testing.T) {
		code, receipt := runCandidateVerify(t, "true", "echo built", true)
		if code == 0 || strings.Contains(receipt, "make build") {
			t.Fatalf("expected non-zero before build, got %d:\n%s", code, receipt)
		}
	})

	t.Run("new_untracked_output_invalidates", func(t *testing.T) {
		code, receipt := runCandidateVerify(t, "touch unexpected", "echo built", false)
		if code == 0 || !strings.Contains(receipt, "unexpected") {
			t.Fatalf("expected non-zero mentioning unexpected, got %d:\n%s", code, receipt)
		}
	})

	t.Run("clean_head_change_invalidates", func(t *testing.T) {
		recipe := `git -c user.name=Test -c user.email=test@example.org -c commit.gpgsign=false -c core.hooksPath=/dev/null commit --allow-empty -m changed`
		code, receipt := runCandidateVerify(t, recipe, "echo built", false)
		if code == 0 || !strings.Contains(receipt, "changed HEAD") {
			t.Fatalf("expected non-zero mentioning changed HEAD, got %d:\n%s", code, receipt)
		}
	})

	t.Run("terminated_build_never_records_success", func(t *testing.T) {
		code, receipt := runCandidateVerify(t, "true", `kill -TERM "$$FIXTURE_PID"`, false)
		if code != 143 || !strings.Contains(receipt, "exit=143") || strings.Contains(receipt, "make verify") {
			t.Fatalf("expected exit 143 without verify, got %d:\n%s", code, receipt)
		}
	})

	t.Run("gate_failure_is_preserved", func(t *testing.T) {
		code, receipt := runCandidateVerify(t, "false", "echo built", false)
		if code != 2 || !strings.Contains(receipt, "verify exit=2") {
			t.Fatalf("expected exit 2, got %d:\n%s", code, receipt)
		}
	})
}
