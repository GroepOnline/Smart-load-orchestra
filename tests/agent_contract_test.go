package tests

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v3"
)

func TestAgentSkillIndexAndMetadata(t *testing.T) {
	t.Parallel()
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	indexBytes, err := os.ReadFile(filepath.Join(root, "AGENTS.md"))
	if err != nil {
		t.Fatalf("read AGENTS.md: %v", err)
	}
	index := string(indexBytes)
	skillLinkRe := regexp.MustCompile(`\]\(([^)]+/SKILL\.md)\)`)
	for _, m := range skillLinkRe.FindAllStringSubmatch(index, -1) {
		p := filepath.Join(root, filepath.FromSlash(m[1]))
		info, err := os.Stat(p)
		if err != nil || info.IsDir() {
			t.Errorf("AGENTS.md link %q does not point to a file", m[1])
		}
	}

	verifyProfileRe := regexp.MustCompile(`VERIFY_PROFILE=m\d+\s+make verify`)
	mdLinkRe := regexp.MustCompile(`\]\(([^)]+)\)`)

	for _, folder := range []string{".agents", ".cursor"} {
		skills, err := filepath.Glob(filepath.Join(root, folder, "skills", "*", "SKILL.md"))
		if err != nil || len(skills) == 0 {
			t.Fatalf("no skills found under %s/skills", folder)
		}
		for _, path := range skills {
			rawBytes, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read %s: %v", path, err)
			}
			raw := string(rawBytes)
			parts := strings.SplitN(raw, "---", 3)
			if len(parts) < 3 {
				t.Fatalf("%s missing YAML frontmatter", path)
			}
			var data struct {
				Name        string `yaml:"name"`
				Description string `yaml:"description"`
				Chains      struct {
					Skills []string `yaml:"skills"`
				} `yaml:"chains"`
			}
			if err := yaml.Unmarshal([]byte(parts[1]), &data); err != nil {
				t.Fatalf("parse frontmatter %s: %v", path, err)
			}
			parentName := filepath.Base(filepath.Dir(path))
			if data.Name != parentName {
				t.Errorf("%s name=%q, want %q", path, data.Name, parentName)
			}
			if strings.TrimSpace(data.Description) == "" {
				t.Errorf("%s empty description", path)
			}
			if slices.Contains(data.Chains.Skills, data.Name) {
				t.Errorf("%s chains itself", path)
			}
			rel, _ := filepath.Rel(root, path)
			if !strings.Contains(index, "("+filepath.ToSlash(rel)+")") {
				t.Errorf("%s missing from AGENTS.md index", rel)
			}
			if verifyProfileRe.MatchString(raw) {
				t.Errorf("%s contains hardcoded VERIFY_PROFILE=mN make verify", rel)
			}
			for _, m := range mdLinkRe.FindAllStringSubmatch(raw, -1) {
				link := m[1]
				if strings.Contains(link, "://") {
					continue
				}
				target := strings.SplitN(link, "#", 2)[0]
				if _, err := os.Stat(filepath.Join(filepath.Dir(path), filepath.FromSlash(target))); err != nil {
					t.Errorf("%s broken relative link %q", rel, link)
				}
			}
		}
	}
}

type candidateFixture struct {
	t       *testing.T
	repoDir string
	script  string
	env     []string
}

func newCandidateFixture(t *testing.T) *candidateFixture {
	t.Helper()
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	tmp := t.TempDir()
	repoDir := filepath.Join(tmp, "repo")
	if err := os.MkdirAll(repoDir, 0o755); err != nil {
		t.Fatal(err)
	}
	var env []string
	for _, entry := range os.Environ() {
		k, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(k, "GIT_") || strings.HasPrefix(k, "MAKE") {
			continue
		}
		env = append(env, entry)
	}
	env = append(env, "TMPDIR="+tmp, "VERIFY_PROFILE=old", "MAKEFLAGS=-n")
	f := &candidateFixture{
		t:       t,
		repoDir: repoDir,
		script:  filepath.Join(root, "tools", "verify-candidate.sh"),
		env:     env,
	}
	f.git("init", "--quiet")
	return f
}

func (f *candidateFixture) git(args ...string) {
	f.t.Helper()
	cmdArgs := append([]string{
		"-c", "user.name=Test",
		"-c", "user.email=test@example.org",
		"-c", "commit.gpgsign=false",
		"-c", "core.hooksPath=/dev/null",
	}, args...)
	cmd := exec.Command("git", cmdArgs...)
	cmd.Dir = f.repoDir
	cmd.Env = f.env
	if out, err := cmd.CombinedOutput(); err != nil {
		f.t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

func (f *candidateFixture) verify(recipe string, dirty bool, build string) (int, string) {
	f.t.Helper()
	if recipe == "" {
		recipe = "true"
	}
	if build == "" {
		build = "echo built"
	}
	makefile := "VERIFY_PROFILE ?= active\nbuild:\n\t@" + build + "\nverify:\n" +
		"\t@test \"$(VERIFY_PROFILE)\" = active\n\t@" + recipe + "\n"
	if err := os.WriteFile(filepath.Join(f.repoDir, "GNUmakefile"), []byte(makefile), 0o644); err != nil {
		f.t.Fatal(err)
	}
	f.git("add", "GNUmakefile")
	f.git("commit", "-m", "fixture")
	if dirty {
		if err := os.WriteFile(filepath.Join(f.repoDir, "untracked"), nil, 0o644); err != nil {
			f.t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", `export FIXTURE_PID=$$; exec "$1"`, "fixture", f.script)
	cmd.Dir = f.repoDir
	cmd.Env = f.env
	var stdout, stderr strings.Builder
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	rc := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			rc = ee.ExitCode()
		} else {
			f.t.Fatalf("verify-candidate.sh: %v\nstderr=%s", err, stderr.String())
		}
	}
	dir := strings.TrimPrefix(strings.TrimSpace(stdout.String()), "Evidence: ")
	statusRaw, err := os.ReadFile(filepath.Join(dir, "status"))
	if err != nil {
		f.t.Fatalf("read status in %q: %v (stdout=%q stderr=%q)", dir, err, stdout.String(), stderr.String())
	}
	gotStatus, err := strconv.Atoi(strings.TrimSpace(string(statusRaw)))
	if err != nil || gotStatus != rc {
		f.t.Fatalf("status file=%q rc=%d", string(statusRaw), rc)
	}
	receiptBytes, err := os.ReadFile(filepath.Join(dir, "receipt"))
	if err != nil {
		f.t.Fatalf("read receipt: %v", err)
	}
	return rc, string(receiptBytes)
}

func TestVerifyCandidateWrapperContracts(t *testing.T) {
	t.Run("default profile and clean checkout", func(t *testing.T) {
		f := newCandidateFixture(t)
		rc, receipt := f.verify("", false, "")
		if rc != 0 || !strings.Contains(receipt, "profile=active") || !strings.Contains(receipt, "verify exit=0") || strings.Count(receipt, "clean=") != 3 {
			t.Fatalf("rc=%d receipt=%q", rc, receipt)
		}
	})

	t.Run("dirty input stops before build", func(t *testing.T) {
		f := newCandidateFixture(t)
		rc, receipt := f.verify("", true, "")
		if rc == 0 || strings.Contains(receipt, "make build") {
			t.Fatalf("rc=%d receipt=%q", rc, receipt)
		}
	})

	t.Run("new untracked output invalidates verification", func(t *testing.T) {
		f := newCandidateFixture(t)
		rc, receipt := f.verify("touch unexpected", false, "")
		if rc == 0 || !strings.Contains(receipt, "unexpected") {
			t.Fatalf("rc=%d receipt=%q", rc, receipt)
		}
	})

	t.Run("clean head change invalidates verification", func(t *testing.T) {
		f := newCandidateFixture(t)
		rc, receipt := f.verify("git -c user.name=Test -c user.email=test@example.org -c commit.gpgsign=false -c core.hooksPath=/dev/null commit --allow-empty -m changed", false, "")
		if rc == 0 || !strings.Contains(receipt, "changed HEAD") {
			t.Fatalf("rc=%d receipt=%q", rc, receipt)
		}
	})

	t.Run("terminated build never records success", func(t *testing.T) {
		f := newCandidateFixture(t)
		rc, receipt := f.verify("", false, `kill -TERM "$$FIXTURE_PID"`)
		if rc != 143 || !strings.Contains(receipt, "exit=143") || strings.Contains(receipt, "make verify") {
			t.Fatalf("rc=%d receipt=%q", rc, receipt)
		}
	})

	t.Run("gate failure is preserved", func(t *testing.T) {
		f := newCandidateFixture(t)
		rc, receipt := f.verify("false", false, "")
		if rc != 2 || !strings.Contains(receipt, "verify exit=2") {
			t.Fatalf("rc=%d receipt=%q", rc, receipt)
		}
	})
}
