package runtime

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
	"github.com/GroepOnline/Smart-load-orchestra/internal/runtime/cache"
	runtimeoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/runtime/outputs"
)

func envMapFromSlice(env []string) map[string]string {
	out := make(map[string]string, len(env))
	for _, entry := range env {
		if k, v, ok := strings.Cut(entry, "="); ok {
			out[k] = v
		}
	}
	return out
}

func TestExecutableEnvInjectsChefAndGitHubOutput(t *testing.T) {
	ws := t.TempDir()
	env, err := executableEnv(ws, []string{"PATH"})
	if err != nil {
		t.Fatalf("executableEnv: %v", err)
	}
	m := envMapFromSlice(env)
	chefOut := m[runtimeoutputs.ChefOutputEnvVar]
	ghOut := m[runtimeoutputs.GitHubOutputEnvVar]
	if chefOut == "" || chefOut != ghOut {
		t.Fatalf("CHEF_OUTPUT=%q GITHUB_OUTPUT=%q, want identical non-empty path", chefOut, ghOut)
	}
	if !strings.HasPrefix(chefOut, ws) {
		t.Fatalf("output file %q not inside workspace %q", chefOut, ws)
	}
	info, err := os.Lstat(chefOut)
	if err != nil || !info.Mode().IsRegular() {
		t.Fatalf("output file stat err=%v mode=%v", err, info)
	}

	// Lease env also injects both variables.
	leaseWS := t.TempDir()
	lease := &CacheLease{
		XDGDir:     filepath.Join(leaseWS, "xdg"),
		GoBuildDir: filepath.Join(leaseWS, "gobuild"),
		GoModDir:   filepath.Join(leaseWS, "gomod"),
	}
	leaseEnv, err := cache.ExecutableEnv(leaseWS, []string{"PATH"}, lease)
	if err != nil {
		t.Fatalf("cache.ExecutableEnv: %v", err)
	}
	lm := envMapFromSlice(leaseEnv)
	if lm[runtimeoutputs.ChefOutputEnvVar] == "" || lm[runtimeoutputs.ChefOutputEnvVar] != lm[runtimeoutputs.GitHubOutputEnvVar] {
		t.Fatalf("lease CHEF_OUTPUT=%q GITHUB_OUTPUT=%q", lm[runtimeoutputs.ChefOutputEnvVar], lm[runtimeoutputs.GitHubOutputEnvVar])
	}

	// Allowlist forbids overriding CHEF_OUTPUT and GITHUB_OUTPUT.
	for _, name := range []string{"CHEF_OUTPUT", "GITHUB_OUTPUT"} {
		if err := validateEnvAllowlist([]string{"PATH", name}); err == nil {
			t.Fatalf("expected allowlist with %q to be rejected", name)
		}
	}
}

func TestCollectAttemptOutputsParsesSingleAndMultilineAndRedacts(t *testing.T) {
	ws := t.TempDir()
	outputPath, err := runtimeoutputs.PrepareFile(ws)
	if err != nil {
		t.Fatalf("prepareAttemptOutputFile: %v", err)
	}
	content := strings.Join([]string{
		"deployment_url=https://initial.example",
		"deployment_url=https://final.example",
		"notes<<EOF",
		"line one",
		"line two with secret=my-runtime-secret-val",
		"EOF",
		"api_token=raw-secret",
		"crlf_key<<DELIM\r",
		"hello\r",
		"world\r",
		"DELIM\r",
		"",
	}, "\n")
	if err := os.WriteFile(outputPath, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := runtimeoutputs.Collect(ws, outputPath, [][]byte{[]byte("my-runtime-secret-val")})
	if err != nil {
		t.Fatalf("collectAttemptOutputs: %v", err)
	}
	if got["deployment_url"] != "https://final.example" {
		t.Fatalf("deployment_url=%q", got["deployment_url"])
	}
	if got["api_token"] != redact.RedactedValue {
		t.Fatalf("api_token=%q, want redacted", got["api_token"])
	}
	if strings.Contains(got["notes"], "my-runtime-secret-val") {
		t.Fatalf("runtime secret leaked in notes: %q", got["notes"])
	}
	if got["crlf_key"] != "hello\nworld" {
		t.Fatalf("crlf_key=%q, want %q", got["crlf_key"], "hello\nworld")
	}
}

func TestCollectAttemptOutputsRejectsSymlinkAndEscape(t *testing.T) {
	ws := t.TempDir()
	outside := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outside, []byte("k=v\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Direct path escape outside workspace.
	if _, err := runtimeoutputs.Collect(ws, outside, nil); err == nil {
		t.Fatal("expected path outside workspace to be rejected")
	}

	// Symlink output file inside workspace.
	outputPath, err := runtimeoutputs.PrepareFile(ws)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(outputPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, outputPath); err != nil {
		t.Fatal(err)
	}
	if _, err := runtimeoutputs.Collect(ws, outputPath, nil); err == nil {
		t.Fatal("expected symlink output file to be rejected")
	}

	// Unterminated heredoc.
	ws2 := t.TempDir()
	out2, err := runtimeoutputs.PrepareFile(ws2)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(out2, []byte("body<<EOF\nno end\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := runtimeoutputs.Collect(ws2, out2, nil); err == nil {
		t.Fatal("expected unterminated heredoc to fail")
	}
}

func TestInjectResolvedOutputEnvAndShellMetacharacterSafety(t *testing.T) {
	payload := "$(id); `uname`; 'single' \"double\"\nsecond-line"
	resolved := &domain.ResolvedJobOutputs{
		Env:   map[string]string{"PREVIEW_URL": payload},
		Needs: map[string]string{"deploy.preview_url": payload},
	}
	env, err := runtimeoutputs.InjectEnv([]string{"PATH=" + os.Getenv("PATH")}, resolved, forbiddenEnvOverride, setEnvVar)
	if err != nil {
		t.Fatalf("InjectEnv: %v", err)
	}
	if m := envMapFromSlice(env); m["PREVIEW_URL"] != payload {
		t.Fatalf("PREVIEW_URL=%q, want %q", m["PREVIEW_URL"], payload)
	}

	// Execute via sh -c reading "$PREVIEW_URL": metacharacters must pass verbatim without executing.
	cmd := exec.Command("sh", "-c", `printf '%s' "$PREVIEW_URL"`)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("sh -c failed: %v (%s)", err, string(out))
	}
	if string(out) != payload {
		t.Fatalf("sh -c output=%q, want verbatim payload %q", string(out), payload)
	}

	// Reserved env override fails closed.
	if _, err := runtimeoutputs.InjectEnv([]string{"PATH=/usr/bin"}, &domain.ResolvedJobOutputs{
		Env: map[string]string{"GITHUB_OUTPUT": "/tmp/evil"},
	}, forbiddenEnvOverride, setEnvVar); err == nil {
		t.Fatal("expected reserved env override to fail")
	}

	// Inline needs expression in command fails closed with env: guidance.
	badCmd := "curl -fsS ${{ needs.deploy.outputs.preview_url }}/health"
	if err := runtimeoutputs.RejectNeedsExpr(badCmd); err == nil || !strings.Contains(err.Error(), "env:") {
		t.Fatalf("RejectNeedsExpr(%q) = %v, want env: migration error", badCmd, err)
	}
}

func TestJobImpactPrepareRejectsInlineNeedsAndInjectsEnvSafely(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	payload := "$(id); `uname`; 'quoted' \"double\"\nline2"

	// Inline needs expression in job command fails closed during prepare.
	badJob := AttemptJob{
		JobID: "job_bad_needs",
		Impact: validPrepareImpact(
			sha, tree, `curl -fsS "${{ needs.deploy.outputs.preview_url }}/health"`,
		),
		ResolvedOutputs: &domain.ResolvedJobOutputs{
			Env:   map[string]string{"PREVIEW_URL": payload},
			Needs: map[string]string{"deploy.preview_url": payload},
		},
	}
	badPrepare, _ := newTestJobImpactPrepare(t, remoteBase, badJob)
	if _, err := badPrepare(context.Background(), Attempt{ID: "att_bad", JobID: "job_bad_needs", IsolationClass: "process"}); err == nil {
		t.Fatal("expected prepare to fail closed on inline needs expression")
	} else if !strings.Contains(err.Error(), "env:") {
		t.Fatalf("expected env: migration guidance in error, got %v", err)
	}

	// Literal command reading $PREVIEW_URL succeeds with payload passed exclusively via Env.
	okJob := AttemptJob{
		JobID:  "job_ok_env",
		Impact: validPrepareImpact(sha, tree, `printf '%s' "$PREVIEW_URL"`),
		ResolvedOutputs: &domain.ResolvedJobOutputs{
			Env:   map[string]string{"PREVIEW_URL": payload},
			Needs: map[string]string{"deploy.preview_url": payload},
		},
	}
	okPrepare, _ := newTestJobImpactPrepare(t, remoteBase, okJob)
	prepared, err := okPrepare(context.Background(), Attempt{ID: "att_ok", JobID: "job_ok_env", IsolationClass: "process"})
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer func() { _ = prepared.Cleanup() }()
	if len(prepared.Argv) != 3 || prepared.Argv[0] != "sh" || prepared.Argv[1] != "-c" || prepared.Argv[2] != `printf '%s' "$PREVIEW_URL"` {
		t.Fatalf("unexpected argv=%v", prepared.Argv)
	}
	if m := envMapFromSlice(prepared.Env); m["PREVIEW_URL"] != payload {
		t.Fatalf("PREVIEW_URL=%q, want %q", m["PREVIEW_URL"], payload)
	}
}
