package runtime

import (
	"os"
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

func TestInjectResolvedOutputEnvAndNeedsExpressions(t *testing.T) {
	resolved := &domain.ResolvedJobOutputs{
		Env:   map[string]string{"PREVIEW_URL": "https://pr19.example"},
		Needs: map[string]string{"deploy.preview_url": "https://pr19.example"},
	}
	env, err := runtimeoutputs.InjectEnv([]string{"PATH=/usr/bin"}, resolved, forbiddenEnvOverride, setEnvVar)
	if err != nil {
		t.Fatalf("InjectEnv: %v", err)
	}
	if m := envMapFromSlice(env); m["PREVIEW_URL"] != "https://pr19.example" {
		t.Fatalf("PREVIEW_URL=%q", m["PREVIEW_URL"])
	}

	// Reserved env override fails closed.
	if _, err := runtimeoutputs.InjectEnv([]string{"PATH=/usr/bin"}, &domain.ResolvedJobOutputs{
		Env: map[string]string{"GITHUB_OUTPUT": "/tmp/evil"},
	}, forbiddenEnvOverride, setEnvVar); err == nil {
		t.Fatal("expected reserved env override to fail")
	}

	cmd := "curl -fsS ${{ needs.deploy.outputs.preview_url }}/health && echo ${{ needs.other.outputs.unknown }}"
	got := runtimeoutputs.ResolveNeedsExpr(cmd, resolved)
	want := "curl -fsS https://pr19.example/health && echo ${{ needs.other.outputs.unknown }}"
	if got != want {
		t.Fatalf("resolveNeedsOutputExpressions=%q, want %q", got, want)
	}
}
