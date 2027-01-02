package outputs

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	domainoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/outputs"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

func TestFilePathAndPrepareFile(t *testing.T) {
	if FilePath("") != "" {
		t.Fatal("expected empty path for empty workspace")
	}
	ws := t.TempDir()
	path, err := PrepareFile(ws)
	if err != nil {
		t.Fatalf("PrepareFile: %v", err)
	}
	if path != FilePath(ws) {
		t.Fatalf("path=%q, want %q", path, FilePath(ws))
	}
	// Symlink output file must be rejected.
	target := filepath.Join(t.TempDir(), "escape")
	if err := os.WriteFile(target, []byte("k=v\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, path); err != nil {
		t.Fatal(err)
	}
	if _, err := PrepareFile(ws); err == nil {
		t.Fatal("expected symlink rejection in PrepareFile")
	}
}

func TestCollectParsingAndRedaction(t *testing.T) {
	ws := t.TempDir()
	path, err := PrepareFile(ws)
	if err != nil {
		t.Fatal(err)
	}
	// Empty file returns nil, nil.
	if got, err := Collect(ws, path, nil); err != nil || got != nil {
		t.Fatalf("empty Collect got (%#v, %v)", got, err)
	}
	// Missing file returns nil, nil.
	if got, err := Collect(ws, filepath.Join(ws, "outputs", "missing"), nil); err != nil || got != nil {
		t.Fatalf("missing Collect got (%#v, %v)", got, err)
	}
	// Empty outputPath returns nil, nil.
	if got, err := Collect(ws, "", nil); err != nil || got != nil {
		t.Fatalf("empty path Collect got (%#v, %v)", got, err)
	}
	content := strings.Join([]string{
		"",
		"url=https://preview.example.com\r",
		"notes<<EOF\r",
		"line1 with MY_CUSTOM_SECRET\r",
		"line2\r",
		"EOF",
		"api_token=raw-secret",
		"",
	}, "\n")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := Collect(ws, path, [][]byte{[]byte("MY_CUSTOM_SECRET")})
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if got["url"] != "https://preview.example.com" {
		t.Fatalf("url=%q", got["url"])
	}
	if strings.Contains(got["notes"], "MY_CUSTOM_SECRET") || !strings.Contains(got["notes"], "line2") {
		t.Fatalf("notes=%q", got["notes"])
	}
	if got["api_token"] != redact.RedactedValue {
		t.Fatalf("api_token=%q", got["api_token"])
	}
}

func TestCollectValidationAndContainmentErrors(t *testing.T) {
	ws := t.TempDir()
	path, err := PrepareFile(ws)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Collect("", path, nil); err == nil {
		t.Fatal("expected error for empty workspace")
	}
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("k=v\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Collect(ws, outside, nil); err == nil {
		t.Fatal("expected workspace escape rejection")
	}
	// Symlink output file rejected by Collect.
	symPath := filepath.Join(ws, "outputs", "sym")
	if err := os.Symlink(outside, symPath); err != nil {
		t.Fatal(err)
	}
	if _, err := Collect(ws, symPath, nil); err == nil {
		t.Fatal("expected symlink rejection")
	}
	// Directory as output file rejected.
	dirPath := filepath.Join(ws, "outputs", "subdir")
	if err := os.Mkdir(dirPath, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := Collect(ws, dirPath, nil); err == nil {
		t.Fatal("expected non-regular file rejection")
	}
	// Parse error cases.
	for _, bad := range []string{
		string([]byte{0xff, 0xfe}),
		"no_equals_sign\n",
		"key<<\nvalue\n",
		"key<<EOF\nunterminated\n",
	} {
		if err := os.WriteFile(path, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Collect(ws, path, nil); err == nil {
			t.Fatalf("expected parse error for %q", bad)
		}
	}
	// Oversized file rejected.
	big := strings.Repeat("a", domainoutputs.MaxTotalBytes*4+16)
	if err := os.WriteFile(path, []byte(big), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Collect(ws, path, nil); err == nil {
		t.Fatal("expected size limit rejection")
	}
	// Runtime secret written as key name is rejected fail-closed without leaking the secret.
	const runtimeSecret = "MY_RUNTIME_SECRET_KEY_VALUE"
	if err := os.WriteFile(path, []byte(runtimeSecret+"=ok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Collect(ws, path, [][]byte{[]byte(runtimeSecret)}); err == nil {
		t.Fatal("expected runtime secret in output key to be rejected")
	} else if strings.Contains(err.Error(), runtimeSecret) {
		t.Fatalf("Collect error leaked runtime secret: %v", err)
	}
	// Credential pattern written as key name is rejected even without extraSecrets.
	ghTokenKey := "ghp_" + strings.Repeat("9", 36)
	if err := os.WriteFile(path, []byte(ghTokenKey+"=ok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Collect(ws, path, nil); err == nil {
		t.Fatal("expected credential pattern in output key to be rejected")
	}
	// Invalid key characters (spaces, slashes, colons, non-ASCII) are rejected.
	for _, badLine := range []string{
		"bad key=v\n",
		"bad/key=v\n",
		"bad:key=v\n",
		"café=v\n",
	} {
		if err := os.WriteFile(path, []byte(badLine), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Collect(ws, path, nil); err == nil {
			t.Fatalf("expected invalid key line %q to be rejected", badLine)
		}
	}
}

func TestInjectEnvAndRejectNeedsExpr(t *testing.T) {
	base := []string{"EXISTING=1"}
	setVar := func(env []string, k, v string) []string { return append(env, k+"="+v) }

	got, err := InjectEnv(base, nil, nil, setVar)
	if err != nil || len(got) != 1 {
		t.Fatalf("nil resolved: (%v, %v)", got, err)
	}
	resolved := &domain.ResolvedJobOutputs{
		Env:   map[string]string{"Z_VAR": "z", "A_VAR": "a"},
		Needs: map[string]string{"build.url": "https://example.com"},
	}
	got, err = InjectEnv(base, resolved, func(k string) bool { return k == "FORBIDDEN" }, setVar)
	if err != nil || len(got) != 3 || got[1] != "A_VAR=a" || got[2] != "Z_VAR=z" {
		t.Fatalf("InjectEnv got (%v, %v)", got, err)
	}
	if _, err := InjectEnv(base, &domain.ResolvedJobOutputs{Env: map[string]string{"PATH": "/bad"}}, nil, setVar); err == nil {
		t.Fatal("expected invalid env rejection")
	}
	if _, err := InjectEnv(base, &domain.ResolvedJobOutputs{Env: map[string]string{"FORBIDDEN": "x"}}, func(k string) bool { return k == "FORBIDDEN" }, setVar); err == nil {
		t.Fatal("expected forbidden override rejection")
	}

	for _, badCmd := range []string{
		"curl ${{ needs.build.outputs.url }}",
		"echo ${{  needs.deploy.outputs.sha  }}",
		"echo ${{ needs.deploy.outputs.unclosed",
	} {
		err := RejectNeedsExpr(badCmd)
		if err == nil {
			t.Fatalf("expected RejectNeedsExpr to reject %q", badCmd)
		}
		if !strings.Contains(err.Error(), "env:") {
			t.Fatalf("expected migration guidance mentioning env:, got %v", err)
		}
	}
	for _, okCmd := range []string{
		`curl "$PREVIEW_URL"`,
		"echo hi",
		`echo "${{ not_needs }}"`,
	} {
		if err := RejectNeedsExpr(okCmd); err != nil {
			t.Fatalf("expected RejectNeedsExpr to allow %q, got %v", okCmd, err)
		}
	}
}
