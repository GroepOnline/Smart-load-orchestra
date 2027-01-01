package runnerapp

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunnerHelpListsDPoPKeyFlagUnderControlPlane(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"--help"}, strings.NewReader(""), &stdout, &stderr)
	if code != 0 {
		t.Fatalf("run(--help) = %d; want 0", code)
	}
	help := stderr.String()
	ctrlIdx := strings.Index(help, "Control plane and authentication:")
	timersIdx := strings.Index(help, "Timers policy (Class-C):")
	flagIdx := strings.Index(help, "--oauth-dpop-key-file")
	if ctrlIdx < 0 || timersIdx < 0 || flagIdx < 0 {
		t.Fatalf("missing expected help sections or --oauth-dpop-key-file in:\n%s", help)
	}
	if ctrlIdx >= flagIdx || flagIdx >= timersIdx {
		t.Fatalf("--oauth-dpop-key-file must appear under Control plane and authentication")
	}
	if !strings.Contains(help, "CHEF_AUTH_DPOP_KEY_FILE") {
		t.Fatalf("expected CHEF_AUTH_DPOP_KEY_FILE in help output")
	}
}

func TestRunnerDPoPFlagWiresTokenSource(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "dpop.pem")
	if err := os.WriteFile(keyPath, pemBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	fs, flags := newRunnerFlagSet(&bytes.Buffer{})
	if err := fs.Parse([]string{
		"--oauth-token-url", "https://auth.example.internal/oauth/token",
		"--oauth-client-id", "runner-1",
		"--oauth-private-key-file", keyPath,
		"--oauth-dpop-key-file", keyPath,
	}); err != nil {
		t.Fatalf("Parse: %v", err)
	}
	in := flags.oauthInput()
	if in.dpopKeyFile != keyPath {
		t.Fatalf("dpopKeyFile = %q; want %q", in.dpopKeyFile, keyPath)
	}
	ts, err := buildRunnerTokenSource(attemptCLIInput{oauth: in})
	if err != nil {
		t.Fatalf("buildRunnerTokenSource: %v", err)
	}
	if ts == nil {
		t.Fatal("expected non-nil token source")
	}
	enrollTS, err := buildEnrollTokenSource(enrollCLIInput{oauth: in})
	if err != nil {
		t.Fatalf("buildEnrollTokenSource: %v", err)
	}
	if enrollTS == nil {
		t.Fatal("expected non-nil enroll token source")
	}
}
