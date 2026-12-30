package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
)

func TestRunnerHelpDocumentsDPoPKeyFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"--help"}, strings.NewReader(""), &stdout, &stderr)
	if code != 0 {
		t.Fatalf("run(--help) = %d, want 0", code)
	}
	help := stderr.String()
	if !strings.Contains(help, "--oauth-dpop-key-file") {
		t.Fatalf("chef-runner --help missing --oauth-dpop-key-file:\n%s", help)
	}
	if !strings.Contains(help, "CHEF_AUTH_DPOP_KEY_FILE") {
		t.Fatalf("chef-runner --help missing CHEF_AUTH_DPOP_KEY_FILE:\n%s", help)
	}
}

func TestRunnerDPoPKeyFlagWiresToTokenSource(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatalf("marshal pkcs8: %v", err)
	}
	dir := t.TempDir()
	dpopPath := filepath.Join(dir, "dpop.pem")
	if err := os.WriteFile(dpopPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatalf("write dpop pem: %v", err)
	}
	secretPath := filepath.Join(dir, "secret.txt")
	if err := os.WriteFile(secretPath, []byte("runner-secret"), 0o600); err != nil {
		t.Fatalf("write secret: %v", err)
	}

	var stderr bytes.Buffer
	fs, flags := newRunnerFlagSet(&stderr)
	err = fs.Parse([]string{
		"--oauth-token-url", "https://auth.example.test/oauth/token",
		"--oauth-client-id", "runner-1",
		"--oauth-client-secret-file", secretPath,
		"--oauth-dpop-key-file", dpopPath,
	})
	if err != nil {
		t.Fatalf("parse flags: %v", err)
	}
	oauthIn := flags.oauthInput()
	if oauthIn.dpopKeyFile != dpopPath {
		t.Fatalf("oauthInput().dpopKeyFile = %q, want %q", oauthIn.dpopKeyFile, dpopPath)
	}

	ts, err := buildRunnerTokenSource(attemptCLIInput{oauth: oauthIn})
	if err != nil {
		t.Fatalf("buildRunnerTokenSource: %v", err)
	}
	oauthTS, ok := ts.(*auth.OAuthTokenSource)
	if !ok {
		t.Fatalf("expected *auth.OAuthTokenSource, got %T", ts)
	}
	if _, err := oauthTS.DPoPThumbprint(); err != nil {
		t.Fatalf("expected DPoP key configured on runner token source: %v", err)
	}

	enrollTS, err := buildEnrollTokenSource(enrollCLIInput{oauth: oauthIn})
	if err != nil {
		t.Fatalf("buildEnrollTokenSource: %v", err)
	}
	enrollOAuthTS, ok := enrollTS.(*auth.OAuthTokenSource)
	if !ok {
		t.Fatalf("expected *auth.OAuthTokenSource, got %T", enrollTS)
	}
	if _, err := enrollOAuthTS.DPoPThumbprint(); err != nil {
		t.Fatalf("expected DPoP key configured on enroll token source: %v", err)
	}
}
