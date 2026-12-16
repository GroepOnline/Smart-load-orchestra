package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
)

func TestBuildNodeBrokerAndPresignerWiring(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := string(pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	}))

	githubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/55/access_tokens":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      "test_wired_token",
				"expires_at": time.Now().UTC().Add(time.Hour).Format(time.RFC3339),
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/installation/token":
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer githubSrv.Close()

	vaultSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"data": map[string]any{
					"app_id":          "100",
					"installation_id": "55",
					"private_key_pem": keyPEM,
				},
			},
		})
	}))
	defer vaultSrv.Close()

	stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/xml")
		_, _ = io.WriteString(w, `<AssumeRoleResponse xmlns="https://sts.local/doc/2011-06-15/">
  <AssumeRoleResult>
    <Credentials>
      <AccessKeyId>ASIATEST</AccessKeyId>
      <SecretAccessKey>secret</SecretAccessKey>
      <SessionToken>sts-tok</SessionToken>
      <Expiration>`+time.Now().UTC().Add(15*time.Minute).Format(time.RFC3339)+`</Expiration>
    </Credentials>
  </AssumeRoleResult>
</AssumeRoleResponse>`)
	}))
	defer stsSrv.Close()

	cfg, err := loadControlPlaneFile("../../configs/control-plane.json")
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	contract := offlineContract{RunningLeaseTTLMS: 45000}

	// Unconfigured env returns nil ports cleanly.
	b, p, closer, err := buildNodeBrokerAndPresigner(cfg, contract)
	if err != nil || b != nil || p != nil || closer != nil {
		t.Fatalf("unconfigured got (%v,%v,%v,%v)", b, p, closer, err)
	}

	// Configured env builds both broker (with Vault backend) and STS presigner.
	t.Setenv("CHEF_GITHUB_API_BASE_URL", githubSrv.URL)
	t.Setenv("CHEF_VAULT_ADDR", vaultSrv.URL)
	t.Setenv("CHEF_VAULT_TOKEN", "vault-tok")
	t.Setenv("CHEF_STORAGE_ENDPOINT", "https://s3.local:9000")
	t.Setenv("CHEF_STORAGE_BUCKET", "artifacts")
	t.Setenv("CHEF_STORAGE_REGION", "eu-west-1")
	t.Setenv("CHEF_STORAGE_STS_ENDPOINT", stsSrv.URL)
	t.Setenv("CHEF_STORAGE_STS_ROLE_ARN", "arn:aws:iam::123456789012:role/presigner")
	t.Setenv("CHEF_STORAGE_ACCESS_KEY_ID", "AKIABASE")
	t.Setenv("CHEF_STORAGE_SECRET_ACCESS_KEY", "base-secret")
	t.Setenv("CHEF_STORAGE_USE_PATH_STYLE", "true")

	broker, presigner, closer, err := buildNodeBrokerAndPresigner(cfg, contract)
	if err != nil {
		t.Fatalf("buildNodeBrokerAndPresigner: %v", err)
	}
	defer func() { _ = closer.Close() }()

	issued, err := broker.IssueAttemptToken(context.Background(), nodeapi.CredentialRequest{
		AttemptID:  "att_01",
		Repository: "GroepOnline/private-repo",
		SecretRef: domain.SecretRef{
			Envelope:        domain.Envelope{ID: "sec_01"},
			Provider:        domain.SecretVault,
			ExternalURI:     "secret/data/gh",
			AllowedBindings: []string{"attempt_git"},
		},
		LeaseTTL: 30 * time.Second,
	})
	if err != nil || issued.Token != "test_wired_token" {
		t.Fatalf("IssueAttemptToken=%+v err=%v", issued, err)
	}
	if err := broker.RevokeAttemptToken(context.Background(), "att_01"); err != nil {
		t.Fatalf("RevokeAttemptToken: %v", err)
	}

	urlRes, err := presigner.PresignArtifact(context.Background(), nodeapi.ArtifactPresignRequest{
		AttemptID:    "att_01",
		JobID:        "job_01",
		TenantID:     "tenant-a",
		TrustTier:    "untrusted",
		ArtifactPath: "out/report.json",
		Method:       http.MethodPut,
	})
	if err != nil || !strings.Contains(urlRes.URL, "X-Amz-Security-Token=sts-tok") {
		t.Fatalf("PresignArtifact=%+v err=%v", urlRes, err)
	}

	// Timeout >= running_lease_ttl_ms must fail closed.
	badContract := offlineContract{RunningLeaseTTLMS: 1000}
	if _, _, _, err := buildNodeBrokerAndPresigner(cfg, badContract); err == nil {
		t.Fatal("expected error when credential_mint_timeout_ms >= running_lease_ttl_ms")
	}
}

func TestReadVaultTokenFromEnv(t *testing.T) {
	t.Setenv("CHEF_VAULT_TOKEN_FILE", "")
	t.Setenv("CHEF_VAULT_TOKEN", "")
	if _, err := readVaultTokenFromEnv(); err == nil {
		t.Fatal("expected error when neither vault token env is set")
	}

	t.Setenv("CHEF_VAULT_TOKEN", "vault-inline-tok")
	tok, err := readVaultTokenFromEnv()
	if err != nil || tok != "vault-inline-tok" {
		t.Fatalf("readVaultTokenFromEnv=%q err=%v, want vault-inline-tok", tok, err)
	}

	tokenPath := filepath.Join(t.TempDir(), "vault-token")
	if err := os.WriteFile(tokenPath, []byte("vault-file-tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CHEF_VAULT_TOKEN", "")
	t.Setenv("CHEF_VAULT_TOKEN_FILE", tokenPath)
	tok, err = readVaultTokenFromEnv()
	if err != nil || tok != "vault-file-tok" {
		t.Fatalf("readVaultTokenFromEnv file=%q err=%v, want vault-file-tok", tok, err)
	}

	emptyPath := filepath.Join(t.TempDir(), "empty-vault-token")
	if err := os.WriteFile(emptyPath, []byte("  \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CHEF_VAULT_TOKEN_FILE", emptyPath)
	if _, err := readVaultTokenFromEnv(); err == nil {
		t.Fatal("expected error for empty vault token file")
	}

	t.Setenv("CHEF_VAULT_TOKEN_FILE", filepath.Join(t.TempDir(), "missing"))
	if _, err := readVaultTokenFromEnv(); err == nil {
		t.Fatal("expected error for missing vault token file")
	}
}

func TestBuildNodeBrokerAndPresignerValidationErrors(t *testing.T) {
	cfg, err := loadControlPlaneFile("../../configs/control-plane.json")
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	contract := offlineContract{RunningLeaseTTLMS: 4000}

	// CredentialMintTimeoutMS >= runningLeaseTTL must fail.
	cfg.Node.CredentialMintTimeoutMS = 5000
	t.Setenv("CHEF_GITHUB_API_BASE_URL", "http://127.0.0.1:9")
	if _, _, _, err := buildNodeBrokerAndPresigner(cfg, contract); err == nil {
		t.Fatal("expected error when credential mint timeout >= running lease TTL")
	}

	// Vault configured without token must fail.
	cfg.Node.CredentialMintTimeoutMS = 1000
	t.Setenv("CHEF_VAULT_ADDR", "http://127.0.0.1:8200")
	t.Setenv("CHEF_VAULT_TOKEN", "")
	t.Setenv("CHEF_VAULT_TOKEN_FILE", "")
	if _, _, _, err := buildNodeBrokerAndPresigner(cfg, contract); err == nil {
		t.Fatal("expected error when CHEF_VAULT_ADDR is set without token")
	}
	t.Setenv("CHEF_VAULT_ADDR", "")

	// StorageSTSTimeoutMS >= runningLeaseTTL must fail.
	t.Setenv("CHEF_GITHUB_API_BASE_URL", "")
	t.Setenv("CHEF_STORAGE_ENDPOINT", "http://127.0.0.1:9000")
	cfg.Node.StorageSTSTimeoutMS = 5000
	if _, _, _, err := buildNodeBrokerAndPresigner(cfg, contract); err == nil {
		t.Fatal("expected error when storage STS timeout >= running lease TTL")
	}

	// Storage configured without bucket/role/creds must fail.
	cfg.Node.StorageSTSTimeoutMS = 1000
	if _, _, _, err := buildNodeBrokerAndPresigner(cfg, contract); err == nil {
		t.Fatal("expected error when CHEF_STORAGE_ENDPOINT is set without bucket/role/creds")
	}
}
