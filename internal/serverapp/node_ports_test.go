package serverapp

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
	"github.com/redis/go-redis/v9"
)

const testLedgerKeyHex = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20"

type miniHandleRedis struct {
	mu   sync.Mutex
	hash map[string]map[string]string
}

func startMiniHandlePin(t *testing.T) redisstore.SlotClientProvider {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	srv := &miniHandleRedis{hash: map[string]map[string]string{}}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go srv.serveConn(conn)
		}
	}()
	client := redis.NewClient(&redis.Options{Addr: ln.Addr().String(), Protocol: 2})
	t.Cleanup(func() { _ = client.Close() })
	return redisstore.NewStandalonePin(client)
}

func (s *miniHandleRedis) serveConn(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimRight(line, "\r\n")
		if !strings.HasPrefix(line, "*") {
			return
		}
		n, err := strconv.Atoi(line[1:])
		if err != nil {
			return
		}
		args := make([]string, 0, n)
		for range n {
			head, err := r.ReadString('\n')
			if err != nil {
				return
			}
			sz, err := strconv.Atoi(strings.TrimPrefix(strings.TrimRight(head, "\r\n"), "$"))
			if err != nil {
				return
			}
			buf := make([]byte, sz+2)
			if _, err := io.ReadFull(r, buf); err != nil {
				return
			}
			args = append(args, string(buf[:sz]))
		}
		if len(args) == 0 {
			return
		}
		cmd := strings.ToUpper(args[0])
		switch cmd {
		case "HELLO":
			_, _ = io.WriteString(conn, "-ERR unknown command\r\n")
		case "CLIENT", "PING":
			_, _ = io.WriteString(conn, "+OK\r\n")
		case "SCRIPT":
			_, _ = io.WriteString(conn, "$40\r\n0000000000000000000000000000000000000000\r\n")
		case "EVALSHA":
			sha := args[1]
			key := args[3]
			s.mu.Lock()
			switch sha {
			case redisstore.ControlCredHandlePut.SHA:
				if s.hash[key] == nil {
					s.hash[key] = map[string]string{}
				}
				s.hash[key][args[4]] = args[5]
				s.mu.Unlock()
				_, _ = io.WriteString(conn, ":1\r\n")
			case redisstore.ControlCredHandleDel.SHA:
				removed := 0
				if h := s.hash[key]; h != nil {
					if _, ok := h[args[4]]; ok {
						delete(h, args[4])
						removed = 1
					}
				}
				s.mu.Unlock()
				_, _ = fmt.Fprintf(conn, ":%d\r\n", removed)
			default:
				s.mu.Unlock()
				_, _ = io.WriteString(conn, "-ERR unknown script\r\n")
			}
		case "HGET":
			s.mu.Lock()
			val, ok := s.hash[args[1]][args[2]]
			s.mu.Unlock()
			if !ok {
				_, _ = io.WriteString(conn, "$-1\r\n")
			} else {
				_, _ = fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(val), val)
			}
		case "HGETALL":
			s.mu.Lock()
			h := s.hash[args[1]]
			items := make([]string, 0, len(h)*2)
			for k, v := range h {
				items = append(items, k, v)
			}
			s.mu.Unlock()
			_, _ = fmt.Fprintf(conn, "*%d\r\n", len(items))
			for _, it := range items {
				_, _ = fmt.Fprintf(conn, "$%d\r\n%s\r\n", len(it), it)
			}
		default:
			_, _ = io.WriteString(conn, "+OK\r\n")
		}
	}
}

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
	pin := startMiniHandlePin(t)

	// Unconfigured env returns nil ports cleanly.
	b, p, closer, err := buildNodeBrokerAndPresigner(cfg, contract, pin, redisstore.Pin{})
	if err != nil || b != nil || p != nil || closer != nil {
		t.Fatalf("unconfigured got (%v,%v,%v,%v)", b, p, closer, err)
	}

	// Configured env builds both broker (with Vault backend + Redis ledger) and STS presigner.
	t.Setenv("CHEF_GITHUB_API_BASE_URL", githubSrv.URL)
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY", testLedgerKeyHex)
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

	broker, presigner, closer, err := buildNodeBrokerAndPresigner(cfg, contract, pin, redisstore.Pin{})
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
	if err != nil || issued.Token != "test_wired_token" || issued.HandleID == "" {
		t.Fatalf("IssueAttemptToken=%+v err=%v", issued, err)
	}
	reporter, ok := broker.(nodeapi.CredentialRevocationReporter)
	if !ok {
		t.Fatal("expected githubBrokerAdapter to implement CredentialRevocationReporter")
	}
	outcome, err := reporter.RevokeAttemptTokenWithOutcome(context.Background(), "att_01")
	if err != nil || outcome != nodeapi.RevocationRevoked {
		t.Fatalf("RevokeAttemptTokenWithOutcome=(%q,%v), want (revoked,nil)", outcome, err)
	}
	if err := broker.RevokeAttemptToken(context.Background(), "att_01"); err != nil {
		t.Fatalf("RevokeAttemptToken second call err=%v, want nil", err)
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
	if _, _, _, err := buildNodeBrokerAndPresigner(cfg, badContract, pin, redisstore.Pin{}); err == nil {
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
	pin := startMiniHandlePin(t)

	// CredentialMintTimeoutMS >= runningLeaseTTL must fail.
	cfg.Node.CredentialMintTimeoutMS = 5000
	t.Setenv("CHEF_GITHUB_API_BASE_URL", "http://127.0.0.1:9")
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY", testLedgerKeyHex)
	if _, _, _, err := buildNodeBrokerAndPresigner(cfg, contract, pin, redisstore.Pin{}); err == nil {
		t.Fatal("expected error when credential mint timeout >= running lease TTL")
	}

	// Missing Valkey handle store pin must fail closed.
	cfg.Node.CredentialMintTimeoutMS = 1000
	if _, _, _, err := buildNodeBrokerAndPresigner(cfg, contract, nil, redisstore.Pin{}); err == nil {
		t.Fatal("expected error when CHEF_GITHUB_API_BASE_URL is configured without Valkey handle store")
	}

	// Missing encryption key must fail closed.
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY", "")
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY_FILE", "")
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY_REF", "")
	if _, _, _, err := buildNodeBrokerAndPresigner(cfg, contract, pin, redisstore.Pin{}); err == nil {
		t.Fatal("expected error when CHEF_GITHUB_API_BASE_URL is configured without encryption key")
	}

	// Invalid encryption key (wrong length) must fail closed at startup.
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY", "not-a-32-byte-key")
	if _, _, _, err := buildNodeBrokerAndPresigner(cfg, contract, pin, redisstore.Pin{}); err == nil {
		t.Fatal("expected error when handle ledger encryption key is invalid")
	}

	// Key file path works via confined file backend.
	keyFile := filepath.Join(t.TempDir(), "ledger.key")
	if err := os.WriteFile(keyFile, []byte(testLedgerKeyHex+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY", "")
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY_FILE", keyFile)
	broker, _, closer, err := buildNodeBrokerAndPresigner(cfg, contract, pin, redisstore.Pin{})
	if err != nil || broker == nil || closer == nil {
		t.Fatalf("key file wiring got (%v,%v,%v)", broker, closer, err)
	}
	_ = closer.Close()
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY_FILE", "")

	// Invalid CHEF_CREDENTIAL_LEDGER_KEY_REF format must fail closed.
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY_REF", "missing-colon")
	if _, _, _, err := buildNodeBrokerAndPresigner(cfg, contract, pin, redisstore.Pin{}); err == nil {
		t.Fatal("expected error for malformed CHEF_CREDENTIAL_LEDGER_KEY_REF")
	}
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY_REF", "")

	// Vault configured without token must fail.
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY", testLedgerKeyHex)
	t.Setenv("CHEF_VAULT_ADDR", "http://127.0.0.1:8200")
	t.Setenv("CHEF_VAULT_TOKEN", "")
	t.Setenv("CHEF_VAULT_TOKEN_FILE", "")
	if _, _, _, err := buildNodeBrokerAndPresigner(cfg, contract, pin, redisstore.Pin{}); err == nil {
		t.Fatal("expected error when CHEF_VAULT_ADDR is set without token")
	}
	t.Setenv("CHEF_VAULT_ADDR", "")

	// StorageSTSTimeoutMS >= runningLeaseTTL must fail.
	t.Setenv("CHEF_GITHUB_API_BASE_URL", "")
	t.Setenv("CHEF_STORAGE_ENDPOINT", "http://127.0.0.1:9000")
	cfg.Node.StorageSTSTimeoutMS = 5000
	if _, _, _, err := buildNodeBrokerAndPresigner(cfg, contract, pin, redisstore.Pin{}); err == nil {
		t.Fatal("expected error when storage STS timeout >= running lease TTL")
	}

	// Storage configured without bucket/role/creds must fail.
	cfg.Node.StorageSTSTimeoutMS = 1000
	if _, _, _, err := buildNodeBrokerAndPresigner(cfg, contract, pin, redisstore.Pin{}); err == nil {
		t.Fatal("expected error when CHEF_STORAGE_ENDPOINT is set without bucket/role/creds")
	}
}

func TestBuildNodeCredentialBrokerClosesVaultOnError(t *testing.T) {
	cfg, err := loadControlPlaneFile("../../configs/control-plane.json")
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	contract := offlineContract{RunningLeaseTTLMS: 45000}
	pin := startMiniHandlePin(t)

	var connClosed sync.WaitGroup
	connClosed.Add(1)
	var sawClose sync.Once
	vaultSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{
				"data": map[string]any{
					"value": "not-a-valid-32-byte-key",
				},
			},
		})
	}))
	vaultSrv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			sawClose.Do(func() { connClosed.Done() })
		}
	}
	vaultSrv.Start()
	defer vaultSrv.Close()

	// 1. Fail during ValidateHandleKey after Vault request: Vault backend idle
	// connection must be closed via Resolver.Close().
	t.Setenv("CHEF_GITHUB_API_BASE_URL", "http://127.0.0.1:9")
	t.Setenv("CHEF_VAULT_ADDR", vaultSrv.URL)
	t.Setenv("CHEF_VAULT_TOKEN", "vault-tok")
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY", "")
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY_FILE", "")
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY_REF", "vault:secret/data/bad-ledger-key")

	if _, _, err := buildNodeCredentialBroker(cfg, contract, pin, redisstore.Pin{}); err == nil {
		t.Fatal("expected ValidateHandleKey error for invalid Vault ledger key")
	}

	done := make(chan struct{})
	go func() {
		connClosed.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("expected Vault HTTP connection to be closed on ValidateHandleKey failure")
	}

	// 2. Fail during resolveHandleLedgerKeyConfig and NewResolver with Vault set.
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY_REF", "malformed-no-colon")
	if _, _, err := buildNodeCredentialBroker(cfg, contract, pin, redisstore.Pin{}); err == nil {
		t.Fatal("expected error for malformed CHEF_CREDENTIAL_LEDGER_KEY_REF with Vault configured")
	}
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY_REF", "")
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY", testLedgerKeyHex)
	t.Setenv("CHEF_SECRET_FILE_ROOT", filepath.Join(t.TempDir(), "nonexistent-root"))
	if _, _, err := buildNodeCredentialBroker(cfg, contract, pin, redisstore.Pin{}); err == nil {
		t.Fatal("expected NewResolver error for nonexistent CHEF_SECRET_FILE_ROOT")
	}
}

func TestBuildTelemetryArtifactPresigner(t *testing.T) {
	cfg, err := loadControlPlaneFile("../../configs/control-plane.json")
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}

	// Unset CHEF_STORAGE_ENDPOINT returns (nil, nil) so telemetry plane returns 501.
	t.Setenv("CHEF_STORAGE_ENDPOINT", "")
	p, err := buildTelemetryArtifactPresigner(cfg)
	if err != nil || p != nil {
		t.Fatalf("unset endpoint=(%v,%v), want (nil,nil)", p, err)
	}

	var capturedPolicy string
	stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		capturedPolicy = r.FormValue("Policy")
		w.Header().Set("Content-Type", "text/xml")
		_, _ = fmt.Fprintf(w, `<AssumeRoleResponse><AssumeRoleResult><Credentials>
			<AccessKeyId>ASIAEXAMPLE</AccessKeyId>
			<SecretAccessKey>secret</SecretAccessKey>
			<SessionToken>token</SessionToken>
			<Expiration>%s</Expiration>
		</Credentials></AssumeRoleResult></AssumeRoleResponse>`, time.Now().UTC().Add(time.Hour).Format(time.RFC3339))
	}))
	defer stsSrv.Close()

	t.Setenv("CHEF_STORAGE_ENDPOINT", "https://s3.example.test")
	t.Setenv("CHEF_STORAGE_BUCKET", "chef-artifacts")
	t.Setenv("CHEF_STORAGE_REGION", "eu-central-1")
	t.Setenv("CHEF_STORAGE_STS_ENDPOINT", stsSrv.URL)
	t.Setenv("CHEF_STORAGE_STS_ROLE_ARN", "arn:aws:iam::123456789012:role/chef-storage")
	t.Setenv("CHEF_STORAGE_ACCESS_KEY_ID", "AKIAEXAMPLE")
	t.Setenv("CHEF_STORAGE_SECRET_ACCESS_KEY", "base-secret")
	t.Setenv("CHEF_STORAGE_USE_PATH_STYLE", "true")

	badCfg := cfg
	badCfg.Node.StorageSTSTimeoutMS = 0
	if _, err := buildTelemetryArtifactPresigner(badCfg); err == nil {
		t.Fatal("expected error for non-positive StorageSTSTimeoutMS")
	}
	badCfg = cfg
	badCfg.Node.StoragePresignTTLSec = 0
	if _, err := buildTelemetryArtifactPresigner(badCfg); err == nil {
		t.Fatal("expected error for non-positive StoragePresignTTLSec")
	}

	p, err = buildTelemetryArtifactPresigner(cfg)
	if err != nil || p == nil {
		t.Fatalf("buildTelemetryArtifactPresigner=(%v,%v), want non-nil", p, err)
	}
	dl, err := p.PresignArtifactDownload(context.Background(), telemetryapi.ArtifactDownloadRequest{
		AttemptID:    "att_1",
		JobID:        "job_1",
		TenantID:     "tenant-a",
		TrustTier:    "trusted",
		ArtifactPath: "reports/junit.xml",
	})
	if err != nil {
		t.Fatalf("PresignArtifactDownload err=%v", err)
	}
	if !strings.Contains(dl.URL, "/chef-artifacts/"+cfg.Node.StorageTrustedPrefix+"/tenant-a/reports/junit.xml") {
		t.Fatalf("unexpected presigned URL: %s", dl.URL)
	}
	if !strings.Contains(capturedPolicy, `"s3:GetObject"`) || strings.Contains(capturedPolicy, `"s3:PutObject"`) {
		t.Fatalf("telemetry STS policy must allow only s3:GetObject, got: %s", capturedPolicy)
	}

	// Verify node presigner adapter also populates internal StorageKey.
	nodeP, err := buildNodeArtifactPresigner(cfg, offlineContract{RunningLeaseTTLMS: 45000})
	if err != nil || nodeP == nil {
		t.Fatalf("buildNodeArtifactPresigner=(%v,%v)", nodeP, err)
	}
	putRes, err := nodeP.PresignArtifact(context.Background(), nodeapi.ArtifactPresignRequest{
		AttemptID:    "att_1",
		JobID:        "job_1",
		TenantID:     "tenant-a",
		TrustTier:    "trusted",
		ArtifactPath: "reports/junit.xml",
		Method:       http.MethodPut,
	})
	if err != nil {
		t.Fatalf("node PresignArtifact err=%v", err)
	}
	wantKey := cfg.Node.StorageTrustedPrefix + "/tenant-a/reports/junit.xml"
	if putRes.StorageKey != wantKey {
		t.Fatalf("StorageKey=%q, want %q", putRes.StorageKey, wantKey)
	}
}

func TestBuildNodeBrokerAndPresignerReturnsErrorWhenBrokerDisabledAndPresignerInvalid(t *testing.T) {
	cfg, err := loadControlPlaneFile("../../configs/control-plane.json")
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	for _, k := range []string{
		"CHEF_GITHUB_API_BASE_URL",
		"CHEF_SECRET_FILE_ROOT",
		"CHEF_VAULT_ADDR",
		"CHEF_KMS_ENVELOPE_MASTER_KEY",
		"CHEF_CREDENTIAL_LEDGER_KEY",
		"CHEF_CREDENTIAL_LEDGER_KEY_FILE",
		"CHEF_CREDENTIAL_LEDGER_KEY_REF",
	} {
		t.Setenv(k, "")
	}
	t.Setenv("CHEF_STORAGE_ENDPOINT", "http://127.0.0.1:9000")
	cfg.Node.StorageSTSTimeoutMS = 5000
	contract := offlineContract{RunningLeaseTTLMS: 5000}

	broker, presigner, resolver, err := buildNodeBrokerAndPresigner(cfg, contract, nil, redisstore.Pin{})
	if err == nil {
		t.Fatal("expected storage presigner configuration error when broker is disabled")
	}
	if broker != nil || presigner != nil || resolver != nil {
		t.Fatalf("expected nil outputs on error, got (%v, %v, %v)", broker, presigner, resolver)
	}
}
