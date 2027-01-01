package serverapp

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/nodeapi"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redistest"
	"github.com/redis/go-redis/v9"
)

func sealTestKMSEnvelope(t *testing.T, kek []byte, keyID string, plaintext []byte) string {
	t.Helper()
	dek := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, dek); err != nil {
		t.Fatalf("read dek: %v", err)
	}
	kekBlock, err := aes.NewCipher(kek)
	if err != nil {
		t.Fatalf("kek cipher: %v", err)
	}
	kekGCM, err := cipher.NewGCM(kekBlock)
	if err != nil {
		t.Fatalf("kek gcm: %v", err)
	}
	kekNonce := make([]byte, kekGCM.NonceSize())
	if _, err := io.ReadFull(rand.Reader, kekNonce); err != nil {
		t.Fatalf("kek nonce: %v", err)
	}
	wrappedDEK := append(kekNonce, kekGCM.Seal(nil, kekNonce, dek, []byte(keyID))...)

	dekBlock, err := aes.NewCipher(dek)
	if err != nil {
		t.Fatalf("dek cipher: %v", err)
	}
	dekGCM, err := cipher.NewGCM(dekBlock)
	if err != nil {
		t.Fatalf("dek gcm: %v", err)
	}
	dekNonce := make([]byte, dekGCM.NonceSize())
	if _, err := io.ReadFull(rand.Reader, dekNonce); err != nil {
		t.Fatalf("dek nonce: %v", err)
	}
	ct := dekGCM.Seal(nil, dekNonce, plaintext, []byte(keyID))

	raw, err := json.Marshal(auth.KMSEnvelopePayload{
		KeyID:      keyID,
		WrappedDEK: base64.StdEncoding.EncodeToString(wrappedDEK),
		Nonce:      base64.StdEncoding.EncodeToString(dekNonce),
		Ciphertext: base64.StdEncoding.EncodeToString(ct),
	})
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return string(raw)
}

func startFakeValkeyPin(t *testing.T) (*redistest.Server, redisstore.SlotClientProvider) {
	t.Helper()
	specs := make([]redistest.ScriptSpec, 0, len(redisstore.Scripts)+len(redisstore.ControlScripts))
	for _, s := range redisstore.Scripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	for _, s := range redisstore.ControlScripts {
		specs = append(specs, redistest.ScriptSpec{Name: s.Name, SHA: s.SHA})
	}
	fake := redistest.NewServer(t, specs...)
	client := redis.NewClient(&redis.Options{Addr: fake.Addr, Protocol: 2})
	t.Cleanup(func() { _ = client.Close() })
	return fake, redisstore.NewStandalonePin(client)
}

func saveTestEntity(ctx context.Context, t *testing.T, deps nodeapi.Dependencies, kind domain.EntityKind, entity any) {
	t.Helper()
	raw, err := json.Marshal(entity)
	if err != nil {
		t.Fatalf("marshal %s: %v", kind, err)
	}
	if err := deps.Entities.Create(ctx, kind, raw); err != nil {
		t.Fatalf("create %s: %v", kind, err)
	}
}

func seedTrustedRuntimeSecretAttempt(
	ctx context.Context,
	t *testing.T,
	deps nodeapi.Dependencies,
	svc *nodeapi.Service,
	secretRef domain.SecretRef,
) (string, string, int64) {
	t.Helper()
	now := time.Now().UTC()
	poolID := domain.DeterministicEntityID(domain.KindPool, "runtime-secret-test")
	sysID := domain.DeterministicEntityID(domain.KindSystem, "runtime-secret-test")
	srcID := domain.DeterministicEntityID(domain.KindSource, "runtime-secret-test")
	jobID := domain.DeterministicEntityID(domain.KindJob, "runtime-secret-test")
	attID := domain.DeterministicEntityID(domain.KindAttempt, "runtime-secret-test")
	profileID := domain.DeterministicEntityID(domain.KindExecutionProfile, "runtime-secret-test")
	adpID := domain.DeterministicEntityID(domain.KindAdapterType, "runtime-secret-test")

	secretRef.SchemaVersion = domain.SchemaV1
	secretRef.Revision = 1
	secretRef.CreatedAt = now
	secretRef.UpdatedAt = now
	secretRef.RotationVersion = 1

	sys := domain.System{
		ID: sysID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		AdapterTypeID: adpID, PoolID: poolID, Tier: 1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"linux"}, Labels: []string{"amd64"}, TrustPolicy: "trusted",
		MaxConcurrency: 2, Status: domain.SystemOnline,
	}
	saveTestEntity(ctx, t, deps, domain.KindSystem, sys)
	if err := deps.Entities.(*redisstore.EntityStore).SyncPoolSystem(ctx, sys, 1); err != nil {
		t.Fatalf("sync pool system: %v", err)
	}
	saveTestEntity(ctx, t, deps, domain.KindSecretRef, secretRef)
	saveTestEntity(ctx, t, deps, domain.KindSource, domain.Source{
		ID: srcID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TrustTier: "trusted", SecretRef: secretRef.ID, CronPriorityCap: 1, LabelMapping: map[string]string{},
	})
	saveTestEntity(ctx, t, deps, domain.KindExecutionProfile, domain.ExecutionProfile{
		ID: profileID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		PreferredIsolationOrder: []string{"moby-rootless"}, SpecsByIsolation: map[string]map[string]any{"moby-rootless": {}},
		DefaultResources: domain.Resources{CPUMillis: 100, MemoryBytes: 1024}, TimeoutSec: 60,
		CachePolicy: "none", AllowedSecretRefs: []string{secretRef.ID},
	})
	saveTestEntity(ctx, t, deps, domain.KindJob, domain.Job{
		ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TenantID: "ten_1", PoolID: poolID, SourceID: srcID, ProfileID: profileID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: "job-" + jobID, State: domain.JobRunning,
		Impact: &domain.JobImpact{
			Repo: "GroepOnline/app", HeadSHA: strings.Repeat("a", 40), TreeSHA: strings.Repeat("b", 40),
			Command: "echo ok", Platform: "linux/amd64",
			SourceEvent: &domain.ImpactSourceEvent{
				EventType: "push", Ref: "refs/heads/main",
				Capabilities: &domain.ImpactWorkflowCapabilities{
					SecretReferences: []string{secretRef.ID},
				},
			},
		},
	})
	if _, err := deps.Store.OfferAttempt(ctx, redisstore.OfferAttemptInput{
		PoolID: poolID, SystemID: sysID, AttemptID: attID, JobID: jobID,
		HandoffMode: domain.HandoffJITEphemeral, Isolation: "moby-rootless", EstimatedUnits: 1,
		Resources: domain.Resources{CPUMillis: 100, MemoryBytes: 100}, AcceptTTL: 30 * time.Second,
	}, redisstore.Pin{}); err != nil {
		t.Fatalf("offer attempt: %v", err)
	}
	rawClaim, _ := json.Marshal(map[string]any{"attempt_id": attID})
	att, _, _, err := svc.ClaimLease(ctx, sysID, "claim-"+attID, rawClaim, attID)
	if err != nil {
		t.Fatalf("claim lease: %v", err)
	}
	return sysID, attID, att.FenceToken
}

func newTestNodeService(t *testing.T, cfg controlPlaneFile, contract offlineContract, deps nodeapi.Dependencies) *nodeapi.Service {
	t.Helper()
	svc, err := nodeapi.NewService(nodeapi.Config{
		AcceptLeaseTTL:          time.Duration(contract.AcceptTTLMS) * time.Millisecond,
		RunningLeaseTTL:         time.Duration(contract.RunningLeaseTTLMS) * time.Millisecond,
		IdempotencyTTL:          time.Duration(cfg.IdempotencyDoneTTLMS) * time.Millisecond,
		IdempotencyTenant:       "node",
		TicketTTL:               time.Duration(cfg.NodeWSTicketTTLMS) * time.Millisecond,
		TicketTenant:            cfg.NodeWSTicketTenant,
		ChannelPollInterval:     time.Duration(contract.HeartbeatIntervalMS) * time.Millisecond,
		SettlementRetryInterval: 5 * time.Second,
		SettlementScanPageSize:  cfg.DefaultPageLimit,
		ChannelPageLimit:        cfg.DefaultPageLimit,
		ReaperBatchSize:         cfg.NodeReaperBatchSize,
		MaxBodyBytes:            cfg.WAF.MaxBodyBytes,
		MaxLogMessages:          cfg.Node.LogBatchMaxMessages,
		MaxLogMessageBytes:      cfg.Node.LogMessageMaxBytes,
		MaxStoredLogLines:       cfg.Node.LogMaxStoredLines,
		LogRetentionTTL:         time.Duration(cfg.Node.LogRetentionTTLMS) * time.Millisecond,
		EventShardCount:         cfg.EventShardCount,
	}, deps)
	if err != nil {
		t.Fatalf("nodeapi.NewService: %v", err)
	}
	return svc
}

func clearBrokerEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"CHEF_GITHUB_API_BASE_URL",
		"CHEF_SECRET_FILE_ROOT",
		"CHEF_VAULT_ADDR",
		"CHEF_VAULT_TOKEN",
		"CHEF_VAULT_TOKEN_FILE",
		"CHEF_KMS_ENVELOPE_MASTER_KEY",
		"CHEF_KMS_ENVELOPE_KEY_ID",
		"CHEF_CREDENTIAL_LEDGER_KEY",
		"CHEF_CREDENTIAL_LEDGER_KEY_FILE",
		"CHEF_CREDENTIAL_LEDGER_KEY_REF",
		"CHEF_STORAGE_ENDPOINT",
	} {
		t.Setenv(k, "")
	}
}

func TestBuildNodePlaneDependenciesDecoupledRuntimeSecrets(t *testing.T) {
	cfg, err := loadControlPlaneFile("../../configs/control-plane.json")
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	contract := offlineContract{
		HeartbeatIntervalMS: 5000,
		AcceptTTLMS:         15000,
		RunningLeaseTTLMS:   45000,
		FailoverBudgetMS:    10000,
	}

	t.Run("file backend without GitHub App URL", func(t *testing.T) {
		clearBrokerEnv(t)
		secretRoot := t.TempDir()
		if err := os.WriteFile(filepath.Join(secretRoot, "api.token"), []byte("file-secret-value\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("CHEF_SECRET_FILE_ROOT", secretRoot)
		t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY", testLedgerKeyHex)

		_, pin := startFakeValkeyPin(t)
		deps, closer, err := buildNodePlaneDependencies(cfg, contract, pin, redisstore.Pin{}, systemClock{})
		if err != nil {
			t.Fatalf("buildNodePlaneDependencies: %v", err)
		}
		if closer == nil {
			t.Fatal("expected non-nil closer for decoupled runtime secret resolver")
		}
		defer func() { _ = closer.Close() }()
		if deps.Credentials != nil {
			t.Fatal("expected deps.Credentials to remain nil when CHEF_GITHUB_API_BASE_URL is unset")
		}
		if deps.RuntimeSecrets == nil {
			t.Fatal("expected deps.RuntimeSecrets to be populated without CHEF_GITHUB_API_BASE_URL")
		}

		ctx := context.Background()
		secRef := domain.SecretRef{
			ID:              "sec_file_1",
			Provider:        domain.SecretFile,
			ExternalURI:     "api.token",
			AllowedBindings: []string{cfg.Node.CredentialSecretBinding},
		}
		svc := newTestNodeService(t, cfg, contract, deps)
		sysID, attID, fence := seedTrustedRuntimeSecretAttempt(ctx, t, deps, svc, secRef)
		req := &nodeapi.CredentialsRequest{SecretRefs: []string{secRef.ID}, Delivery: "file"}
		rawBody, _ := json.Marshal(req)
		cred, status, _, err := svc.IssueAttemptCredentialsWithRequest(ctx, sysID, attID, fence, "idem-file-1", rawBody, req)
		if err != nil {
			t.Fatalf("IssueAttemptCredentialsWithRequest err=%v status=%d", err, status)
		}
		if len(cred.RuntimeSecrets) != 1 || cred.RuntimeSecrets[0].Value != "file-secret-value" {
			t.Fatalf("unexpected minted runtime secrets: %+v", cred.RuntimeSecrets)
		}
	})

	t.Run("vault backend without GitHub App URL", func(t *testing.T) {
		clearBrokerEnv(t)
		vaultSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Vault-Token") != "vault-test-tok" {
				http.Error(w, "unauthorized", http.StatusForbidden)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"data": map[string]any{
						"value": "vault-minted-secret",
					},
				},
			})
		}))
		defer vaultSrv.Close()

		t.Setenv("CHEF_VAULT_ADDR", vaultSrv.URL)
		t.Setenv("CHEF_VAULT_TOKEN", "vault-test-tok")
		t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY", testLedgerKeyHex)

		_, pin := startFakeValkeyPin(t)
		deps, closer, err := buildNodePlaneDependencies(cfg, contract, pin, redisstore.Pin{}, systemClock{})
		if err != nil {
			t.Fatalf("buildNodePlaneDependencies: %v", err)
		}
		if closer == nil {
			t.Fatal("expected non-nil closer for Vault runtime secret resolver")
		}
		defer func() { _ = closer.Close() }()
		if deps.Credentials != nil {
			t.Fatal("expected deps.Credentials to remain nil when CHEF_GITHUB_API_BASE_URL is unset")
		}
		if deps.RuntimeSecrets == nil {
			t.Fatal("expected deps.RuntimeSecrets to be populated for Vault backend")
		}

		ctx := context.Background()
		secRef := domain.SecretRef{
			ID:              "sec_vault_1",
			Provider:        domain.SecretVault,
			ExternalURI:     "secret/data/deploy",
			AllowedBindings: []string{cfg.Node.CredentialSecretBinding},
		}
		svc := newTestNodeService(t, cfg, contract, deps)
		sysID, attID, fence := seedTrustedRuntimeSecretAttempt(ctx, t, deps, svc, secRef)
		req := &nodeapi.CredentialsRequest{SecretRefs: []string{secRef.ID}, Delivery: "file"}
		rawBody, _ := json.Marshal(req)
		cred, status, _, err := svc.IssueAttemptCredentialsWithRequest(ctx, sysID, attID, fence, "idem-vault-1", rawBody, req)
		if err != nil {
			t.Fatalf("IssueAttemptCredentialsWithRequest err=%v status=%d", err, status)
		}
		if len(cred.RuntimeSecrets) != 1 || cred.RuntimeSecrets[0].Value != "vault-minted-secret" {
			t.Fatalf("unexpected minted Vault secret: %+v", cred.RuntimeSecrets)
		}
	})

	t.Run("kms envelope backend without GitHub App URL", func(t *testing.T) {
		clearBrokerEnv(t)
		kek := make([]byte, 32)
		if _, err := io.ReadFull(rand.Reader, kek); err != nil {
			t.Fatal(err)
		}
		envelopeJSON := sealTestKMSEnvelope(t, kek, "kms-key-1", []byte("kms-minted-secret"))
		t.Setenv("CHEF_KMS_ENVELOPE_MASTER_KEY", base64.StdEncoding.EncodeToString(kek))
		t.Setenv("CHEF_KMS_ENVELOPE_KEY_ID", "kms-key-1")
		t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY", testLedgerKeyHex)
		t.Setenv("TEST_KMS_DEPLOY_SECRET", envelopeJSON)

		_, pin := startFakeValkeyPin(t)
		deps, closer, err := buildNodePlaneDependencies(cfg, contract, pin, redisstore.Pin{}, systemClock{})
		if err != nil {
			t.Fatalf("buildNodePlaneDependencies: %v", err)
		}
		if closer == nil {
			t.Fatal("expected non-nil closer for KMS runtime secret resolver")
		}
		defer func() { _ = closer.Close() }()
		if deps.Credentials != nil {
			t.Fatal("expected deps.Credentials to remain nil when CHEF_GITHUB_API_BASE_URL is unset")
		}
		if deps.RuntimeSecrets == nil {
			t.Fatal("expected deps.RuntimeSecrets to be populated for KMS backend")
		}

		ctx := context.Background()
		secRef := domain.SecretRef{
			ID:              "sec_kms_1",
			Provider:        domain.SecretKMSEnvelope,
			ExternalURI:     "TEST_KMS_DEPLOY_SECRET",
			AllowedBindings: []string{cfg.Node.CredentialSecretBinding},
		}
		svc := newTestNodeService(t, cfg, contract, deps)
		sysID, attID, fence := seedTrustedRuntimeSecretAttempt(ctx, t, deps, svc, secRef)
		req := &nodeapi.CredentialsRequest{SecretRefs: []string{secRef.ID}, Delivery: "env"}
		rawBody, _ := json.Marshal(req)
		cred, status, _, err := svc.IssueAttemptCredentialsWithRequest(ctx, sysID, attID, fence, "idem-kms-1", rawBody, req)
		if err != nil {
			t.Fatalf("IssueAttemptCredentialsWithRequest err=%v status=%d", err, status)
		}
		if len(cred.RuntimeSecrets) != 1 || cred.RuntimeSecrets[0].Value != "kms-minted-secret" {
			t.Fatalf("unexpected minted KMS secret: %+v", cred.RuntimeSecrets)
		}
	})
}

func TestBuildNodeCredentialBrokerFailClosedForRuntimeSecrets(t *testing.T) {
	cfg, err := loadControlPlaneFile("../../configs/control-plane.json")
	if err != nil {
		t.Fatalf("loadControlPlaneFile: %v", err)
	}
	contract := offlineContract{RunningLeaseTTLMS: 45000}
	pin := startMiniHandlePin(t)

	// No GitHub App URL and no runtime secret config returns (nil, nil, nil).
	clearBrokerEnv(t)
	var rt nodeapi.RuntimeSecretBroker
	dyn, resolver, err := buildNodeCredentialBroker(cfg, contract, pin, redisstore.Pin{}, &rt)
	if err != nil || dyn != nil || resolver != nil || rt != nil {
		t.Fatalf("expected all-nil when unconfigured, got dyn=%v resolver=%v rt=%v err=%v", dyn, resolver, rt, err)
	}

	// Runtime secret backend without ledger key fails closed with updated error message.
	t.Setenv("CHEF_SECRET_FILE_ROOT", t.TempDir())
	if _, _, err := buildNodeCredentialBroker(cfg, contract, pin, redisstore.Pin{}, &rt); err == nil {
		t.Fatal("expected fail-closed error when CHEF_SECRET_FILE_ROOT is set without ledger key")
	} else if strings.Contains(err.Error(), "CHEF_GITHUB_API_BASE_URL") {
		t.Fatalf("error message should reflect credential brokering, not only CHEF_GITHUB_API_BASE_URL: %v", err)
	}

	// Runtime secret backend without Valkey handle store fails closed.
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY", testLedgerKeyHex)
	if _, _, err := buildNodeCredentialBroker(cfg, contract, nil, redisstore.Pin{}, &rt); err == nil {
		t.Fatal("expected fail-closed error when runtime secret backend is set without Valkey handle store")
	}

	// Invalid ledger key from Vault without CHEF_GITHUB_API_BASE_URL fails closed and closes Vault connection.
	clearBrokerEnv(t)
	var connClosed sync.WaitGroup
	var sawClose sync.Once
	connClosed.Add(1)
	vaultSrv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": map[string]any{"data": map[string]any{"value": "bad-key"}},
		})
	}))
	vaultSrv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			sawClose.Do(func() { connClosed.Done() })
		}
	}
	vaultSrv.Start()
	defer vaultSrv.Close()

	t.Setenv("CHEF_VAULT_ADDR", vaultSrv.URL)
	t.Setenv("CHEF_VAULT_TOKEN", "vault-tok")
	t.Setenv("CHEF_CREDENTIAL_LEDGER_KEY_REF", "vault:secret/data/bad-key")
	if _, _, err := buildNodeCredentialBroker(cfg, contract, pin, redisstore.Pin{}, &rt); err == nil {
		t.Fatal("expected ValidateHandleKey failure for invalid Vault ledger key without GitHub App URL")
	}
	done := make(chan struct{})
	go func() {
		connClosed.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("expected Vault connection to close on decoupled ValidateHandleKey failure")
	}
}
