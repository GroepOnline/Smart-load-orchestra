package nodeapi

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type stubRuntimeSecretBroker struct {
	mu       sync.Mutex
	bundles  map[string]IssuedRuntimeSecretBundle
	revoked  []string
	issueSeq atomic.Int64
}

func (b *stubRuntimeSecretBroker) IssueRuntimeSecrets(_ context.Context, req RuntimeSecretRequest) (IssuedRuntimeSecretBundle, error) {
	n := strconv.FormatInt(b.issueSeq.Add(1), 10)
	exp := time.UnixMilli(1700000000000).UTC().Add(req.LeaseTTL)
	delivery := req.Delivery
	if delivery == "" {
		delivery = "env"
	}
	secrets := make([]RuntimeSecret, 0, len(req.SecretRefs))
	for _, ref := range req.SecretRefs {
		secrets = append(secrets, RuntimeSecret{
			SecretRef: ref.ID,
			Name:      "SECRET_" + ref.ID,
			Delivery:  delivery,
			Value:     "runtime-val-" + ref.ID + "-" + n,
			ExpiresAt: exp,
		})
	}
	hdl := "rhdl-" + req.AttemptID + "-" + n
	bundle := IssuedRuntimeSecretBundle{Secrets: secrets, ExpiresAt: exp, HandleID: hdl}
	b.mu.Lock()
	if b.bundles == nil {
		b.bundles = map[string]IssuedRuntimeSecretBundle{}
	}
	b.bundles[req.AttemptID+":"+hdl] = bundle
	b.mu.Unlock()
	return bundle, nil
}

func (b *stubRuntimeSecretBroker) LoadRuntimeSecrets(_ context.Context, attemptID, handleID string) (IssuedRuntimeSecretBundle, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	bundle, ok := b.bundles[attemptID+":"+handleID]
	if !ok {
		return IssuedRuntimeSecretBundle{}, auth.ErrSecretNotFound
	}
	return bundle, nil
}

func (b *stubRuntimeSecretBroker) RevokeRuntimeSecretsWithOutcome(_ context.Context, attemptID string) (RevocationOutcome, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.revoked = append(b.revoked, attemptID)
	return RevocationRevoked, nil
}

func (b *stubRuntimeSecretBroker) RevokeRuntimeSecretHandle(_ context.Context, attemptID, handleID string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.bundles, attemptID+":"+handleID)
	return nil
}

func seedRuntimeSecretAttempt(t *testing.T, env *nodeTestEnv, trustTier string, allowInProfile, declareOnJob, secretsInherit bool, bindings []string) (sysID, attID string, fence int64, secID string) {
	t.Helper()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	secID = env.id(t, domain.KindSecretRef)
	srcID := env.id(t, domain.KindSource)
	prfID := env.id(t, domain.KindExecutionProfile)
	jobID := env.id(t, domain.KindJob)

	env.saveEntity(t, domain.KindSecretRef, domain.SecretRef{
		ID: secID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		Provider: domain.SecretEnv, ExternalURI: "DEPLOY_TOKEN", RotationVersion: 1, AllowedBindings: bindings,
	})
	env.saveEntity(t, domain.KindSource, domain.Source{
		ID: srcID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TrustTier: trustTier, SecretRef: secID, CronPriorityCap: 1, LabelMapping: map[string]string{},
	})
	allowed := []string{}
	if allowInProfile {
		allowed = []string{secID}
	}
	env.saveEntity(t, domain.KindExecutionProfile, domain.ExecutionProfile{
		ID: prfID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		PreferredIsolationOrder: []string{"process"}, SpecsByIsolation: map[string]map[string]any{"process": {}},
		DefaultResources: domain.Resources{CPUMillis: 100, MemoryBytes: 1024}, TimeoutSec: 60,
		CachePolicy: "none", AllowedSecretRefs: allowed,
	})
	declared := []string{}
	if declareOnJob {
		declared = []string{secID}
	}
	env.saveEntity(t, domain.KindJob, domain.Job{
		ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
		TenantID: "ten_1", PoolID: poolID, SourceID: srcID, ProfileID: prfID,
		Priority: 1, TrustTier: trustTier, HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: "job-" + jobID, State: domain.JobRunning,
		Impact: &domain.JobImpact{
			Repo: "GroepOnline/app", HeadSHA: strings.Repeat("a", 40), TreeSHA: strings.Repeat("b", 40),
			Command: "echo ok", Platform: "linux/amd64",
			SourceEvent: &domain.ImpactSourceEvent{
				EventType: "push", Ref: "refs/heads/main",
				Capabilities: &domain.ImpactWorkflowCapabilities{
					SecretReferences: declared,
					SecretsInherit:   secretsInherit,
				},
			},
		},
	})
	attID = env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attID, jobID)
	h := testHandler(t, env, sysID)
	rec := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attID}, map[string]string{"Idempotency-Key": "claim-" + attID})
	if rec.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", rec.Code, rec.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(rec.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}
	return sysID, attID, att.FenceToken, secID
}

func TestHTTPRuntimeSecrets_IssueReplayRevokeAndNoPlaintextInIdemStore(t *testing.T) {
	env := newNodeTestEnv(t)
	rtBroker := &stubRuntimeSecretBroker{}
	env.svc.deps.RuntimeSecrets = rtBroker

	sysID, attID, fence, secID := seedRuntimeSecretAttempt(t, env, "trusted", true, true, false, []string{"runtime:secrets"})
	h := testHandler(t, env, sysID)
	headers := map[string]string{
		"X-Fence-Token":   strconv.FormatInt(fence, 10),
		"Idempotency-Key": "idem-rt-1",
	}
	reqBody := CredentialsRequest{SecretRefs: []string{secID}, Delivery: "file"}

	rec1 := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attID+"/credentials", reqBody, headers)
	if rec1.Code != http.StatusOK {
		t.Fatalf("first issue status=%d body=%s", rec1.Code, rec1.Body.String())
	}
	var out1 IssuedCredential
	if err := json.Unmarshal(rec1.Body.Bytes(), &out1); err != nil {
		t.Fatal(err)
	}
	if len(out1.RuntimeSecrets) != 1 || out1.RuntimeSecrets[0].Delivery != "file" {
		t.Fatalf("unexpected runtime secrets: %+v", out1.RuntimeSecrets)
	}
	secretVal := out1.RuntimeSecrets[0].Value

	// Replay with same Idempotency-Key reloads from broker handle store without minting a second bundle.
	rec2 := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attID+"/credentials", reqBody, headers)
	if rec2.Code != http.StatusOK {
		t.Fatalf("replay status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	var out2 IssuedCredential
	if err := json.Unmarshal(rec2.Body.Bytes(), &out2); err != nil {
		t.Fatal(err)
	}
	if len(out2.RuntimeSecrets) != 1 || out2.RuntimeSecrets[0].Value != secretVal {
		t.Fatalf("replay mismatch: got %+v want value %q", out2.RuntimeSecrets, secretVal)
	}
	if rtBroker.issueSeq.Load() != 1 {
		t.Fatalf("expected single mint on idempotent replay, got %d", rtBroker.issueSeq.Load())
	}

	// Verify idempotency store / Valkey contains ZERO plaintext secrets.
	env.fake.Mu.Lock()
	for k, hash := range env.fake.DB {
		for field, val := range hash {
			if strings.Contains(val, secretVal) {
				env.fake.Mu.Unlock()
				t.Fatalf("valkey key %q field %q leaked plaintext secret", k, field)
			}
		}
	}
	env.fake.Mu.Unlock()

	// Completing the attempt revokes runtime secrets.
	compRec := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attID+"/complete", map[string]any{
		"exit_code":     0,
		"completion_id": attID + ":complete",
	}, map[string]string{
		"X-Fence-Token":   strconv.FormatInt(fence, 10),
		"Idempotency-Key": "idem-complete",
	})
	if compRec.Code != http.StatusOK {
		t.Fatalf("complete status=%d body=%s", compRec.Code, compRec.Body.String())
	}
	rtBroker.mu.Lock()
	revoked := append([]string(nil), rtBroker.revoked...)
	rtBroker.mu.Unlock()
	if len(revoked) == 0 || revoked[0] != attID {
		t.Fatalf("expected runtime secrets revoked on completion, got %v", revoked)
	}
}

func TestRuntimeSecrets_FailClosedDenials(t *testing.T) {
	cases := []struct {
		name           string
		trustTier      string
		allowInProfile bool
		declareOnJob   bool
		secretsInherit bool
		bindings       []string
	}{
		{"untrusted_tier", "untrusted", true, true, false, []string{"runtime:secrets"}},
		{"not_in_profile_allowlist", "trusted", false, true, false, []string{"runtime:secrets"}},
		{"not_declared_on_job", "trusted", true, false, false, []string{"runtime:secrets"}},
		{"secrets_inherit_true", "trusted", true, true, true, []string{"runtime:secrets"}},
		{"empty_allowed_bindings", "trusted", true, true, false, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := newNodeTestEnv(t)
			env.svc.deps.RuntimeSecrets = &stubRuntimeSecretBroker{}
			sysID, attID, fence, secID := seedRuntimeSecretAttempt(t, env, tc.trustTier, tc.allowInProfile, tc.declareOnJob, tc.secretsInherit, tc.bindings)
			h := testHandler(t, env, sysID)
			rec := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attID+"/credentials", CredentialsRequest{
				SecretRefs: []string{secID},
			}, map[string]string{
				"X-Fence-Token":   strconv.FormatInt(fence, 10),
				"Idempotency-Key": "idem-" + tc.name,
			})
			if rec.Code == http.StatusOK {
				t.Fatalf("expected fail-closed denial for %s, got HTTP 200 body=%s", tc.name, rec.Body.String())
			}
		})
	}
}

func TestAppendAttemptLogs_ServerSideRedactionDefenseInDepth(t *testing.T) {
	env := newNodeTestEnv(t)
	sysID, attID, fence, _ := seedRuntimeSecretAttempt(t, env, "trusted", true, true, false, []string{"runtime:secrets"})
	ghTok := "ghp_" + strings.Repeat("M", 36)
	splitAt := len(ghTok) / 2
	msgs := []string{
		"prefix " + ghTok[:splitAt],
		ghTok[splitAt:] + " suffix",
		"Authorization: Bearer top-secret-bearer-token",
	}
	raw, _ := json.Marshal(map[string]any{"offset": 0, "messages": msgs})
	if err := env.svc.AppendAttemptLogs(context.Background(), sysID, attID, fence, 0, msgs, "idem-logs-redact", raw); err != nil {
		t.Fatalf("AppendAttemptLogs failed: %v", err)
	}
	var stored []string
	env.fake.Mu.Lock()
	for key, hash := range env.fake.DB {
		if strings.HasSuffix(key, ":att:"+attID+":logs") {
			for _, line := range hash {
				stored = append(stored, line)
			}
		}
	}
	env.fake.Mu.Unlock()
	if len(stored) == 0 {
		t.Fatal("expected stored attempt logs in Valkey")
	}
	joined := strings.Join(stored, "\n")
	if strings.Contains(joined, ghTok) || strings.Contains(joined, "top-secret-bearer-token") {
		t.Fatalf("server-side log redaction leaked secret: %q", joined)
	}
	if !strings.Contains(joined, "[REDACTED]") {
		t.Fatalf("expected [REDACTED] marker in stored logs: %q", joined)
	}
}

func TestAuthRuntimeSecretBrokerAdapterAndEnvBackends(t *testing.T) {
	ctx := context.Background()
	t.Setenv("TEST_ADAPTER_SECRET", "adapter-secret-value")
	ledgerKey := make([]byte, 32)
	_, _ = io.ReadFull(rand.Reader, ledgerKey)
	t.Setenv("TEST_ADAPTER_LEDGER_KEY", base64.StdEncoding.EncodeToString(ledgerKey))
	t.Setenv("CHEF_KMS_ENVELOPE_MASTER_KEY", base64.StdEncoding.EncodeToString(ledgerKey))
	t.Setenv("CHEF_VAULT_ADDR", "")

	backends, err := NewOptionalResolverBackendsFromEnv("0.1.0", time.Second, 4096)
	if err != nil || len(backends) != 1 {
		t.Fatalf("NewOptionalResolverBackendsFromEnv len=%d err=%v", len(backends), err)
	}
	resolver, err := auth.NewResolver(auth.ResolverConfig{MaxSecretBytes: 4096, Custom: backends})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resolver.Close() }()

	adapter, err := NewRuntimeSecretBrokerFromResolver(resolver, "runtime:secrets", auth.NewMemoryTokenHandleStore(), auth.SecretRef{
		Provider:        "env",
		ExternalURI:     "TEST_ADAPTER_LEDGER_KEY",
		AllowedBindings: []string{"runtime:secrets"},
	})
	if err != nil || adapter == nil {
		t.Fatalf("NewRuntimeSecretBrokerFromResolver adapter=%v err=%v", adapter, err)
	}

	bundle, err := adapter.IssueRuntimeSecrets(ctx, RuntimeSecretRequest{
		AttemptID: "att_adp",
		TrustTier: "trusted",
		Delivery:  "env",
		LeaseTTL:  time.Minute,
		SecretRefs: []domain.SecretRef{
			{ID: "sec_1", Provider: domain.SecretEnv, ExternalURI: "TEST_ADAPTER_SECRET", AllowedBindings: []string{"runtime:secrets"}},
		},
	})
	if err != nil || len(bundle.Secrets) != 1 || bundle.Secrets[0].Value != "adapter-secret-value" {
		t.Fatalf("adapter IssueRuntimeSecrets bundle=%+v err=%v", bundle, err)
	}
	loader := adapter.(RuntimeSecretHandleLoader)
	replayed, err := loader.LoadRuntimeSecrets(ctx, "att_adp", bundle.HandleID)
	if err != nil || len(replayed.Secrets) != 1 {
		t.Fatalf("adapter LoadRuntimeSecrets replayed=%+v err=%v", replayed, err)
	}
	revoker := adapter.(RuntimeSecretHandleRevoker)
	if err := revoker.RevokeRuntimeSecretHandle(ctx, "att_adp", bundle.HandleID); err != nil {
		t.Fatalf("adapter RevokeRuntimeSecretHandle err=%v", err)
	}
	outcome, err := adapter.RevokeRuntimeSecretsWithOutcome(ctx, "att_adp")
	if err != nil || outcome != RevocationNoneIssued {
		t.Fatalf("adapter RevokeRuntimeSecretsWithOutcome outcome=%v err=%v", outcome, err)
	}
}

type failingCompRuntimeSecretBroker struct {
	onIssue   func()
	revokeErr error
	handleID  string
}

func (b *failingCompRuntimeSecretBroker) IssueRuntimeSecrets(_ context.Context, req RuntimeSecretRequest) (IssuedRuntimeSecretBundle, error) {
	if b.onIssue != nil {
		b.onIssue()
	}
	return IssuedRuntimeSecretBundle{
		Secrets: []RuntimeSecret{{
			SecretRef: req.SecretRefs[0].ID,
			Name:      "DEPLOY_TOKEN",
			Delivery:  "env",
			Value:     "secret-comp-fail",
			ExpiresAt: time.UnixMilli(1700000000000).UTC().Add(req.LeaseTTL),
		}},
		ExpiresAt: time.UnixMilli(1700000000000).UTC().Add(req.LeaseTTL),
		HandleID:  b.handleID,
	}, nil
}

func (b *failingCompRuntimeSecretBroker) RevokeRuntimeSecretsWithOutcome(_ context.Context, _ string) (RevocationOutcome, error) {
	return RevocationFailed, b.revokeErr
}

func (b *failingCompRuntimeSecretBroker) RevokeRuntimeSecretHandle(_ context.Context, _, _ string) error {
	return b.revokeErr
}

func TestRuntimeSecrets_CompensationFailureLogsWarning(t *testing.T) {
	env := newNodeTestEnv(t)
	var logBuf bytes.Buffer
	env.svc.cfg.Logger = slog.New(slog.NewJSONHandler(&logBuf, nil))

	sysID, attID, fence, secID := seedRuntimeSecretAttempt(t, env, "trusted", true, true, false, []string{"runtime:secrets"})
	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const handleID = "rhdl_comp_fail"
	env.svc.deps.RuntimeSecrets = &failingCompRuntimeSecretBroker{
		onIssue:   cancel,
		revokeErr: errors.New("handle revoke boom"),
		handleID:  handleID,
	}

	req := &CredentialsRequest{SecretRefs: []string{secID}, Delivery: "env"}
	rawBody, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	_, _, _, err = env.svc.IssueAttemptCredentialsWithRequest(reqCtx, sysID, attID, fence, "idem-rt-comp-fail", rawBody, req)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("IssueAttemptCredentialsWithRequest err=%v, want context.Canceled", err)
	}
	if got := env.svc.revoke.errors.Load(); got != 1 {
		t.Fatalf("revoke.errors=%d, want 1", got)
	}

	var logEntry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(logBuf.Bytes()), &logEntry); err != nil {
		t.Fatalf("decode warning log %q: %v", logBuf.String(), err)
	}
	wantFields := map[string]string{
		"level":      "WARN",
		"msg":        "attempt runtime secret handle revocation failed",
		"attempt_id": attID,
		"system_id":  sysID,
		"handle_id":  handleID,
		"reason":     "runtime_secret_receipt_persist_failed",
		"outcome":    string(RevocationFailed),
		"error":      "handle revoke boom",
	}
	for k, want := range wantFields {
		if got, _ := logEntry[k].(string); got != want {
			t.Errorf("warning log field %q=%q, want %q (full log: %s)", k, got, want, logBuf.String())
		}
	}
	if jobID, _ := logEntry["job_id"].(string); jobID == "" {
		t.Errorf("warning log missing non-empty job_id (full log: %s)", logBuf.String())
	}

	foundAudit := false
	env.fake.Mu.Lock()
	for _, hash := range env.fake.DB {
		for _, rawEv := range hash {
			if strings.Contains(rawEv, "attempt.credentials.revocation_failed") &&
				strings.Contains(rawEv, attID) &&
				strings.Contains(rawEv, handleID) {
				foundAudit = true
			}
		}
	}
	env.fake.Mu.Unlock()
	if !foundAudit {
		t.Fatalf("expected attempt.credentials.revocation_failed audit event for attempt %s handle %s", attID, handleID)
	}
}
