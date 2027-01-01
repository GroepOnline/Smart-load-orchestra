package nodeapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type failingCompensateRuntimeBroker struct {
	stubRuntimeSecretBroker
	onIssue       func()
	revokeErr     error
	revokeCalls   atomic.Int32
	revokeCtxErr  error
	hadDeadline   bool
	revokedHandle string
}

func (b *failingCompensateRuntimeBroker) IssueRuntimeSecrets(ctx context.Context, req RuntimeSecretRequest) (IssuedRuntimeSecretBundle, error) {
	bundle, err := b.stubRuntimeSecretBroker.IssueRuntimeSecrets(ctx, req)
	if err == nil && b.onIssue != nil {
		b.onIssue()
	}
	return bundle, err
}

func (b *failingCompensateRuntimeBroker) RevokeRuntimeSecretHandle(ctx context.Context, _, handleID string) error {
	b.revokeCalls.Add(1)
	b.revokeCtxErr = ctx.Err()
	_, b.hadDeadline = ctx.Deadline()
	b.revokedHandle = handleID
	return b.revokeErr
}

func TestRuntimeSecretsCompensatingRevokeFailureLogsWarningMetricsAndAudit(t *testing.T) {
	env := newNodeTestEnv(t)
	var logBuf bytes.Buffer
	env.svc.cfg.Logger = slog.New(slog.NewJSONHandler(&logBuf, nil))

	sysID, attID, fence, secID := seedRuntimeSecretAttempt(t, env, "trusted", true, true, false, []string{"runtime:secrets"})

	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	revokeErr := errors.New("vault lease revoke timeout")
	broker := &failingCompensateRuntimeBroker{
		onIssue:   cancel,
		revokeErr: revokeErr,
	}
	env.svc.deps.RuntimeSecrets = broker

	req := &CredentialsRequest{SecretRefs: []string{secID}, Delivery: "file"}
	rawBody, _ := json.Marshal(req)
	_, _, _, err := env.svc.IssueAttemptCredentialsWithRequest(reqCtx, sysID, attID, fence, "idem-rt-comp-fail", rawBody, req)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("IssueAttemptCredentialsWithRequest err=%v, want context.Canceled", err)
	}
	if broker.revokeCalls.Load() != 1 {
		t.Fatalf("compensating RevokeRuntimeSecretHandle calls=%d, want 1", broker.revokeCalls.Load())
	}
	if broker.revokeCtxErr != nil {
		t.Fatalf("compensating revoke received cancelled ctx: %v", broker.revokeCtxErr)
	}
	if !broker.hadDeadline {
		t.Fatal("compensating revoke context must have a bounded deadline")
	}
	if okCount, failCount := env.svc.CredentialRevocationCounts(); okCount != 0 || failCount != 1 {
		t.Fatalf("revocation counts=(%d,%d), want (0,1)", okCount, failCount)
	}

	logOutput := logBuf.String()
	for _, want := range []string{
		`"level":"WARN"`,
		`"msg":"attempt runtime secret handle revocation failed"`,
		`"attempt_id":"` + attID + `"`,
		`"handle_id":"` + broker.revokedHandle + `"`,
		`"reason":"runtime_secret_receipt_persist_failed"`,
		`"outcome":"failed"`,
		`vault lease revoke timeout`,
	} {
		if !strings.Contains(logOutput, want) {
			t.Fatalf("warning log missing %s: %s", want, logOutput)
		}
	}

	shard := env.svc.shardFor(attID)
	outboxKey, err := redisstore.OutboxItemsKey(int(shard))
	if err != nil {
		t.Fatal(err)
	}
	foundAudit := false
	env.fake.Mu.Lock()
	for _, rawEv := range env.fake.DB[outboxKey] {
		if strings.Contains(rawEv, "attempt.credentials.revocation_failed") &&
			strings.Contains(rawEv, broker.revokedHandle) &&
			strings.Contains(rawEv, "runtime_secret_receipt_persist_failed") {
			foundAudit = true
		}
	}
	env.fake.Mu.Unlock()
	if !foundAudit {
		t.Fatalf("expected attempt.credentials.revocation_failed audit event for handle %s", broker.revokedHandle)
	}
}

type failingHandleRevokeCredentialBroker struct {
	stubCredentialBroker
	revokeHandleErr error
	revokeCalls     atomic.Int32
	revokedHandle   string
}

func (b *failingHandleRevokeCredentialBroker) RevokeAttemptHandle(_ context.Context, _, handleID string) error {
	b.revokeCalls.Add(1)
	b.revokedHandle = handleID
	return b.revokeHandleErr
}

func TestCheckoutCredentialsCompensatingRevokeFailureLogsWarningMetricsAndAudit(t *testing.T) {
	env := newNodeTestEnv(t)
	var logBuf bytes.Buffer
	env.svc.cfg.Logger = slog.New(slog.NewJSONHandler(&logBuf, nil))

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-a", "untrusted", true, []string{"attempt_git"})
	attID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attID, jobID)

	h := testHandler(t, env, sysID)
	claimRec := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attID}, map[string]string{"Idempotency-Key": "claim-cred-comp-fail"})
	if claimRec.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", claimRec.Code, claimRec.Body.String())
	}
	var att Attempt
	_ = json.Unmarshal(claimRec.Body.Bytes(), &att)

	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	broker := &failingHandleRevokeCredentialBroker{
		revokeHandleErr: errors.New("github revoke 503"),
	}
	broker.issueFn = func(_ context.Context, req CredentialRequest) (IssuedCredential, error) {
		cancel()
		return IssuedCredential{
			SecretRef: req.SecretRef.ID,
			Token:     "tok-comp-fail",
			ExpiresAt: env.clock.Now().UTC().Add(req.LeaseTTL),
			HandleID:  "hdl_cred_comp_fail",
		}, nil
	}
	env.svc.deps.Credentials = broker

	_, _, _, err := env.svc.IssueAttemptCredentials(reqCtx, sysID, attID, att.FenceToken, "idem-cred-comp-fail", nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("IssueAttemptCredentials err=%v, want context.Canceled", err)
	}
	if broker.revokeCalls.Load() != 1 || broker.revokedHandle != "hdl_cred_comp_fail" {
		t.Fatalf("RevokeAttemptHandle calls=%d handle=%q", broker.revokeCalls.Load(), broker.revokedHandle)
	}
	if okCount, failCount := env.svc.CredentialRevocationCounts(); okCount != 0 || failCount != 1 {
		t.Fatalf("revocation counts=(%d,%d), want (0,1)", okCount, failCount)
	}

	logOutput := logBuf.String()
	for _, want := range []string{
		`"level":"WARN"`,
		`"msg":"attempt credential handle revocation failed"`,
		`"attempt_id":"` + attID + `"`,
		`"handle_id":"hdl_cred_comp_fail"`,
		`"reason":"credential_receipt_persist_failed"`,
		`"outcome":"failed"`,
		`github revoke 503`,
	} {
		if !strings.Contains(logOutput, want) {
			t.Fatalf("warning log missing %s: %s", want, logOutput)
		}
	}
}
