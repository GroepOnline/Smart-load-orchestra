package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestIssueCredentialsRejectsZeroExpiresAt(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-a", "untrusted", true, []string{"attempt_git"})
	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)

	h := testHandler(t, env, sysID)
	claimRec := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "claim-zero-exp"})
	if claimRec.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", claimRec.Code, claimRec.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(claimRec.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}

	var (
		issueCalls  atomic.Int32
		revokeCalls atomic.Int32
	)
	broker := &stubCredentialBroker{
		issueFn: func(_ context.Context, req CredentialRequest) (IssuedCredential, error) {
			if issueCalls.Add(1) == 1 {
				return IssuedCredential{
					SecretRef: req.SecretRef.ID,
					Token:     "tok-zero-expiry",
					ExpiresAt: time.Time{},
					HandleID:  "hdl_zero_expiry",
				}, nil
			}
			return IssuedCredential{
				SecretRef: req.SecretRef.ID,
				Token:     "tok-valid-expiry",
				ExpiresAt: env.clock.Now().UTC().Add(req.LeaseTTL),
				HandleID:  "hdl_valid_expiry",
			}, nil
		},
		revokeFn: func(_ context.Context, gotAttemptID string) error {
			if gotAttemptID != attemptID {
				t.Errorf("compensating revoke attemptID=%q, want %q", gotAttemptID, attemptID)
			}
			revokeCalls.Add(1)
			return nil
		},
	}
	broker.handles = map[string]string{
		attemptID + ":hdl_valid_expiry": "tok-valid-expiry",
	}
	env.svc.deps.Credentials = broker

	// First call returns a zero ExpiresAt: must fail before storing an unreplayable
	// receipt, abort the idempotency slot, and trigger compensating revocation.
	_, _, _, err := env.svc.IssueAttemptCredentials(context.Background(), sysID, attemptID, att.FenceToken, "idem-zero-exp", nil)
	if err == nil {
		t.Fatal("IssueAttemptCredentials with zero ExpiresAt succeeded, want error")
	}
	if errors.Is(err, ErrConflict) {
		t.Fatalf("IssueAttemptCredentials error=%v, must not be ErrConflict", err)
	}
	if revokeCalls.Load() != 1 {
		t.Fatalf("compensating revoke calls=%d, want 1", revokeCalls.Load())
	}

	// Retry with the same Idempotency-Key must not hit ErrConflict from a poisoned
	// receipt; once the broker returns a valid ExpiresAt it succeeds and replays.
	issued, status, _, err := env.svc.IssueAttemptCredentials(context.Background(), sysID, attemptID, att.FenceToken, "idem-zero-exp", nil)
	if err != nil || status != http.StatusOK || issued.Token != "tok-valid-expiry" {
		t.Fatalf("retry after valid expiry=(%+v,%d,%v), want 200 with tok-valid-expiry", issued, status, err)
	}
	replayed, status, _, err := env.svc.IssueAttemptCredentials(context.Background(), sysID, attemptID, att.FenceToken, "idem-zero-exp", nil)
	if err != nil || status != http.StatusOK || replayed.Token != "tok-valid-expiry" {
		t.Fatalf("idempotent replay=(%+v,%d,%v), want 200 with tok-valid-expiry", replayed, status, err)
	}
	if issueCalls.Load() != 2 {
		t.Fatalf("issueCalls=%d, want 2 (1 rejected + 1 valid, replay must not re-mint)", issueCalls.Load())
	}
}

type zeroExpiryRuntimeSecretBroker struct {
	stubRuntimeSecretBroker
	issueCalls   atomic.Int32
	handleRevoke atomic.Int32
}

func (b *zeroExpiryRuntimeSecretBroker) IssueRuntimeSecrets(ctx context.Context, req RuntimeSecretRequest) (IssuedRuntimeSecretBundle, error) {
	if b.issueCalls.Add(1) == 1 {
		return IssuedRuntimeSecretBundle{
			Secrets: []RuntimeSecret{{
				SecretRef: req.SecretRefs[0].ID,
				Name:      "DEPLOY_TOKEN",
				Delivery:  "env",
				Value:     "secret-zero-exp",
			}},
			ExpiresAt: time.Time{},
			HandleID:  "rhdl_zero_exp",
		}, nil
	}
	return b.stubRuntimeSecretBroker.IssueRuntimeSecrets(ctx, req)
}

func (b *zeroExpiryRuntimeSecretBroker) RevokeRuntimeSecretHandle(ctx context.Context, attemptID, handleID string) error {
	b.handleRevoke.Add(1)
	return b.stubRuntimeSecretBroker.RevokeRuntimeSecretHandle(ctx, attemptID, handleID)
}

func TestIssueRuntimeSecretsRejectsZeroExpiresAt(t *testing.T) {
	env := newNodeTestEnv(t)
	rtBroker := &zeroExpiryRuntimeSecretBroker{}
	env.svc.deps.RuntimeSecrets = rtBroker

	sysID, attID, fence, secID := seedRuntimeSecretAttempt(t, env, "trusted", true, true, false, []string{"runtime:secrets"})
	h := testHandler(t, env, sysID)
	headers := map[string]string{
		"X-Fence-Token":   strconv.FormatInt(fence, 10),
		"Idempotency-Key": "idem-rt-zero-exp",
	}
	reqBody := CredentialsRequest{SecretRefs: []string{secID}, Delivery: "env"}

	rec1 := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attID+"/credentials", reqBody, headers)
	if rec1.Code != http.StatusInternalServerError {
		t.Fatalf("zero-expiry runtime secrets status=%d body=%s, want 500", rec1.Code, rec1.Body.String())
	}
	if rtBroker.handleRevoke.Load() != 1 {
		t.Fatalf("compensating handle revoke calls=%d, want 1", rtBroker.handleRevoke.Load())
	}

	// Retry with same Idempotency-Key succeeds once broker returns valid ExpiresAt.
	rec2 := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attID+"/credentials", reqBody, headers)
	if rec2.Code != http.StatusOK {
		t.Fatalf("retry runtime secrets status=%d body=%s, want 200", rec2.Code, rec2.Body.String())
	}
	rec3 := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attID+"/credentials", reqBody, headers)
	if rec3.Code != http.StatusOK {
		t.Fatalf("replay runtime secrets status=%d body=%s, want 200", rec3.Code, rec3.Body.String())
	}
	if rtBroker.issueCalls.Load() != 2 {
		t.Fatalf("runtime secret issueCalls=%d, want 2", rtBroker.issueCalls.Load())
	}
}
