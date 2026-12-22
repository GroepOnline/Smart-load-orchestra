package nodeapi

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

type stubCredentialBroker struct {
	mu       sync.Mutex
	issueFn  func(ctx context.Context, req CredentialRequest) (IssuedCredential, error)
	revokeFn func(ctx context.Context, attemptID string) error
	revoked  []string
	handles  map[string]string
	seq      atomic.Int64
}

func (b *stubCredentialBroker) IssueAttemptToken(ctx context.Context, req CredentialRequest) (IssuedCredential, error) {
	if b.issueFn != nil {
		return b.issueFn(ctx, req)
	}
	n := strconv.FormatInt(b.seq.Add(1), 10)
	tok := "ephemeral-tok-" + req.AttemptID + "-" + n
	hdl := "hdl-" + req.AttemptID + "-" + n
	b.mu.Lock()
	if b.handles == nil {
		b.handles = map[string]string{}
	}
	b.handles[req.AttemptID+":"+hdl] = tok
	b.mu.Unlock()
	return IssuedCredential{
		SecretRef: req.SecretRef.ID,
		Token:     tok,
		ExpiresAt: time.UnixMilli(1700000000000).UTC().Add(req.LeaseTTL),
		HandleID:  hdl,
	}, nil
}

func (b *stubCredentialBroker) LoadAttemptToken(_ context.Context, attemptID, handleID string) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	tok, ok := b.handles[attemptID+":"+handleID]
	if !ok {
		return "", auth.ErrSecretNotFound
	}
	return tok, nil
}

func (b *stubCredentialBroker) RevokeAttemptToken(ctx context.Context, attemptID string) error {
	b.mu.Lock()
	b.revoked = append(b.revoked, attemptID)
	b.mu.Unlock()
	if b.revokeFn != nil {
		return b.revokeFn(ctx, attemptID)
	}
	return nil
}

type stubArtifactPresigner struct {
	fn func(ctx context.Context, req ArtifactPresignRequest) (PresignedArtifact, error)
}

func (p *stubArtifactPresigner) PresignArtifact(ctx context.Context, req ArtifactPresignRequest) (PresignedArtifact, error) {
	if p.fn != nil {
		return p.fn(ctx, req)
	}
	return PresignedArtifact{
		URL:       "https://s3.local/bucket/" + req.TrustTier + "/" + req.TenantID + "/" + req.ArtifactPath + "?X-Amz-Security-Token=sts",
		ExpiresAt: time.UnixMilli(1700000000000).UTC().Add(5 * time.Minute),
	}, nil
}

func seedAttemptPolicyEntities(t *testing.T, env *nodeTestEnv, poolID, tenantID, trustTier string, allowSecret bool, bindings []string) (jobID, secID string) {
	t.Helper()
	now := env.clock.Now().UTC()
	secID = env.id(t, domain.KindSecretRef)
	srcID := env.id(t, domain.KindSource)
	prfID := env.id(t, domain.KindExecutionProfile)
	jobID = env.id(t, domain.KindJob)

	env.saveEntity(t, domain.KindSecretRef, domain.SecretRef{
		Envelope:        domain.Envelope{ID: secID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Provider:        domain.SecretEnv,
		ExternalURI:     "GH_APP_SECRET",
		RotationVersion: 1,
		AllowedBindings: bindings,
	})
	env.saveEntity(t, domain.KindSource, domain.Source{
		Envelope:        domain.Envelope{ID: srcID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TrustTier:       trustTier,
		SecretRef:       secID,
		CronPriorityCap: 1,
		LabelMapping:    map[string]string{},
	})
	allowedRefs := []string{}
	if allowSecret {
		allowedRefs = []string{secID}
	}
	env.saveEntity(t, domain.KindExecutionProfile, domain.ExecutionProfile{
		Envelope:                domain.Envelope{ID: prfID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		PreferredIsolationOrder: []string{"process"},
		SpecsByIsolation:        map[string]map[string]any{"process": {}},
		DefaultResources:        domain.Resources{CPUMillis: 100, MemoryBytes: 1024},
		TimeoutSec:              60,
		CachePolicy:             "none",
		AllowedSecretRefs:       allowedRefs,
	})
	env.saveEntity(t, domain.KindJob, domain.Job{
		Envelope:       domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:       tenantID,
		PoolID:         poolID,
		SourceID:       srcID,
		ProfileID:      prfID,
		Priority:       1,
		TrustTier:      trustTier,
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "job-" + jobID,
		State:          domain.JobRunning,
		Impact: &domain.JobImpact{
			Repo:     "GroepOnline/private-repo",
			HeadSHA:  strings.Repeat("a", 40),
			TreeSHA:  strings.Repeat("b", 40),
			Command:  "echo ok",
			Platform: "linux/amd64",
		},
	})
	return jobID, secID
}

func (e *nodeTestEnv) saveEntity(t *testing.T, kind domain.EntityKind, entity any) {
	t.Helper()
	raw, err := json.Marshal(entity)
	if err != nil {
		t.Fatal(err)
	}
	if err := e.entities.Create(context.Background(), kind, raw); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPIssueCredentialsAndPresignArtifact(t *testing.T) {
	env := newNodeTestEnv(t)
	broker := &stubCredentialBroker{}
	presigner := &stubArtifactPresigner{}
	env.svc.deps.Credentials = broker
	env.svc.deps.Presigner = presigner

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, secID := seedAttemptPolicyEntities(t, env, poolID, "tenant-a", "untrusted", true, []string{"attempt_git"})
	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)

	h := testHandler(t, env, sysID)
	rec := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "claim-cred"})
	if rec.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", rec.Code, rec.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(rec.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}
	fence := strconv.FormatInt(att.FenceToken, 10)

	// Stale fence must fail with HTTP 409 ERR_FENCE_MISMATCH.
	rec = doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", nil, map[string]string{
		"Idempotency-Key": "cred-stale",
		"X-Fence-Token":   strconv.FormatInt(att.FenceToken+99, 10),
	})
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "ERR_FENCE_MISMATCH") {
		t.Fatalf("stale fence status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Valid fence mints a repository-scoped token.
	rec = doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", nil, map[string]string{
		"Idempotency-Key": "cred-ok",
		"X-Fence-Token":   fence,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("issue creds status=%d body=%s", rec.Code, rec.Body.String())
	}
	var issued IssuedCredential
	if err := json.Unmarshal(rec.Body.Bytes(), &issued); err != nil {
		t.Fatal(err)
	}
	if issued.SecretRef != secID || issued.Token != "ephemeral-tok-"+attemptID+"-1" || issued.ExpiresAt.IsZero() {
		t.Fatalf("unexpected issued credential: %+v", issued)
	}

	// Idempotent replay with same key and live lease returns cached response.
	replayRec := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", nil, map[string]string{
		"Idempotency-Key": "cred-ok",
		"X-Fence-Token":   fence,
	})
	if replayRec.Code != http.StatusOK || replayRec.Body.String() != rec.Body.String() {
		t.Fatalf("replay status=%d body=%s", replayRec.Code, replayRec.Body.String())
	}

	// PresignArtifact generates STS-scoped URL for the job's tenant and trust tier.
	rec = doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/artifacts/presign", map[string]any{
		"artifact_path": "out/result.tar.gz",
		"method":        "PUT",
	}, map[string]string{
		"Idempotency-Key": "presign-put",
		"X-Fence-Token":   fence,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("presign status=%d body=%s", rec.Code, rec.Body.String())
	}
	var presigned PresignedArtifact
	if err := json.Unmarshal(rec.Body.Bytes(), &presigned); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(presigned.URL, "/untrusted/tenant-a/out/result.tar.gz") || !strings.Contains(presigned.URL, "X-Amz-Security-Token=sts") {
		t.Fatalf("unexpected presigned URL: %+v", presigned)
	}

	// Invalid presign input maps to 422.
	presigner.fn = func(context.Context, ArtifactPresignRequest) (PresignedArtifact, error) {
		return PresignedArtifact{}, storage.ErrInvalidPresignInput
	}
	rec = doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/artifacts/presign", map[string]any{
		"artifact_path": "../escape",
		"method":        "GET",
	}, map[string]string{
		"Idempotency-Key": "presign-bad",
		"X-Fence-Token":   fence,
	})
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("invalid presign status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Completing the attempt triggers credential revocation.
	rec = doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/complete", map[string]any{
		"exit_code":     0,
		"completion_id": attemptID + ":done",
	}, map[string]string{
		"Idempotency-Key": "complete-cred",
		"X-Fence-Token":   fence,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("complete status=%d body=%s", rec.Code, rec.Body.String())
	}
	if len(broker.revoked) != 1 || broker.revoked[0] != attemptID {
		t.Fatalf("revoked=%v, want [%s]", broker.revoked, attemptID)
	}
	if okCount, failCount := env.svc.CredentialRevocationCounts(); okCount != 1 || failCount != 0 {
		t.Fatalf("revocation counts=(%d,%d), want (1,0)", okCount, failCount)
	}
}

func TestIssueCredentialsEnforcesProfileAllowedSecretRefsAndBinding(t *testing.T) {
	env := newNodeTestEnv(t)
	broker := &stubCredentialBroker{}
	env.svc.deps.Credentials = broker

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-a", "untrusted", false, []string{"attempt_git"})
	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	h := testHandler(t, env, sysID)
	rec := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "claim-deny"})
	var att Attempt
	_ = json.Unmarshal(rec.Body.Bytes(), &att)
	fence := strconv.FormatInt(att.FenceToken, 10)

	// Disallowed by ExecutionProfile.AllowedSecretRefs -> 403 Forbidden.
	rec = doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", nil, map[string]string{
		"Idempotency-Key": "cred-deny-profile",
		"X-Fence-Token":   fence,
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("profile deny status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Disallowed by SecretRef.AllowedBindings -> 403 Forbidden.
	jobID2, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-a", "untrusted", true, []string{"webhook"})
	attemptID2 := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID2, jobID2)
	rec = doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID2}, map[string]string{"Idempotency-Key": "claim-deny-bind"})
	var att2 Attempt
	_ = json.Unmarshal(rec.Body.Bytes(), &att2)
	broker.issueFn = func(context.Context, CredentialRequest) (IssuedCredential, error) {
		return IssuedCredential{}, auth.ErrSecretBindingDenied
	}
	rec = doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID2+"/credentials", nil, map[string]string{
		"Idempotency-Key": "cred-deny-binding",
		"X-Fence-Token":   strconv.FormatInt(att2.FenceToken, 10),
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("binding deny status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestReapExpiredLeasesRevokesCredentialsWithoutBlockingFailover(t *testing.T) {
	env := newNodeTestEnv(t)
	broker := &stubCredentialBroker{
		revokeFn: func(context.Context, string) error {
			return errors.New("upstream github unavailable")
		},
	}
	env.svc.deps.Credentials = broker

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	env.saveEntity(t, domain.KindPool, domain.Pool{
		Envelope: domain.Envelope{ID: poolID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Name:     "reaper-creds",
		Tiers:    []domain.PoolTier{{Tier: 1, Placement: domain.PlacementSpread}},
	})
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-a", "untrusted", true, []string{"attempt_git"})
	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	att, _, _, err := env.svc.ClaimLease(context.Background(), sysID, "claim-reap", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID)
	if err != nil {
		t.Fatalf("ClaimLease: %v", err)
	}
	if _, _, _, err := env.svc.IssueAttemptCredentials(context.Background(), sysID, attemptID, att.FenceToken, "cred-reap", []byte("creds:"+attemptID)); err != nil {
		t.Fatalf("IssueAttemptCredentials: %v", err)
	}

	// Advance clock past lease expiration and reap.
	env.clock.Advance(2 * time.Minute)
	reaped, err := env.svc.ReapExpiredLeases(context.Background())
	if err != nil {
		t.Fatalf("ReapExpiredLeases must not fail when revocation fails: %v", err)
	}
	if reaped < 1 {
		t.Fatalf("reaped=%d, want >= 1", reaped)
	}
	if len(broker.revoked) != 1 || broker.revoked[0] != attemptID {
		t.Fatalf("revoked=%v, want [%s]", broker.revoked, attemptID)
	}
	if okCount, failCount := env.svc.CredentialRevocationCounts(); okCount != 0 || failCount != 1 {
		t.Fatalf("revocation counts=(%d,%d), want (0,1)", okCount, failCount)
	}
}

func TestPresignArtifactAndCredentialErrorPaths(t *testing.T) {
	env := newNodeTestEnv(t)
	broker := &stubCredentialBroker{}
	presigner := &stubArtifactPresigner{}
	env.svc.deps.Credentials = broker
	env.svc.deps.Presigner = presigner

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-a", "untrusted", true, []string{"attempt_git"})
	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)

	h := testHandler(t, env, sysID)
	rec := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "claim-err"})
	if rec.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", rec.Code, rec.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(rec.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}
	fence := strconv.FormatInt(att.FenceToken, 10)

	// Invalid presign inputs via HTTP.
	for _, tc := range []struct {
		name   string
		key    string
		fence  string
		body   any
		status int
	}{
		{"empty path", "p1", fence, map[string]any{"artifact_path": "", "method": "GET"}, http.StatusUnprocessableEntity},
		{"invalid method", "p2", fence, map[string]any{"artifact_path": "a.tar", "method": "DELETE"}, http.StatusUnprocessableEntity},
		{"wrong fence", "p3", strconv.FormatInt(att.FenceToken+1, 10), map[string]any{"artifact_path": "a.tar", "method": "GET"}, http.StatusConflict},
		{"invalid json", "p6", fence, "not-an-object", http.StatusUnprocessableEntity},
		{"valid PUT", "p7", fence, map[string]any{"artifact_path": "build/app.tar.gz", "method": "PUT"}, http.StatusOK},
	} {
		rec = doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/artifacts/presign", tc.body, map[string]string{
			"Idempotency-Key": tc.key,
			"X-Fence-Token":   tc.fence,
		})
		if rec.Code != tc.status {
			t.Fatalf("%s: status=%d want %d body=%s", tc.name, rec.Code, tc.status, rec.Body.String())
		}
	}

	// Foreign-pool system cannot see the attempt (404).
	_, otherSysID := env.createSystem(t, domain.SystemOnline)
	otherH := testHandler(t, env, otherSysID)
	rec = doJSON(t, otherH, http.MethodPost, "/v1/node/attempts/"+attemptID+"/artifacts/presign", map[string]any{"artifact_path": "a.tar", "method": "GET"}, map[string]string{
		"Idempotency-Key": "p4",
		"X-Fence-Token":   fence,
	})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("foreign system status=%d want 404 body=%s", rec.Code, rec.Body.String())
	}

	// Invalid presign input maps to 422.
	presigner.fn = func(context.Context, ArtifactPresignRequest) (PresignedArtifact, error) {
		return PresignedArtifact{}, storage.ErrInvalidPresignInput
	}
	rec = doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/artifacts/presign", map[string]any{"artifact_path": "../escape", "method": "GET"}, map[string]string{
		"Idempotency-Key": "p5",
		"X-Fence-Token":   fence,
	})
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("namespace violation status=%d want 422 body=%s", rec.Code, rec.Body.String())
	}
	presigner.fn = nil

	// Broker error translation paths: ErrSecretNotFound -> 404, ErrSecretBindingDenied -> 403, ErrInvalidSecretRef -> 422.
	for _, tc := range []struct {
		name   string
		key    string
		err    error
		status int
	}{
		{"secret not found", "c-notfound", auth.ErrSecretNotFound, http.StatusNotFound},
		{"binding denied", "c-denied", auth.ErrSecretBindingDenied, http.StatusForbidden},
		{"invalid secret ref", "c-invalid", auth.ErrInvalidSecretRef, http.StatusUnprocessableEntity},
	} {
		broker.issueFn = func(context.Context, CredentialRequest) (IssuedCredential, error) {
			return IssuedCredential{}, tc.err
		}
		rec = doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", nil, map[string]string{
			"Idempotency-Key": tc.key,
			"X-Fence-Token":   fence,
		})
		if rec.Code != tc.status {
			t.Fatalf("%s: status=%d want %d body=%s", tc.name, rec.Code, tc.status, rec.Body.String())
		}
	}
}

type testGitHubBrokerAdapter struct {
	broker *auth.GitHubAppBroker
}

func (a testGitHubBrokerAdapter) IssueAttemptToken(ctx context.Context, req CredentialRequest) (IssuedCredential, error) {
	minted, err := a.broker.IssueAttemptToken(ctx, auth.AttemptCredentialRequest{
		AttemptID:   req.AttemptID,
		Repository:  req.Repository,
		SecretRefID: req.SecretRef.ID,
		SecretRef: auth.SecretRef{
			Provider:        string(req.SecretRef.Provider),
			ExternalURI:     req.SecretRef.ExternalURI,
			AllowedBindings: req.SecretRef.AllowedBindings,
		},
		LeaseTTL: req.LeaseTTL,
	})
	if err != nil {
		return IssuedCredential{}, err
	}
	return IssuedCredential{
		SecretRef: minted.SecretRef,
		Token:     minted.Token,
		ExpiresAt: minted.ExpiresAt,
		HandleID:  minted.HandleID,
	}, nil
}

func (a testGitHubBrokerAdapter) LoadAttemptToken(ctx context.Context, attemptID, handleID string) (string, error) {
	return a.broker.LoadAttemptToken(ctx, attemptID, handleID)
}

func (a testGitHubBrokerAdapter) RevokeAttemptToken(ctx context.Context, attemptID string) error {
	return a.broker.RevokeAttemptToken(ctx, attemptID)
}

func (a testGitHubBrokerAdapter) RevokeAttemptHandle(ctx context.Context, attemptID, handleID string) error {
	return a.broker.RevokeAttemptHandle(ctx, attemptID, handleID)
}

func (a testGitHubBrokerAdapter) RevokeAttemptTokenWithOutcome(ctx context.Context, attemptID string) (RevocationOutcome, error) {
	outcome, err := a.broker.RevokeAttemptTokenWithOutcome(ctx, attemptID)
	switch outcome {
	case auth.RevocationOutcomeRevoked:
		return RevocationRevoked, err
	case auth.RevocationOutcomeNoneIssued:
		return RevocationNoneIssued, err
	default:
		return RevocationFailed, err
	}
}

func TestEncryptedRedisLedgerMultiMintMultiReplicaAndZeroPlaintext(t *testing.T) {
	env := newNodeTestEnv(t)
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := string(pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	}))
	secretJSON, _ := json.Marshal(map[string]string{
		"app_id":          "4242",
		"installation_id": "9001",
		"private_key_pem": keyPEM,
	})

	var mu sync.Mutex
	mintSeq := 0
	revokedTokens := map[string]int{}
	failRevokeToken := ""

	githubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/9001/access_tokens":
			mu.Lock()
			mintSeq++
			tok := "ephemeral_secret_token_" + strconv.Itoa(mintSeq)
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      tok,
				"expires_at": env.clock.Now().UTC().Add(time.Hour).Format(time.RFC3339),
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/installation/token":
			tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			mu.Lock()
			fail := tok == failRevokeToken
			if !fail {
				revokedTokens[tok]++
			}
			mu.Unlock()
			if fail {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer githubSrv.Close()

	resolver, err := auth.NewResolver(auth.ResolverConfig{
		Custom: []auth.Backend{auth.BackendFunc{
			Name: "env",
			Fn: func(_ context.Context, uri string) ([]byte, error) {
				switch uri {
				case "GH_APP_SECRET":
					return secretJSON, nil
				case "LEDGER_KEY":
					return []byte("0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20"), nil
				default:
					return nil, auth.ErrSecretNotFound
				}
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}

	handleStore, err := redisstore.NewCredentialHandleStore(env.svc.deps.Slots, redisstore.Pin{})
	if err != nil {
		t.Fatal(err)
	}
	newBroker := func() testGitHubBrokerAdapter {
		b, err := auth.NewGitHubAppBroker(auth.GitHubAppBrokerConfig{
			Resolver:         resolver,
			APIBaseURL:       githubSrv.URL,
			Binding:          "attempt_git",
			Version:          "test",
			Timeout:          time.Second,
			MaxResponseBytes: 4096,
			Clock:            env.clock.Now,
			HandleStore:      handleStore,
			HandleKeyRef: auth.SecretRef{
				Provider:        "env",
				ExternalURI:     "LEDGER_KEY",
				AllowedBindings: []string{"attempt_git"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return testGitHubBrokerAdapter{broker: b}
	}

	// Replica A mints two tokens with distinct Idempotency-Key values.
	brokerA := newBroker()
	brokerB := newBroker()
	env.svc.deps.Credentials = brokerA

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-a", "untrusted", true, []string{"attempt_git"})
	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)

	h := testHandler(t, env, sysID)
	claimRec := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "claim-ledger"})
	if claimRec.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", claimRec.Code, claimRec.Body.String())
	}
	var att Attempt
	_ = json.Unmarshal(claimRec.Body.Bytes(), &att)
	fence := strconv.FormatInt(att.FenceToken, 10)

	rec1 := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", nil, map[string]string{
		"Idempotency-Key": "cred-k1",
		"X-Fence-Token":   fence,
	})
	if rec1.Code != http.StatusOK {
		t.Fatalf("mint 1 status=%d body=%s", rec1.Code, rec1.Body.String())
	}
	var cred1 IssuedCredential
	_ = json.Unmarshal(rec1.Body.Bytes(), &cred1)

	// Replaying cred-k1 returns the exact same token without minting a new one.
	replay1 := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", nil, map[string]string{
		"Idempotency-Key": "cred-k1",
		"X-Fence-Token":   fence,
	})
	if replay1.Code != http.StatusOK || replay1.Body.String() != rec1.Body.String() {
		t.Fatalf("replay status=%d body=%s, want %s", replay1.Code, replay1.Body.String(), rec1.Body.String())
	}

	// Second mint with distinct Idempotency-Key mints a second token.
	rec2 := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", nil, map[string]string{
		"Idempotency-Key": "cred-k2",
		"X-Fence-Token":   fence,
	})
	if rec2.Code != http.StatusOK {
		t.Fatalf("mint 2 status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	var cred2 IssuedCredential
	_ = json.Unmarshal(rec2.Body.Bytes(), &cred2)
	if cred1.Token == cred2.Token {
		t.Fatalf("expected distinct tokens for distinct idempotency keys, got %q", cred1.Token)
	}

	// Inspect ALL Redis keys under {tenant:node-test}:idem:* and {tenant:cred}:handles:*
	// and confirm ZERO plaintext token bytes exist anywhere in Redis.
	env.fake.mu.Lock()
	sawIdem := false
	sawHandles := false
	for k, hash := range env.fake.db {
		if strings.HasPrefix(k, "{tenant:node-test}:idem:") {
			sawIdem = true
		}
		if strings.HasPrefix(k, "{tenant:cred}:handles:") {
			sawHandles = true
		}
		for field, val := range hash {
			if strings.Contains(val, cred1.Token) || strings.Contains(val, cred2.Token) {
				env.fake.mu.Unlock()
				t.Fatalf("plaintext token leaked in Redis key %s field %s: %s", k, field, val)
			}
		}
	}
	env.fake.mu.Unlock()
	if !sawIdem || !sawHandles {
		t.Fatalf("expected both idem (%v) and handles (%v) keys in Redis", sawIdem, sawHandles)
	}

	// Switch to Replica B (separate GitHubAppBroker sharing the same Redis store).
	// Inject 500 on cred2 during completion: cred1 must be revoked & removed,
	// cred2 retained in Redis, credRevokeErrors incremented, and revocation_failed emitted.
	env.svc.deps.Credentials = brokerB
	mu.Lock()
	failRevokeToken = cred2.Token
	mu.Unlock()

	compRec := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/complete", map[string]any{
		"exit_code":     0,
		"completion_id": attemptID + ":done",
	}, map[string]string{
		"Idempotency-Key": "complete-ledger",
		"X-Fence-Token":   fence,
	})
	if compRec.Code != http.StatusOK {
		t.Fatalf("complete must remain non-blocking on revocation failure: status=%d body=%s", compRec.Code, compRec.Body.String())
	}
	if okCount, failCount := env.svc.CredentialRevocationCounts(); okCount != 0 || failCount != 1 {
		t.Fatalf("revocation counts=(%d,%d), want (0,1)", okCount, failCount)
	}
	// Verify cred2's handle is still retained in Redis while cred1's handle was deleted.
	handlesKey, err := redisstore.CredentialHandlesKey(attemptID)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.mu.Lock()
	retainedCount := len(env.fake.db[handlesKey])
	env.fake.mu.Unlock()
	if retainedCount != 1 {
		t.Fatalf("expected 1 retained failed handle in %s, got %d", handlesKey, retainedCount)
	}
	// Verify audit event attempt.credentials.revocation_failed was emitted (and NOT revoked).
	shard := env.svc.shardFor(attemptID)
	outboxKey, err := redisstore.OutboxItemsKey(int(shard))
	if err != nil {
		t.Fatal(err)
	}
	sawFailedEvent := false
	sawRevokedEvent := false
	env.fake.mu.Lock()
	for _, rawEv := range env.fake.db[outboxKey] {
		if strings.Contains(rawEv, "attempt.credentials.revocation_failed") && strings.Contains(rawEv, attemptID) {
			sawFailedEvent = true
		}
		if strings.Contains(rawEv, "attempt.credentials.revoked") && strings.Contains(rawEv, attemptID) {
			sawRevokedEvent = true
		}
	}
	env.fake.mu.Unlock()
	if !sawFailedEvent || sawRevokedEvent {
		t.Fatalf("audit events: failed=%v revoked=%v, want (true,false)", sawFailedEvent, sawRevokedEvent)
	}

	// Clearing the injected 500 allows Replica B to revoke the retained handle on retry.
	mu.Lock()
	failRevokeToken = ""
	mu.Unlock()
	outcome, err := brokerB.RevokeAttemptTokenWithOutcome(context.Background(), attemptID)
	if err != nil || outcome != RevocationRevoked {
		t.Fatalf("retry RevokeAttemptTokenWithOutcome=(%q,%v), want (revoked,nil)", outcome, err)
	}
	mu.Lock()
	if revokedTokens[cred1.Token] != 1 || revokedTokens[cred2.Token] != 1 {
		mu.Unlock()
		t.Fatalf("revokedTokens=%v, want both cred1 and cred2 revoked once", revokedTokens)
	}
	mu.Unlock()

	// Completing an attempt with NO minted credentials must NOT emit a false-positive
	// attempt.credentials.revoked event or increment credRevokeOK.
	attemptNoCred := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptNoCred, jobID)
	claimNoCred := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptNoCred}, map[string]string{"Idempotency-Key": "claim-nocred"})
	var attNoCred Attempt
	_ = json.Unmarshal(claimNoCred.Body.Bytes(), &attNoCred)
	compNoCred := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptNoCred+"/complete", map[string]any{
		"exit_code":     0,
		"completion_id": attemptNoCred + ":done",
	}, map[string]string{
		"Idempotency-Key": "complete-nocred",
		"X-Fence-Token":   strconv.FormatInt(attNoCred.FenceToken, 10),
	})
	if compNoCred.Code != http.StatusOK {
		t.Fatalf("complete no-cred status=%d body=%s", compNoCred.Code, compNoCred.Body.String())
	}
	if okCount, failCount := env.svc.CredentialRevocationCounts(); okCount != 0 || failCount != 1 {
		t.Fatalf("no-cred completion changed revocation counts to (%d,%d), want (0,1)", okCount, failCount)
	}
	shardNoCred := env.svc.shardFor(attemptNoCred)
	outboxNoCredKey, _ := redisstore.OutboxItemsKey(int(shardNoCred))
	env.fake.mu.Lock()
	for _, rawEv := range env.fake.db[outboxNoCredKey] {
		if strings.Contains(rawEv, attemptNoCred) && strings.Contains(rawEv, "attempt.credentials.") {
			env.fake.mu.Unlock()
			t.Fatalf("unexpected credential audit event for attempt without minted tokens: %s", rawEv)
		}
	}
	env.fake.mu.Unlock()
}

func TestIssueCredentialsPreservesIdempotencyWithoutHandleIDOrLoader(t *testing.T) {
	env := newNodeTestEnv(t)
	var mints atomic.Int32
	broker := &stubCredentialBroker{
		issueFn: func(_ context.Context, req CredentialRequest) (IssuedCredential, error) {
			n := mints.Add(1)
			return IssuedCredential{
				SecretRef: req.SecretRef.ID,
				Token:     "tok-no-handle-" + strconv.Itoa(int(n)),
				ExpiresAt: env.clock.Now().UTC().Add(req.LeaseTTL),
				HandleID:  "",
			}, nil
		},
	}
	env.svc.deps.Credentials = broker

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-a", "untrusted", true, []string{"attempt_git"})
	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)

	h := testHandler(t, env, sysID)
	claimRec := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "claim-empty-hdl"})
	if claimRec.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", claimRec.Code, claimRec.Body.String())
	}
	var att Attempt
	_ = json.Unmarshal(claimRec.Body.Bytes(), &att)
	fence := strconv.FormatInt(att.FenceToken, 10)

	rec1 := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", nil, map[string]string{
		"Idempotency-Key": "cred-empty-hdl",
		"X-Fence-Token":   fence,
	})
	if rec1.Code != http.StatusOK {
		t.Fatalf("first mint status=%d body=%s", rec1.Code, rec1.Body.String())
	}

	// Repeating the same Idempotency-Key must preserve idempotency (fail closed
	// with 409 Conflict when the handle cannot be loaded) and never mint a second
	// token or persist plaintext tokens in Redis.
	rec2 := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", nil, map[string]string{
		"Idempotency-Key": "cred-empty-hdl",
		"X-Fence-Token":   fence,
	})
	if rec2.Code != http.StatusConflict {
		t.Fatalf("repeat call with unresolvable empty handle_id status=%d want 409 body=%s", rec2.Code, rec2.Body.String())
	}
	if mints.Load() != 1 {
		t.Fatalf("mints=%d, want 1 (retry must not mint a fresh token)", mints.Load())
	}

	// Verify a broker without CredentialHandleLoader also records idempotency
	// without plaintext tokens and fails closed on retry instead of minting twice.
	var legacyMints atomic.Int32
	legacy := &legacyOnlyCredentialBroker{}
	env.svc.deps.Credentials = &legacyCountingBroker{inner: legacy, mints: &legacyMints}
	rec3 := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", nil, map[string]string{
		"Idempotency-Key": "cred-no-loader",
		"X-Fence-Token":   fence,
	})
	if rec3.Code != http.StatusOK {
		t.Fatalf("legacy first mint status=%d body=%s", rec3.Code, rec3.Body.String())
	}
	rec4 := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", nil, map[string]string{
		"Idempotency-Key": "cred-no-loader",
		"X-Fence-Token":   fence,
	})
	if rec4.Code != http.StatusConflict {
		t.Fatalf("legacy repeat call status=%d want 409 body=%s", rec4.Code, rec4.Body.String())
	}
	if legacyMints.Load() != 1 {
		t.Fatalf("legacy mints=%d, want 1", legacyMints.Load())
	}

	env.fake.mu.Lock()
	defer env.fake.mu.Unlock()
	for k, hash := range env.fake.db {
		if !strings.HasPrefix(k, "{tenant:node-test}:idem:") {
			continue
		}
		for field, val := range hash {
			if strings.Contains(val, "tok-no-handle-") || strings.Contains(val, "legacy-broker-tok-") {
				t.Fatalf("plaintext token leaked in Redis key %s field %s: %s", k, field, val)
			}
		}
	}
}

type legacyCountingBroker struct {
	inner *legacyOnlyCredentialBroker
	mints *atomic.Int32
}

func (b *legacyCountingBroker) IssueAttemptToken(ctx context.Context, req CredentialRequest) (IssuedCredential, error) {
	b.mints.Add(1)
	return b.inner.IssueAttemptToken(ctx, req)
}

func (b *legacyCountingBroker) RevokeAttemptToken(ctx context.Context, attemptID string) error {
	return b.inner.RevokeAttemptToken(ctx, attemptID)
}

func TestIssueCredentialsCompensatingRevokeOnReceiptPersistFailure(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-a", "untrusted", true, []string{"attempt_git"})
	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)

	h := testHandler(t, env, sysID)
	claimRec := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "claim-comp-rev"})
	if claimRec.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", claimRec.Code, claimRec.Body.String())
	}
	var att Attempt
	_ = json.Unmarshal(claimRec.Body.Bytes(), &att)

	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		revokeCalls    atomic.Int32
		revokeCtxErr   error
		revokeDeadline bool
	)
	env.svc.deps.Credentials = &stubCredentialBroker{
		issueFn: func(_ context.Context, req CredentialRequest) (IssuedCredential, error) {
			// Cancel caller context immediately after minting so persistCredentialIdemReceipt fails.
			cancel()
			return IssuedCredential{
				SecretRef: req.SecretRef.ID,
				Token:     "tok-persist-fail",
				ExpiresAt: env.clock.Now().UTC().Add(req.LeaseTTL),
				HandleID:  "hdl_persist_fail",
			}, nil
		},
		revokeFn: func(ctx context.Context, gotAttemptID string) error {
			if gotAttemptID != attemptID {
				t.Errorf("compensating revoke attemptID=%q, want %q", gotAttemptID, attemptID)
			}
			revokeCtxErr = ctx.Err()
			_, revokeDeadline = ctx.Deadline()
			revokeCalls.Add(1)
			return nil
		},
	}

	_, _, _, err := env.svc.IssueAttemptCredentials(reqCtx, sysID, attemptID, att.FenceToken, "cred-persist-fail", nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("IssueAttemptCredentials err=%v, want context.Canceled", err)
	}
	if revokeCalls.Load() != 1 {
		t.Fatalf("compensating revoke calls=%d, want 1", revokeCalls.Load())
	}
	if revokeCtxErr != nil {
		t.Fatalf("compensating revoke received cancelled ctx: %v", revokeCtxErr)
	}
	if !revokeDeadline {
		t.Fatal("compensating revoke context must have a bounded deadline")
	}
}

type legacyOnlyCredentialBroker struct {
	revoked []string
}

func (b *legacyOnlyCredentialBroker) IssueAttemptToken(_ context.Context, req CredentialRequest) (IssuedCredential, error) {
	return IssuedCredential{
		SecretRef: req.SecretRef.ID,
		Token:     "legacy-broker-tok-" + req.AttemptID,
		ExpiresAt: time.UnixMilli(1700000000000).UTC().Add(req.LeaseTTL),
	}, nil
}

func (b *legacyOnlyCredentialBroker) RevokeAttemptToken(_ context.Context, attemptID string) error {
	b.revoked = append(b.revoked, attemptID)
	return nil
}

func TestLegacyDynamicCredentialBrokerCompatibility(t *testing.T) {
	env := newNodeTestEnv(t)
	var broker DynamicCredentialBroker = &legacyOnlyCredentialBroker{}
	env.svc.deps.Credentials = broker

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-a", "untrusted", true, []string{"attempt_git"})
	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)

	h := testHandler(t, env, sysID)
	claimRec := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "claim-legacy"})
	var att Attempt
	_ = json.Unmarshal(claimRec.Body.Bytes(), &att)
	fence := strconv.FormatInt(att.FenceToken, 10)

	rec := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/credentials", nil, map[string]string{
		"Idempotency-Key": "cred-legacy",
		"X-Fence-Token":   fence,
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("issue legacy broker status=%d body=%s", rec.Code, rec.Body.String())
	}
	compRec := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attemptID+"/complete", map[string]any{
		"exit_code":     0,
		"completion_id": attemptID + ":done",
	}, map[string]string{
		"Idempotency-Key": "complete-legacy",
		"X-Fence-Token":   fence,
	})
	if compRec.Code != http.StatusOK {
		t.Fatalf("complete legacy broker status=%d body=%s", compRec.Code, compRec.Body.String())
	}
	legacy := broker.(*legacyOnlyCredentialBroker)
	if len(legacy.revoked) != 1 || legacy.revoked[0] != attemptID {
		t.Fatalf("legacy revoked=%v, want [%s]", legacy.revoked, attemptID)
	}
	if okCount, failCount := env.svc.CredentialRevocationCounts(); okCount != 1 || failCount != 0 {
		t.Fatalf("legacy revocation counts=(%d,%d), want (1,0)", okCount, failCount)
	}
}

func TestReplayIssuedCredentialWithoutHandleID(t *testing.T) {
	env := newNodeTestEnv(t)
	broker := &stubCredentialBroker{
		handles: map[string]string{
			"att_handleless:": "handleless-loader-token",
		},
	}
	env.svc.deps.Credentials = broker

	expiresAt := env.clock.Now().UTC().Add(5 * time.Minute)
	// 1. Pre-ledger legacy receipt containing token and no handle_id replays cleanly.
	legacyBody, _ := json.Marshal(map[string]any{
		"secret_ref": "sec_01",
		"token":      "legacy-replayed-token",
		"expires_at": expiresAt,
	})
	got, status, body, err := env.svc.replayIssuedCredential(context.Background(), "att_legacy_replay", redisstore.IdempotencyRecord{
		StatusCode: http.StatusOK,
		Body:       legacyBody,
	})
	if err != nil || status != http.StatusOK || got.Token != "legacy-replayed-token" || !strings.Contains(string(body), "legacy-replayed-token") {
		t.Fatalf("legacy replay=(%+v,%d,%s,%v)", got, status, string(body), err)
	}

	// 2. Receipt with empty handle_id and no inline token resolves via CredentialHandleLoader.
	handlelessBody, _ := json.Marshal(map[string]any{
		"secret_ref": "sec_01",
		"expires_at": expiresAt,
	})
	got, status, _, err = env.svc.replayIssuedCredential(context.Background(), "att_handleless", redisstore.IdempotencyRecord{
		StatusCode: http.StatusOK,
		Body:       handlelessBody,
	})
	if err != nil || status != http.StatusOK || got.Token != "handleless-loader-token" {
		t.Fatalf("handleless loader replay=(%+v,%d,%v)", got, status, err)
	}

	// 3. Receipt with empty handle_id, no inline token, and missing loader handle returns ErrConflict.
	_, _, _, err = env.svc.replayIssuedCredential(context.Background(), "att_missing", redisstore.IdempotencyRecord{
		StatusCode: http.StatusOK,
		Body:       handlelessBody,
	})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("missing handleless replay err=%v, want ErrConflict", err)
	}
}

type errorLoaderBroker struct {
	stubCredentialBroker
	loadErr error
}

func (b *errorLoaderBroker) LoadAttemptToken(_ context.Context, _, _ string) (string, error) {
	return "", b.loadErr
}

func TestResolveReplayedTokenPropagatesLoaderErrors(t *testing.T) {
	env := newNodeTestEnv(t)
	storageErr := errors.New("valkey read timeout")
	env.svc.deps.Credentials = &errorLoaderBroker{loadErr: storageErr}

	expiresAt := env.clock.Now().UTC().Add(5 * time.Minute)
	body, _ := json.Marshal(map[string]any{
		"secret_ref": "sec_01",
		"expires_at": expiresAt,
		"handle_id":  "hdl_01",
	})
	_, _, _, err := env.svc.replayIssuedCredential(context.Background(), "att_loader_err", redisstore.IdempotencyRecord{
		StatusCode: http.StatusOK,
		Body:       body,
	})
	if !errors.Is(err, storageErr) {
		t.Fatalf("replayIssuedCredential storage err=%v, want %v", err, storageErr)
	}
	if errors.Is(err, ErrConflict) {
		t.Fatalf("storage error must not be masked as ErrConflict: %v", err)
	}
}

type interceptIssueBroker struct {
	testGitHubBrokerAdapter
	onIssue func(IssuedCredential)
}

func (b *interceptIssueBroker) IssueAttemptToken(ctx context.Context, req CredentialRequest) (IssuedCredential, error) {
	issued, err := b.testGitHubBrokerAdapter.IssueAttemptToken(ctx, req)
	if err == nil && b.onIssue != nil {
		b.onIssue(issued)
	}
	return issued, err
}

func TestIssueCredentialsCompensatingRevokeScopesToFailedHandleOnly(t *testing.T) {
	env := newNodeTestEnv(t)
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	keyPEM := string(pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(key),
	}))

	var (
		mu            sync.Mutex
		mintSeq       int
		revokedTokens = map[string]int{}
	)
	githubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/app/installations/88/access_tokens":
			mu.Lock()
			mintSeq++
			tok := "ghs_scoped_comp_" + strconv.Itoa(mintSeq)
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"token":      tok,
				"expires_at": env.clock.Now().UTC().Add(time.Hour).Format(time.RFC3339),
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/installation/token":
			tok := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
			mu.Lock()
			revokedTokens[tok]++
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer githubSrv.Close()

	secretJSON, _ := json.Marshal(map[string]string{
		"app_id":          "42",
		"installation_id": "88",
		"private_key_pem": keyPEM,
	})
	resolver, err := auth.NewResolver(auth.ResolverConfig{
		Custom: []auth.Backend{auth.BackendFunc{
			Name: "env",
			Fn: func(_ context.Context, uri string) ([]byte, error) {
				switch uri {
				case "GH_APP_SECRET":
					return secretJSON, nil
				case "LEDGER_KEY":
					return []byte(strings.Repeat("ef", 32)), nil
				default:
					return nil, auth.ErrSecretNotFound
				}
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	handleStore, err := redisstore.NewCredentialHandleStore(env.svc.deps.Slots, env.svc.cfg.WritePin)
	if err != nil {
		t.Fatal(err)
	}
	ghBroker, err := auth.NewGitHubAppBroker(auth.GitHubAppBrokerConfig{
		Resolver:         resolver,
		APIBaseURL:       githubSrv.URL,
		Binding:          "attempt_git",
		Version:          "test",
		Timeout:          time.Second,
		MaxResponseBytes: 4096,
		Clock:            env.clock.Now,
		HandleStore:      handleStore,
		HandleKeyRef: auth.SecretRef{
			Provider:        "env",
			ExternalURI:     "LEDGER_KEY",
			AllowedBindings: []string{"attempt_git"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	req2Ctx, cancelReq2 := context.WithCancel(context.Background())
	defer cancelReq2()
	var minted2 IssuedCredential
	var cancelNext atomic.Bool
	env.svc.deps.Credentials = &interceptIssueBroker{
		testGitHubBrokerAdapter: testGitHubBrokerAdapter{broker: ghBroker},
		onIssue: func(issued IssuedCredential) {
			if cancelNext.Load() {
				minted2 = issued
				cancelReq2()
			}
		},
	}

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-a", "untrusted", true, []string{"attempt_git"})
	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)

	h := testHandler(t, env, sysID)
	claimRec := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "claim-scoped-comp"})
	var att Attempt
	_ = json.Unmarshal(claimRec.Body.Bytes(), &att)

	// Mint #1 succeeds and persists its handle + receipt.
	cred1, status, _, err := env.svc.IssueAttemptCredentials(context.Background(), sysID, attemptID, att.FenceToken, "cred-scoped-1", nil)
	if err != nil || status != http.StatusOK {
		t.Fatalf("first mint=(%+v,%d,%v)", cred1, status, err)
	}

	// Mint #2 fails while persisting its idempotency receipt; compensation must
	// revoke ONLY cred2's handle and leave cred1 intact and replayable.
	cancelNext.Store(true)
	_, _, _, err = env.svc.IssueAttemptCredentials(req2Ctx, sysID, attemptID, att.FenceToken, "cred-scoped-2", nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("second mint err=%v, want context.Canceled", err)
	}
	cancelNext.Store(false)

	mu.Lock()
	rev1 := revokedTokens[cred1.Token]
	rev2 := revokedTokens[minted2.Token]
	mu.Unlock()
	if rev2 != 1 {
		t.Fatalf("failed mint token %q revoked=%d times, want 1", minted2.Token, rev2)
	}
	if rev1 != 0 {
		t.Fatalf("earlier valid token %q was collaterally revoked (%d times), want 0", cred1.Token, rev1)
	}

	// Replaying cred-scoped-1 must still load cred1 from the ledger cleanly.
	replayed1, status, _, err := env.svc.IssueAttemptCredentials(context.Background(), sysID, attemptID, att.FenceToken, "cred-scoped-1", nil)
	if err != nil || status != http.StatusOK || replayed1.Token != cred1.Token {
		t.Fatalf("replay cred1=(%+v,%d,%v), want token %q", replayed1, status, err, cred1.Token)
	}

	// Completing the attempt revokes cred1.
	env.svc.revokeAttemptCredentials(context.Background(), att, "attempt_completed")
	mu.Lock()
	defer mu.Unlock()
	if revokedTokens[cred1.Token] != 1 {
		t.Fatalf("cred1 revoked after completion=%d, want 1", revokedTokens[cred1.Token])
	}
}

type outcomeReporterBroker struct {
	stubCredentialBroker
	outcome RevocationOutcome
	err     error
}

func (b *outcomeReporterBroker) RevokeAttemptTokenWithOutcome(_ context.Context, _ string) (RevocationOutcome, error) {
	return b.outcome, b.err
}

func TestRevokeAttemptCredentialsNoneIssuedAndAuditOutcomeAgreement(t *testing.T) {
	env := newNodeTestEnv(t)
	var logBuf bytes.Buffer
	env.svc.cfg.Logger = slog.New(slog.NewJSONHandler(&logBuf, nil))

	sysID := env.id(t, domain.KindSystem)
	att := Attempt{ID: env.id(t, domain.KindAttempt), JobID: env.id(t, domain.KindJob), SystemID: sysID}
	// 1. (RevocationNoneIssued, nil) is a clean no-op with no audit event.
	env.svc.deps.Credentials = &outcomeReporterBroker{outcome: RevocationNoneIssued, err: nil}
	env.svc.revokeAttemptCredentials(context.Background(), att, "attempt_completed")
	if okCount, failCount := env.svc.CredentialRevocationCounts(); okCount != 0 || failCount != 0 {
		t.Fatalf("none_issued counts=(%d,%d), want (0,0)", okCount, failCount)
	}
	if logBuf.Len() != 0 {
		t.Fatalf("unexpected log for none_issued: %s", logBuf.String())
	}

	// 2. (RevocationNoneIssued, non-nil err) logs and audits the reporter's actual outcome.
	attErr := Attempt{ID: env.id(t, domain.KindAttempt), JobID: env.id(t, domain.KindJob), SystemID: sysID}
	env.svc.deps.Credentials = &outcomeReporterBroker{
		outcome: RevocationNoneIssued,
		err:     errors.New("ledger list failed"),
	}
	env.svc.revokeAttemptCredentials(context.Background(), attErr, "attempt_completed")
	if okCount, failCount := env.svc.CredentialRevocationCounts(); okCount != 0 || failCount != 1 {
		t.Fatalf("error counts=(%d,%d), want (0,1)", okCount, failCount)
	}
	if !strings.Contains(logBuf.String(), `"outcome":"none_issued"`) {
		t.Fatalf("warning log missing reporter outcome none_issued: %s", logBuf.String())
	}

	shard := env.svc.shardFor(attErr.ID)
	outboxKey, err := redisstore.OutboxItemsKey(int(shard))
	if err != nil {
		t.Fatal(err)
	}
	foundMatchingAudit := false
	env.fake.mu.Lock()
	for _, rawEv := range env.fake.db[outboxKey] {
		if strings.Contains(rawEv, "attempt.credentials.revocation_failed") && strings.Contains(rawEv, attErr.ID) {
			if !strings.Contains(rawEv, `"outcome":"none_issued"`) {
				env.fake.mu.Unlock()
				t.Fatalf("audit event outcome disagreed with log: %s", rawEv)
			}
			foundMatchingAudit = true
		}
	}
	env.fake.mu.Unlock()
	if !foundMatchingAudit {
		t.Fatalf("expected revocation_failed audit event for %s with outcome none_issued", attErr.ID)
	}
}

func TestPresignArtifactIndexesPutWithRetentionAndSkipsGet(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-art", "trusted", true, []string{"github-app"})
	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	h := testHandler(t, env, sysID)
	claimRec := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "claim-art"})
	if claimRec.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", claimRec.Code, claimRec.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(claimRec.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}

	env.svc.deps.Presigner = &stubArtifactPresigner{
		fn: func(_ context.Context, req ArtifactPresignRequest) (PresignedArtifact, error) {
			return PresignedArtifact{
				URL:        "https://s3.local/bucket/trusted/" + req.TenantID + "/" + req.ArtifactPath,
				ExpiresAt:  env.clock.Now().UTC().Add(5 * time.Minute),
				StorageKey: "trusted/" + req.TenantID + "/" + req.ArtifactPath,
			}, nil
		},
	}

	artKey, err := redisstore.PoolAttemptArtifactsKey(poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	var pexpireTTL string
	env.fake.onCommand = func(args []string) {
		if len(args) >= 3 && strings.ToUpper(args[0]) == "PEXPIRE" && args[1] == artKey {
			pexpireTTL = args[2]
		}
	}

	// GET presign must not index anything.
	_, status, _, err := env.svc.PresignArtifact(context.Background(), sysID, attemptID, att.FenceToken, "reports/read-only.xml", http.MethodGet, "idem-get-1", []byte(`{"artifact_path":"reports/read-only.xml","method":"GET"}`))
	if err != nil || status != http.StatusOK {
		t.Fatalf("GET presign=(%d,%v), want 200", status, err)
	}
	env.fake.mu.Lock()
	getEntries := len(env.fake.db[artKey])
	env.fake.mu.Unlock()
	if getEntries != 0 {
		t.Fatalf("GET presign indexed %d entries, want 0", getEntries)
	}

	// PUT presign must index metadata under {pool:<pid>}:att:<aid>:artifacts with LogRetentionTTL.
	_, status, rawBody, err := env.svc.PresignArtifact(context.Background(), sysID, attemptID, att.FenceToken, "reports/junit.xml", http.MethodPut, "idem-put-1", []byte(`{"artifact_path":"reports/junit.xml","method":"PUT"}`))
	if err != nil || status != http.StatusOK {
		t.Fatalf("PUT presign=(%d,%v), want 200", status, err)
	}
	if strings.Contains(string(rawBody), "storage_key") {
		t.Fatalf("wire response must not expose internal storage_key: %s", string(rawBody))
	}
	wantTTL := strconv.FormatInt(env.svc.cfg.LogRetentionTTL.Milliseconds(), 10)
	if pexpireTTL != wantTTL {
		t.Fatalf("PEXPIRE ttl=%q, want %q", pexpireTTL, wantTTL)
	}
	env.fake.mu.Lock()
	rawRec, ok := env.fake.db[artKey]["reports/junit.xml"]
	env.fake.mu.Unlock()
	if !ok {
		t.Fatalf("expected artifact index entry under %s", artKey)
	}
	var rec redisstore.AttemptArtifactRecord
	if err := json.Unmarshal([]byte(rawRec), &rec); err != nil {
		t.Fatalf("unmarshal artifact record: %v", err)
	}
	if rec.ArtifactPath != "reports/junit.xml" ||
		rec.StorageKey != "trusted/tenant-art/reports/junit.xml" ||
		rec.JobID != jobID ||
		rec.TenantID != "tenant-art" ||
		rec.TrustTier != "trusted" ||
		!rec.RecordedAt.Equal(env.clock.Now().UTC()) {
		t.Fatalf("unexpected artifact record: %+v", rec)
	}
}
