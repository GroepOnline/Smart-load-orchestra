package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

type stubCredentialBroker struct {
	issueFn  func(ctx context.Context, req CredentialRequest) (IssuedCredential, error)
	revokeFn func(ctx context.Context, attemptID string) error
	revoked  []string
}

func (b *stubCredentialBroker) IssueAttemptToken(ctx context.Context, req CredentialRequest) (IssuedCredential, error) {
	if b.issueFn != nil {
		return b.issueFn(ctx, req)
	}
	return IssuedCredential{
		SecretRef: req.SecretRef.ID,
		Token:     "ephemeral-tok-" + req.AttemptID,
		ExpiresAt: time.UnixMilli(1700000000000).UTC().Add(req.LeaseTTL),
	}, nil
}

func (b *stubCredentialBroker) RevokeAttemptToken(ctx context.Context, attemptID string) error {
	b.revoked = append(b.revoked, attemptID)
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
	if issued.SecretRef != secID || issued.Token != "ephemeral-tok-"+attemptID || issued.ExpiresAt.IsZero() {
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
