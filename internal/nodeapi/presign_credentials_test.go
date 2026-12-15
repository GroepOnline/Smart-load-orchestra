package nodeapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	nodehttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/node"
)

type presignCredFixture struct {
	env          *nodeTestEnv
	handler      http.Handler
	poolID       string
	sysID        string
	jobID        string
	attemptID    string
	fence        string
	fenceNum     int64
	sourceID     string
	profileID    string
	sourceSecID  string
	cacheStoreID string
	cacheSecID   string
	secretRoot   string
	rawGitToken  string
	rawS3Secret  string
	resolver     *auth.Resolver
}

func setupPresignCredFixture(t *testing.T, trustTier string, presignTTLSec int64, allowProfileSecret bool, sourceBindings, storageBindings []string) *presignCredFixture {
	t.Helper()
	env := newNodeTestEnv(t)
	secretRoot := t.TempDir()
	rawGitToken := "tok_ephemeral_test_token_value_99"
	rawS3Secret := `{"access_key_id":"TESTKEYID00000000001","secret_access_key":"test-secret-access-key-value-00000000001"}`
	if err := os.WriteFile(filepath.Join(secretRoot, "git-token"), []byte(rawGitToken+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secretRoot, "s3-creds"), []byte(rawS3Secret), 0o600); err != nil {
		t.Fatal(err)
	}
	resolver, err := auth.NewResolver(auth.ResolverConfig{
		FileRoot:       secretRoot,
		MaxSecretBytes: 65536,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resolver.Close() })

	credIssuer, err := NewEntityCredentialIssuer(env.entities, resolver, "node", env.clock)
	if err != nil {
		t.Fatal(err)
	}
	presigner, err := NewCacheStorePresigner(CacheStorePresignerConfig{
		Entities:      env.entities,
		Resolver:      resolver,
		SecretBinding: "storage",
		Region:        "us-east-1",
		UsePathStyle:  true,
		Version:       "1.0.0",
		ScanPageLimit: 20,
		Clock:         env.clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	env.svc.deps.CredentialIssuer = credIssuer
	env.svc.deps.ArtifactPresigner = presigner

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()

	sourceSecID := env.id(t, domain.KindSecretRef)
	mustCreateEntity(t, env, domain.KindSecretRef, domain.SecretRef{
		Envelope:        domain.Envelope{ID: sourceSecID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Provider:        domain.SecretFile,
		ExternalURI:     "git-token",
		RotationVersion: 1,
		AllowedBindings: sourceBindings,
	})

	cacheSecID := env.id(t, domain.KindSecretRef)
	mustCreateEntity(t, env, domain.KindSecretRef, domain.SecretRef{
		Envelope:        domain.Envelope{ID: cacheSecID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Provider:        domain.SecretFile,
		ExternalURI:     "s3-creds",
		RotationVersion: 1,
		AllowedBindings: storageBindings,
	})

	cacheStoreID := env.id(t, domain.KindCacheStore)
	mustCreateEntity(t, env, domain.KindCacheStore, domain.CacheStore{
		Envelope:        domain.Envelope{ID: cacheStoreID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Endpoint:        "https://s3.example.test",
		Bucket:          "slo-artifacts",
		SecretRef:       cacheSecID,
		PresignTTLSec:   presignTTLSec,
		PartSizeBytes:   5 * 1024 * 1024,
		NamespacePolicy: domain.NamespacePolicy{Trusted: "trusted-ns", Untrusted: "untrusted-ns"},
	})

	sourceID := env.id(t, domain.KindSource)
	mustCreateEntity(t, env, domain.KindSource, domain.Source{
		Envelope:        domain.Envelope{ID: sourceID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TrustTier:       trustTier,
		SecretRef:       sourceSecID,
		CronPriorityCap: 0,
		LabelMapping:    map[string]string{},
	})

	allowedRefs := []string{}
	if allowProfileSecret {
		allowedRefs = []string{sourceSecID}
	}
	profileID := env.id(t, domain.KindExecutionProfile)
	mustCreateEntity(t, env, domain.KindExecutionProfile, domain.ExecutionProfile{
		Envelope:                domain.Envelope{ID: profileID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		PreferredIsolationOrder: []string{"moby-rootless"},
		SpecsByIsolation:        map[string]map[string]any{"moby-rootless": {}},
		DefaultResources:        domain.Resources{CPUMillis: 1000, MemoryBytes: 1024},
		TimeoutSec:              60,
		CachePolicy:             "read_write",
		AllowedSecretRefs:       allowedRefs,
	})

	jobID := env.id(t, domain.KindJob)
	mustCreateEntity(t, env, domain.KindJob, domain.Job{
		Envelope:       domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:       "tenant-alpha",
		PoolID:         poolID,
		SourceID:       sourceID,
		ProfileID:      profileID,
		Priority:       10,
		TrustTier:      trustTier,
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "job-" + jobID,
		State:          domain.JobRunning,
	})

	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	h := testHandler(t, env, sysID)
	claimRec := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "claim-" + attemptID})
	if claimRec.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", claimRec.Code, claimRec.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(claimRec.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}

	return &presignCredFixture{
		env:          env,
		handler:      h,
		poolID:       poolID,
		sysID:        sysID,
		jobID:        jobID,
		attemptID:    attemptID,
		fence:        strconv.FormatInt(att.FenceToken, 10),
		fenceNum:     att.FenceToken,
		sourceID:     sourceID,
		profileID:    profileID,
		sourceSecID:  sourceSecID,
		cacheStoreID: cacheStoreID,
		cacheSecID:   cacheSecID,
		secretRoot:   secretRoot,
		rawGitToken:  rawGitToken,
		rawS3Secret:  rawS3Secret,
		resolver:     resolver,
	}
}

func mustCreateEntity(t *testing.T, env *nodeTestEnv, kind domain.EntityKind, entity any) {
	t.Helper()
	raw, err := json.Marshal(entity)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.entities.Create(context.Background(), kind, raw); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPPresignArtifactSuccessAndCapsTTL(t *testing.T) {
	// CacheStore presign TTL (300s) is larger than running lease TTL (45s), so
	// URL expiration must be capped at the remaining lease time.
	fx := setupPresignCredFixture(t, "trusted", 300, true, []string{"node"}, []string{"storage"})

	rec := doJSON(t, fx.handler, http.MethodPost, "/v1/node/attempts/"+fx.attemptID+"/artifacts/presign",
		map[string]any{"artifact_path": "build/app.tar.gz", "method": "PUT"},
		map[string]string{"Idempotency-Key": "presign-1", "X-Fence-Token": fx.fence})
	if rec.Code != http.StatusOK {
		t.Fatalf("presign status=%d body=%s", rec.Code, rec.Body.String())
	}
	var out nodehttp.Presign
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	parsed, err := url.Parse(out.Url)
	if err != nil {
		t.Fatalf("parse presign URL: %v", err)
	}
	wantPath := "/slo-artifacts/trusted-ns/tenant-alpha/" + fx.jobID + "/" + fx.attemptID + "/build/app.tar.gz"
	if parsed.Path != wantPath {
		t.Fatalf("presign path = %q, want %q", parsed.Path, wantPath)
	}
	if parsed.Query().Get("X-Amz-Expires") != "45" {
		t.Fatalf("X-Amz-Expires = %q, want 45 (capped by lease)", parsed.Query().Get("X-Amz-Expires"))
	}

	// Idempotent replay with the same key returns the same response.
	replay := doJSON(t, fx.handler, http.MethodPost, "/v1/node/attempts/"+fx.attemptID+"/artifacts/presign",
		map[string]any{"artifact_path": "build/app.tar.gz", "method": "PUT"},
		map[string]string{"Idempotency-Key": "presign-1", "X-Fence-Token": fx.fence})
	if replay.Code != http.StatusOK || replay.Body.String() != rec.Body.String() {
		t.Fatalf("replay status=%d body=%s", replay.Code, replay.Body.String())
	}
}

func TestHTTPPresignArtifactRejectsInvalidPathsMethodsAndStaleFence(t *testing.T) {
	fx := setupPresignCredFixture(t, "untrusted", 10, true, []string{"node"}, []string{"storage"})

	// Stale fence -> 409 ERR_FENCE_MISMATCH
	stale := doJSON(t, fx.handler, http.MethodPost, "/v1/node/attempts/"+fx.attemptID+"/artifacts/presign",
		map[string]any{"artifact_path": "dist/a.bin", "method": "GET"},
		map[string]string{"Idempotency-Key": "presign-stale", "X-Fence-Token": strconv.FormatInt(fx.fenceNum+1, 10)})
	if stale.Code != http.StatusConflict || !strings.Contains(stale.Body.String(), "ERR_FENCE_MISMATCH") {
		t.Fatalf("stale fence status=%d body=%s", stale.Code, stale.Body.String())
	}

	// Wrong subject in the same pool -> 403 ERR_SUBJECT_MISMATCH
	otherSys := fx.env.id(t, domain.KindSystem)
	now := fx.env.clock.Now().UTC()
	mustCreateEntity(t, fx.env, domain.KindSystem, domain.System{
		Envelope:           domain.Envelope{ID: otherSys, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		AdapterTypeID:      fx.env.id(t, domain.KindAdapterType),
		PoolID:             fx.poolID,
		Tier:               1,
		Resources:          domain.Resources{CPUMillis: 1000, MemoryBytes: 1024},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"linux"},
		Labels:             []string{"linux"},
		TrustPolicy:        "trusted",
		MaxConcurrency:     1,
		Status:             domain.SystemOnline,
	})
	otherHandler := testHandler(t, fx.env, otherSys)
	wrongSub := doJSON(t, otherHandler, http.MethodPost, "/v1/node/attempts/"+fx.attemptID+"/artifacts/presign",
		map[string]any{"artifact_path": "dist/a.bin", "method": "GET"},
		map[string]string{"Idempotency-Key": "presign-other", "X-Fence-Token": fx.fence})
	if wrongSub.Code != http.StatusForbidden || !strings.Contains(wrongSub.Body.String(), "ERR_SUBJECT_MISMATCH") {
		t.Fatalf("wrong subject status=%d body=%s", wrongSub.Code, wrongSub.Body.String())
	}

	// Traversal, empty path, control char, invalid method -> 422 ERR_UNPROCESSABLE
	badBodies := []map[string]any{
		{"artifact_path": "../escape.bin", "method": "GET"},
		{"artifact_path": "a/../b.bin", "method": "PUT"},
		{"artifact_path": "", "method": "GET"},
		{"artifact_path": "a\x00b", "method": "PUT"},
		{"artifact_path": "a\nb", "method": "PUT"},
		{"artifact_path": "ok.bin", "method": "DELETE"},
	}
	for i, body := range badBodies {
		rec := doJSON(t, fx.handler, http.MethodPost, "/v1/node/attempts/"+fx.attemptID+"/artifacts/presign",
			body, map[string]string{"Idempotency-Key": "presign-bad-" + strconv.Itoa(i), "X-Fence-Token": fx.fence})
		if rec.Code != http.StatusUnprocessableEntity || !strings.Contains(rec.Body.String(), "ERR_UNPROCESSABLE") {
			t.Fatalf("case %d (%v): status=%d body=%s", i, body, rec.Code, rec.Body.String())
		}
	}

	// Smaller CacheStore TTL (10s < 45s lease) is respected for untrusted tier.
	okRec := doJSON(t, fx.handler, http.MethodPost, "/v1/node/attempts/"+fx.attemptID+"/artifacts/presign",
		map[string]any{"artifact_path": "out.bin", "method": "GET"},
		map[string]string{"Idempotency-Key": "presign-untrusted", "X-Fence-Token": fx.fence})
	if okRec.Code != http.StatusOK {
		t.Fatalf("untrusted presign status=%d body=%s", okRec.Code, okRec.Body.String())
	}
	var out nodehttp.Presign
	if err := json.Unmarshal(okRec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	parsed, _ := url.Parse(out.Url)
	if !strings.Contains(parsed.Path, "/untrusted-ns/tenant-alpha/") || parsed.Query().Get("X-Amz-Expires") != "10" {
		t.Fatalf("unexpected untrusted presign URL: %s", out.Url)
	}
}

func TestHTTPIssueAttemptCredentialsSuccessReplayAndNoPlaintextInIdempotency(t *testing.T) {
	fx := setupPresignCredFixture(t, "trusted", 60, true, []string{"node"}, []string{"storage"})

	rec := doJSON(t, fx.handler, http.MethodPost, "/v1/node/attempts/"+fx.attemptID+"/credentials",
		nil, map[string]string{"Idempotency-Key": "cred-1", "X-Fence-Token": fx.fence})
	if rec.Code != http.StatusOK {
		t.Fatalf("credentials status=%d body=%s", rec.Code, rec.Body.String())
	}
	var out nodehttp.Credentials
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.SecretRef != fx.sourceSecID {
		t.Fatalf("secret_ref = %q, want %q", out.SecretRef, fx.sourceSecID)
	}
	if out.Token == nil || *out.Token != fx.rawGitToken {
		t.Fatalf("token mismatch")
	}
	if out.TokenType == nil || *out.TokenType != "git_token" {
		t.Fatalf("token_type = %v", out.TokenType)
	}
	if out.ExpiresAt.IsZero() {
		t.Fatal("expires_at is zero")
	}

	// Verify Valkey idempotency storage does NOT contain the raw secret token!
	fx.env.fake.mu.Lock()
	for k, fields := range fx.env.fake.db {
		for fk, fv := range fields {
			if strings.Contains(fv, fx.rawGitToken) {
				fx.env.fake.mu.Unlock()
				t.Fatalf("valkey key %q field %q persisted plaintext credential token", k, fk)
			}
		}
	}
	fx.env.fake.mu.Unlock()

	// Replay with same Idempotency-Key succeeds with a fresh bounded response.
	replay := doJSON(t, fx.handler, http.MethodPost, "/v1/node/attempts/"+fx.attemptID+"/credentials",
		nil, map[string]string{"Idempotency-Key": "cred-1", "X-Fence-Token": fx.fence})
	if replay.Code != http.StatusOK {
		t.Fatalf("replay credentials status=%d body=%s", replay.Code, replay.Body.String())
	}
	var replayOut nodehttp.Credentials
	if err := json.Unmarshal(replay.Body.Bytes(), &replayOut); err != nil {
		t.Fatal(err)
	}
	if replayOut.Token == nil || *replayOut.Token != fx.rawGitToken {
		t.Fatal("replay token mismatch")
	}

	// Stale fence -> 409 ERR_FENCE_MISMATCH
	stale := doJSON(t, fx.handler, http.MethodPost, "/v1/node/attempts/"+fx.attemptID+"/credentials",
		nil, map[string]string{"Idempotency-Key": "cred-stale", "X-Fence-Token": strconv.FormatInt(fx.fenceNum+1, 10)})
	if stale.Code != http.StatusConflict || !strings.Contains(stale.Body.String(), "ERR_FENCE_MISMATCH") {
		t.Fatalf("stale fence status=%d body=%s", stale.Code, stale.Body.String())
	}
}

func TestHTTPIssueAttemptCredentialsFailsClosedOnPolicyAndBinding(t *testing.T) {
	// 1. ExecutionProfile.AllowedSecretRefs denies source secret -> 403
	fxDeniedProfile := setupPresignCredFixture(t, "trusted", 60, false, []string{"node"}, []string{"storage"})
	rec := doJSON(t, fxDeniedProfile.handler, http.MethodPost, "/v1/node/attempts/"+fxDeniedProfile.attemptID+"/credentials",
		nil, map[string]string{"Idempotency-Key": "cred-prof-deny", "X-Fence-Token": fxDeniedProfile.fence})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("denied profile status=%d body=%s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), fxDeniedProfile.rawGitToken) {
		t.Fatal("error response leaked secret token")
	}

	// 2. SecretRef.AllowedBindings denies node binding -> 403
	fxDeniedBinding := setupPresignCredFixture(t, "trusted", 60, true, []string{"webhook"}, []string{"storage"})
	rec = doJSON(t, fxDeniedBinding.handler, http.MethodPost, "/v1/node/attempts/"+fxDeniedBinding.attemptID+"/credentials",
		nil, map[string]string{"Idempotency-Key": "cred-bind-deny", "X-Fence-Token": fxDeniedBinding.fence})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("denied binding status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 3. Expired lease -> 409
	fxExpired := setupPresignCredFixture(t, "trusted", 60, true, []string{"node"}, []string{"storage"})
	fxExpired.env.clock.Advance(2 * time.Minute)
	rec = doJSON(t, fxExpired.handler, http.MethodPost, "/v1/node/attempts/"+fxExpired.attemptID+"/credentials",
		nil, map[string]string{"Idempotency-Key": "cred-expired", "X-Fence-Token": fxExpired.fence})
	if rec.Code != http.StatusConflict {
		t.Fatalf("expired lease status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestPresignerAndCredentialIssuerConstructorValidation(t *testing.T) {
	env := newNodeTestEnv(t)
	res, err := auth.NewResolver(auth.ResolverConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewEntityCredentialIssuer(nil, res, "node", env.clock); err == nil {
		t.Fatal("expected error for nil entities")
	}
	if _, err := NewEntityCredentialIssuer(env.entities, nil, "node", env.clock); err == nil {
		t.Fatal("expected error for nil resolver")
	}
	if _, err := NewEntityCredentialIssuer(env.entities, res, " ", env.clock); err == nil {
		t.Fatal("expected error for empty binding")
	}
	if _, err := NewEntityCredentialIssuer(env.entities, res, "node", nil); err == nil {
		t.Fatal("expected error for nil clock")
	}

	valid := CacheStorePresignerConfig{
		Entities:      env.entities,
		Resolver:      res,
		SecretBinding: "storage",
		Region:        "us-east-1",
		Version:       "1.0.0",
		ScanPageLimit: 10,
		Clock:         env.clock,
	}
	cases := []func(*CacheStorePresignerConfig){
		func(c *CacheStorePresignerConfig) { c.Entities = nil },
		func(c *CacheStorePresignerConfig) { c.Resolver = nil },
		func(c *CacheStorePresignerConfig) { c.SecretBinding = "" },
		func(c *CacheStorePresignerConfig) { c.Region = "" },
		func(c *CacheStorePresignerConfig) { c.Version = "" },
		func(c *CacheStorePresignerConfig) { c.ScanPageLimit = 0 },
		func(c *CacheStorePresignerConfig) { c.Clock = nil },
	}
	for i, mutate := range cases {
		cfg := valid
		mutate(&cfg)
		if _, err := NewCacheStorePresigner(cfg); err == nil {
			t.Fatalf("case %d: expected constructor error", i)
		}
	}
}

func TestPresignAndCredentialErrorBranches(t *testing.T) {
	// Unsupported trust tier -> 422
	fx := setupPresignCredFixture(t, "custom-tier", 60, true, []string{"node"}, []string{"storage"})
	rec := doJSON(t, fx.handler, http.MethodPost, "/v1/node/attempts/"+fx.attemptID+"/artifacts/presign",
		map[string]any{"artifact_path": "out.bin", "method": "GET"},
		map[string]string{"Idempotency-Key": "presign-tier", "X-Fence-Token": fx.fence})
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("unsupported trust tier status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Storage secret binding denied -> 403
	fxNoStorageBind := setupPresignCredFixture(t, "trusted", 60, true, []string{"node"}, []string{"other"})
	rec = doJSON(t, fxNoStorageBind.handler, http.MethodPost, "/v1/node/attempts/"+fxNoStorageBind.attemptID+"/artifacts/presign",
		map[string]any{"artifact_path": "out.bin", "method": "GET"},
		map[string]string{"Idempotency-Key": "presign-bind", "X-Fence-Token": fxNoStorageBind.fence})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("denied storage binding status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Fence < 1 directly at service layer -> ErrBadRequest
	if _, _, _, err := fx.env.svc.PresignArtifact(context.Background(), fx.sysID, fx.attemptID, 0, "a.bin", http.MethodGet, "k1", []byte(`{"artifact_path":"a.bin","method":"GET"}`)); err == nil {
		t.Fatal("expected error for fence 0 in PresignArtifact")
	}
	if _, err := fx.env.svc.IssueAttemptCredentials(context.Background(), fx.sysID, fx.attemptID, 0, "k2", nil); err == nil {
		t.Fatal("expected error for fence 0 in IssueAttemptCredentials")
	}

	// Missing secret file on disk -> 404
	fxMissingFile := setupPresignCredFixture(t, "trusted", 60, true, []string{"node"}, []string{"storage"})
	if err := os.Remove(filepath.Join(fxMissingFile.secretRoot, "git-token")); err != nil {
		t.Fatal(err)
	}
	rec = doJSON(t, fxMissingFile.handler, http.MethodPost, "/v1/node/attempts/"+fxMissingFile.attemptID+"/credentials",
		nil, map[string]string{"Idempotency-Key": "cred-missing-file", "X-Fence-Token": fxMissingFile.fence})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing secret material status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Missing CacheStore entity -> 404
	fxNoCache := setupPresignCredFixture(t, "trusted", 60, true, []string{"node"}, []string{"storage"})
	fxNoCache.env.fake.mu.Lock()
	for k := range fxNoCache.env.fake.db {
		if strings.Contains(k, string(domain.KindCacheStore)) || strings.Contains(k, fxNoCache.cacheStoreID) {
			delete(fxNoCache.env.fake.db, k)
		}
	}
	for k := range fxNoCache.env.fake.zsets {
		if strings.Contains(k, string(domain.KindCacheStore)) {
			delete(fxNoCache.env.fake.zsets, k)
		}
	}
	fxNoCache.env.fake.mu.Unlock()
	rec = doJSON(t, fxNoCache.handler, http.MethodPost, "/v1/node/attempts/"+fxNoCache.attemptID+"/artifacts/presign",
		map[string]any{"artifact_path": "out.bin", "method": "GET"},
		map[string]string{"Idempotency-Key": "presign-no-cache", "X-Fence-Token": fxNoCache.fence})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing cache store status=%d body=%s", rec.Code, rec.Body.String())
	}
}
