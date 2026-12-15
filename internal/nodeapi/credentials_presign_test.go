package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/auth"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
)

type testStoragePresignerAdapter struct {
	presigner *storage.EntityPresigner
	clock     domain.Clock
}

func (a testStoragePresignerAdapter) PresignArtifact(ctx context.Context, in ArtifactPresignInput) (ArtifactPresignResult, error) {
	var scope storage.Scope
	switch in.Job.TrustTier {
	case "trusted":
		scope = storage.ScopeTrusted
	case "untrusted":
		scope = storage.ScopeUntrusted
	default:
		return ArtifactPresignResult{}, ErrUnprocessable
	}
	res, err := a.presigner.Presign(ctx, in.Profile.CachePolicy, storage.PresignRequest{
		Scope:        scope,
		TenantID:     in.Job.TenantID,
		JobID:        in.Job.ID,
		AttemptID:    in.Attempt.ID,
		ArtifactPath: in.ArtifactPath,
		Method:       in.Method,
		MaxTTL:       in.LeaseExpiry.Sub(a.clock.Now().UTC()),
	})
	if err != nil {
		switch {
		case errors.Is(err, storage.ErrPresignForbidden):
			return ArtifactPresignResult{}, ErrForbidden
		case errors.Is(err, storage.ErrCacheStoreNotFound):
			return ArtifactPresignResult{}, ErrNotFound
		case errors.Is(err, storage.ErrPresignInvalid):
			return ArtifactPresignResult{}, ErrUnprocessable
		default:
			return ArtifactPresignResult{}, err
		}
	}
	return ArtifactPresignResult{URL: res.URL, ExpiresAt: res.ExpiresAt}, nil
}

type presignCredsFixture struct {
	env        *nodeTestEnv
	poolID     string
	sysID      string
	attemptID  string
	fence      string
	jobID      string
	profileID  string
	sourceID   string
	secretID   string
	s3SecretID string
	rawSecret  string
}

func newPresignCredsFixture(t *testing.T, trustTier, cachePolicy string, allowedSecretRefs, secretBindings []string) presignCredsFixture {
	t.Helper()
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()

	secretDir := t.TempDir()
	rawSecret := "super-secret-git-token-do-not-leak"
	if err := os.WriteFile(filepath.Join(secretDir, "git-token"), []byte(rawSecret+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(secretDir, "s3-creds"), []byte(`{"access_key_id":"AKIATEST","secret_access_key":"S3SECRETKEY","region":"us-east-1"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	resolver, err := auth.NewResolver(auth.ResolverConfig{
		FileRoot:       secretDir,
		MaxSecretBytes: 4096,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resolver.Close() })

	createEntity := func(kind domain.EntityKind, v any) {
		t.Helper()
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err := env.entities.Create(t.Context(), kind, raw); err != nil {
			t.Fatal(err)
		}
	}

	s3SecretID := env.id(t, domain.KindSecretRef)
	createEntity(domain.KindSecretRef, domain.SecretRef{
		Envelope:        domain.Envelope{ID: s3SecretID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Provider:        domain.SecretFile,
		ExternalURI:     "s3-creds",
		RotationVersion: 1,
		AllowedBindings: []string{"storage"},
	})
	cshID := env.id(t, domain.KindCacheStore)
	createEntity(domain.KindCacheStore, domain.CacheStore{
		Envelope:      domain.Envelope{ID: cshID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Endpoint:      "https://s3.local.test:9000",
		Bucket:        "chef-artifacts",
		SecretRef:     s3SecretID,
		PresignTTLSec: 300,
		PartSizeBytes: storage.MinMultipartPartBytes,
		NamespacePolicy: domain.NamespacePolicy{
			Trusted:   "trusted",
			Untrusted: "untrusted",
		},
	})

	secretID := env.id(t, domain.KindSecretRef)
	createEntity(domain.KindSecretRef, domain.SecretRef{
		Envelope:        domain.Envelope{ID: secretID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Provider:        domain.SecretFile,
		ExternalURI:     "git-token",
		RotationVersion: 1,
		AllowedBindings: secretBindings,
	})
	if allowedSecretRefs == nil {
		allowedSecretRefs = []string{secretID}
	}

	sourceID := env.id(t, domain.KindSource)
	createEntity(domain.KindSource, domain.Source{
		Envelope:        domain.Envelope{ID: sourceID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TrustTier:       trustTier,
		SecretRef:       secretID,
		CronPriorityCap: 10,
		LabelMapping:    map[string]string{},
	})

	profileID := env.id(t, domain.KindExecutionProfile)
	createEntity(domain.KindExecutionProfile, domain.ExecutionProfile{
		Envelope:                domain.Envelope{ID: profileID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		PreferredIsolationOrder: []string{"oci"},
		SpecsByIsolation:        map[string]map[string]any{"oci": {}},
		DefaultResources:        domain.Resources{CPUMillis: 1000, MemoryBytes: 1024},
		TimeoutSec:              60,
		CachePolicy:             cachePolicy,
		AllowedSecretRefs:       allowedSecretRefs,
	})

	jobID := env.id(t, domain.KindJob)
	createEntity(domain.KindJob, domain.Job{
		Envelope:       domain.Envelope{ID: jobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:       "tenant-alpha",
		PoolID:         poolID,
		SourceID:       sourceID,
		ProfileID:      profileID,
		Priority:       1,
		TrustTier:      trustTier,
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "job-idem-" + jobID,
		State:          domain.JobRunning,
	})

	presigner, err := storage.NewEntityPresigner(storage.PresignerConfig{
		Entities:     env.entities,
		Resolver:     resolver,
		Binding:      "storage",
		Region:       "us-east-1",
		Version:      "1.0.0",
		UsePathStyle: true,
		ScanLimit:    10,
		Clock:        env.clock,
	})
	if err != nil {
		t.Fatal(err)
	}
	authorizer, err := NewEntitySecretAuthorizer(env.entities, resolver, "runner")
	if err != nil {
		t.Fatal(err)
	}
	env.svc.deps.ArtifactPresigner = testStoragePresignerAdapter{presigner: presigner, clock: env.clock}
	env.svc.deps.SecretAuthorizer = authorizer

	attemptID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	h := testHandler(t, env, sysID)
	rec := doJSON(t, h, "POST", "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attemptID}, map[string]string{"Idempotency-Key": "claim-" + attemptID})
	if rec.Code != 200 {
		t.Fatalf("claim status=%d body=%s", rec.Code, rec.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(rec.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}
	return presignCredsFixture{
		env:        env,
		poolID:     poolID,
		sysID:      sysID,
		attemptID:  attemptID,
		fence:      strconv.FormatInt(att.FenceToken, 10),
		jobID:      jobID,
		profileID:  profileID,
		sourceID:   sourceID,
		secretID:   secretID,
		s3SecretID: s3SecretID,
		rawSecret:  rawSecret,
	}
}

func TestHTTPPresignArtifactSuccessReplayAndErrors(t *testing.T) {
	fx := newPresignCredsFixture(t, "trusted", "read-write", nil, []string{"runner"})
	h := testHandler(t, fx.env, fx.sysID)

	reqBody := map[string]any{"artifact_path": "dist/app.tar.gz", "method": "PUT"}
	headers := map[string]string{"Idempotency-Key": "presign-1", "X-Fence-Token": fx.fence}
	rec := doJSON(t, h, "POST", "/v1/node/attempts/"+fx.attemptID+"/artifacts/presign", reqBody, headers)
	if rec.Code != 200 {
		t.Fatalf("presign status=%d body=%s", rec.Code, rec.Body.String())
	}
	var got ArtifactPresignResult
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(rec.Body.String(), `Z"}`) && !strings.Contains(rec.Body.String(), `Z"`) {
		t.Fatalf("expires_at must end with Z: %s", rec.Body.String())
	}
	u, err := url.Parse(got.URL)
	if err != nil {
		t.Fatal(err)
	}
	wantPath := "/chef-artifacts/trusted/tenant-alpha/" + fx.jobID + "/" + fx.attemptID + "/dist/app.tar.gz"
	if u.Path != wantPath {
		t.Fatalf("presign path = %q, want %q", u.Path, wantPath)
	}
	if u.Query().Get("X-Amz-Algorithm") != "AWS4-HMAC-SHA256" {
		t.Fatalf("missing SigV4 query in %s", got.URL)
	}
	if strings.Contains(rec.Body.String(), "S3SECRETKEY") {
		t.Fatalf("raw S3 secret leaked in response")
	}

	// Idempotent replay with identical key & payload.
	replay := doJSON(t, h, "POST", "/v1/node/attempts/"+fx.attemptID+"/artifacts/presign", reqBody, headers)
	if replay.Code != 200 || replay.Body.String() != rec.Body.String() {
		t.Fatalf("replay status=%d body=%s, want %s", replay.Code, replay.Body.String(), rec.Body.String())
	}

	// Idempotency mismatch (same key, different payload) -> 422.
	mismatch := doJSON(t, h, "POST", "/v1/node/attempts/"+fx.attemptID+"/artifacts/presign", map[string]any{"artifact_path": "other", "method": "GET"}, headers)
	if mismatch.Code != 422 {
		t.Fatalf("idempotency mismatch status=%d, want 422", mismatch.Code)
	}

	// Fence mismatch -> 409 ERR_FENCE_MISMATCH.
	badFence := doJSON(t, h, "POST", "/v1/node/attempts/"+fx.attemptID+"/artifacts/presign", reqBody, map[string]string{"Idempotency-Key": "presign-fence", "X-Fence-Token": "999"})
	if badFence.Code != 409 || !strings.Contains(badFence.Body.String(), "ERR_FENCE_MISMATCH") {
		t.Fatalf("fence mismatch status=%d body=%s", badFence.Code, badFence.Body.String())
	}

	// Path traversal -> 422.
	traversal := doJSON(t, h, "POST", "/v1/node/attempts/"+fx.attemptID+"/artifacts/presign", map[string]any{"artifact_path": "../escape", "method": "GET"}, map[string]string{"Idempotency-Key": "presign-trav", "X-Fence-Token": fx.fence})
	if traversal.Code != 422 {
		t.Fatalf("traversal status=%d, want 422", traversal.Code)
	}

	// Invalid method -> 422.
	badMethod := doJSON(t, h, "POST", "/v1/node/attempts/"+fx.attemptID+"/artifacts/presign", map[string]any{"artifact_path": "ok", "method": "DELETE"}, map[string]string{"Idempotency-Key": "presign-del", "X-Fence-Token": fx.fence})
	if badMethod.Code != 422 {
		t.Fatalf("bad method status=%d, want 422", badMethod.Code)
	}

	// Expired lease -> 409.
	fx.env.clock.Advance(2 * time.Minute)
	expired := doJSON(t, h, "POST", "/v1/node/attempts/"+fx.attemptID+"/artifacts/presign", reqBody, map[string]string{"Idempotency-Key": "presign-exp", "X-Fence-Token": fx.fence})
	if expired.Code != 409 {
		t.Fatalf("expired lease status=%d body=%s, want 409", expired.Code, expired.Body.String())
	}
}

func TestHTTPIssueAttemptCredentialsSuccessReplayAndDenials(t *testing.T) {
	fx := newPresignCredsFixture(t, "untrusted", "read-write", nil, []string{"runner"})
	h := testHandler(t, fx.env, fx.sysID)

	headers := map[string]string{"Idempotency-Key": "creds-1", "X-Fence-Token": fx.fence}
	rec := doJSON(t, h, "POST", "/v1/node/attempts/"+fx.attemptID+"/credentials", nil, headers)
	if rec.Code != 200 {
		t.Fatalf("credentials status=%d body=%s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), fx.rawSecret) {
		t.Fatalf("raw secret leaked in HTTP credentials response: %s", rec.Body.String())
	}
	var creds AttemptCredentials
	if err := json.Unmarshal(rec.Body.Bytes(), &creds); err != nil {
		t.Fatal(err)
	}
	if creds.SecretRef != fx.secretID {
		t.Fatalf("secret_ref = %q, want %q", creds.SecretRef, fx.secretID)
	}
	if !creds.ExpiresAt.After(fx.env.clock.Now().UTC()) {
		t.Fatalf("expires_at = %s not after now", creds.ExpiresAt)
	}

	// Verify idempotency replay returns identical response without raw secret.
	replay := doJSON(t, h, "POST", "/v1/node/attempts/"+fx.attemptID+"/credentials", nil, headers)
	if replay.Code != 200 || replay.Body.String() != rec.Body.String() {
		t.Fatalf("credentials replay status=%d body=%s", replay.Code, replay.Body.String())
	}

	// Wrong fence -> 409 ERR_FENCE_MISMATCH.
	badFence := doJSON(t, h, "POST", "/v1/node/attempts/"+fx.attemptID+"/credentials", nil, map[string]string{"Idempotency-Key": "creds-fence", "X-Fence-Token": "999"})
	if badFence.Code != 409 || !strings.Contains(badFence.Body.String(), "ERR_FENCE_MISMATCH") {
		t.Fatalf("bad fence status=%d body=%s", badFence.Code, badFence.Body.String())
	}

	// Expired lease -> 409.
	fx.env.clock.Advance(2 * time.Minute)
	expired := doJSON(t, h, "POST", "/v1/node/attempts/"+fx.attemptID+"/credentials", nil, map[string]string{"Idempotency-Key": "creds-exp", "X-Fence-Token": fx.fence})
	if expired.Code != 409 {
		t.Fatalf("expired credentials status=%d, want 409", expired.Code)
	}
}

func TestHTTPIssueAttemptCredentialsForbiddenCases(t *testing.T) {
	// Empty AllowedSecretRefs -> 403.
	fxEmpty := newPresignCredsFixture(t, "trusted", "none", []string{}, []string{"runner"})
	hEmpty := testHandler(t, fxEmpty.env, fxEmpty.sysID)
	rec := doJSON(t, hEmpty, "POST", "/v1/node/attempts/"+fxEmpty.attemptID+"/credentials", nil, map[string]string{"Idempotency-Key": "creds-empty", "X-Fence-Token": fxEmpty.fence})
	if rec.Code != 403 {
		t.Fatalf("empty allowed_secret_refs status=%d body=%s, want 403", rec.Code, rec.Body.String())
	}
	// Cache policy "none" -> 403 on presign.
	recPresign := doJSON(t, hEmpty, "POST", "/v1/node/attempts/"+fxEmpty.attemptID+"/artifacts/presign", map[string]any{"artifact_path": "a.txt", "method": "GET"}, map[string]string{"Idempotency-Key": "presign-none", "X-Fence-Token": fxEmpty.fence})
	if recPresign.Code != 403 {
		t.Fatalf("cache_policy=none presign status=%d, want 403", recPresign.Code)
	}

	// AllowedBindings does not contain "runner" -> 403.
	fxDenied := newPresignCredsFixture(t, "trusted", "read-write", nil, []string{"webhook"})
	hDenied := testHandler(t, fxDenied.env, fxDenied.sysID)
	recDenied := doJSON(t, hDenied, "POST", "/v1/node/attempts/"+fxDenied.attemptID+"/credentials", nil, map[string]string{"Idempotency-Key": "creds-denied", "X-Fence-Token": fxDenied.fence})
	if recDenied.Code != 403 {
		t.Fatalf("denied binding status=%d body=%s, want 403", recDenied.Code, recDenied.Body.String())
	}
}

func TestNewEntitySecretAuthorizerValidation(t *testing.T) {
	env := newNodeTestEnv(t)
	resolver, err := auth.NewResolver(auth.ResolverConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewEntitySecretAuthorizer(nil, resolver, "runner"); err == nil {
		t.Fatal("expected error for nil entities")
	}
	if _, err := NewEntitySecretAuthorizer(env.entities, nil, "runner"); err == nil {
		t.Fatal("expected error for nil resolver")
	}
	if _, err := NewEntitySecretAuthorizer(env.entities, resolver, ""); err == nil {
		t.Fatal("expected error for empty binding")
	}
}
