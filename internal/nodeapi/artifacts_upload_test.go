package nodeapi

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/storage"
	"github.com/redis/go-redis/v9"
)

type stubArtifactVerifier struct {
	fn func(ctx context.Context, req ArtifactVerifyRequest) (VerifiedArtifact, error)
}

func (s *stubArtifactVerifier) VerifyArtifact(ctx context.Context, req ArtifactVerifyRequest) (VerifiedArtifact, error) {
	return s.fn(ctx, req)
}

func TestCommitArtifactPreservesPriorIndexOnFailedOrUncommittedUpload(t *testing.T) {
	ctx := context.Background()
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-art", "trusted", true, []string{"github-app"})

	attID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attID, jobID)
	h := testHandler(t, env, sysID)
	claim := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attID}, map[string]string{"Idempotency-Key": "claim-1"})
	if claim.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", claim.Code, claim.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(claim.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}

	v1Payload := []byte("version-1-bytes")
	v1Sum := sha256.Sum256(v1Payload)
	v1SHA := hex.EncodeToString(v1Sum[:])

	v2Payload := []byte("version-2-longer-bytes")
	v2Sum := sha256.Sum256(v2Payload)
	v2SHA := hex.EncodeToString(v2Sum[:])

	env.svc.deps.Presigner = &stubArtifactPresigner{
		fn: func(_ context.Context, req ArtifactPresignRequest) (PresignedArtifact, error) {
			headers := map[string]string{}
			if req.HasSizeBytes {
				headers["Content-Length"] = strconv.FormatInt(req.SizeBytes, 10)
			}
			if req.SHA256 != "" {
				rawSum, _ := hex.DecodeString(req.SHA256)
				headers["x-amz-checksum-sha256"] = base64.StdEncoding.EncodeToString(rawSum)
			}
			return PresignedArtifact{
				URL:        "https://s3.local/put/" + req.ArtifactPath,
				ExpiresAt:  env.clock.Now().UTC().Add(5 * time.Minute),
				Headers:    headers,
				StorageKey: "trusted/" + req.TenantID + "/" + req.ArtifactPath,
			}, nil
		},
	}

	storedSize := int64(len(v1Payload))
	storedSHA := v1SHA
	storedExists := true
	env.svc.deps.ArtifactVerifier = &stubArtifactVerifier{
		fn: func(_ context.Context, _ ArtifactVerifyRequest) (VerifiedArtifact, error) {
			if !storedExists {
				return VerifiedArtifact{}, storage.ErrObjectNotFound
			}
			return VerifiedArtifact{
				ContentLength:    storedSize,
				HasContentLength: true,
				SHA256Hex:        storedSHA,
			}, nil
		},
	}

	// 1. Presign + commit v1 succeeds via HTTP.
	p1Rec := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attID+"/artifacts/presign", map[string]any{
		"artifact_path": "dist/app.bin",
		"method":        "PUT",
		"sha256":        v1SHA,
		"size_bytes":    len(v1Payload),
	}, map[string]string{
		"Idempotency-Key": "presign-v1",
		"X-Fence-Token":   strconv.FormatInt(att.FenceToken, 10),
	})
	if p1Rec.Code != http.StatusOK {
		t.Fatalf("presign v1 status=%d body=%s", p1Rec.Code, p1Rec.Body.String())
	}
	var p1 PresignedArtifact
	if err := json.Unmarshal(p1Rec.Body.Bytes(), &p1); err != nil {
		t.Fatal(err)
	}
	if p1.UploadID == "" || p1.Headers["x-amz-checksum-sha256"] == "" || p1.Headers["Content-Length"] != strconv.Itoa(len(v1Payload)) {
		t.Fatalf("unexpected presign v1=%+v", p1)
	}

	c1Rec := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+attID+"/artifacts/commit", map[string]any{
		"artifact_path": "dist/app.bin",
		"upload_id":     p1.UploadID,
	}, map[string]string{
		"Idempotency-Key": "commit-v1",
		"X-Fence-Token":   strconv.FormatInt(att.FenceToken, 10),
	})
	if c1Rec.Code != http.StatusOK {
		t.Fatalf("commit v1 status=%d body=%s", c1Rec.Code, c1Rec.Body.String())
	}

	artKey, err := redisstore.PoolAttemptArtifactsKey(poolID, attID)
	if err != nil {
		t.Fatal(err)
	}
	readCommitted := func() redisstore.AttemptArtifactRecord {
		t.Helper()
		env.fake.Mu.Lock()
		raw := env.fake.DB[artKey]["dist/app.bin"]
		env.fake.Mu.Unlock()
		var rec redisstore.AttemptArtifactRecord
		if err := json.Unmarshal([]byte(raw), &rec); err != nil {
			t.Fatalf("unmarshal committed record: %v", err)
		}
		return rec
	}

	// 2. Presigning v2 for the same artifact_path without committing must NOT overwrite v1.
	putV2Body, _ := json.Marshal(map[string]any{
		"artifact_path": "dist/app.bin",
		"method":        "PUT",
		"sha256":        v2SHA,
		"size_bytes":    len(v2Payload),
	})
	p2, status, _, err := env.svc.PresignArtifact(ctx, sysID, attID, att.FenceToken, "dist/app.bin", http.MethodPut, "presign-v2", putV2Body)
	if err != nil || status != http.StatusOK {
		t.Fatalf("presign v2=(%d,%v), want 200", status, err)
	}
	if rec := readCommitted(); rec.SHA256 != v1SHA || rec.SizeBytes != int64(len(v1Payload)) {
		t.Fatalf("presign v2 overwrote committed v1: got %+v", rec)
	}

	// 3. Attempting to commit v2 when storage still holds v1 (mismatched size/sha) must fail closed and preserve v1.
	commitV2Body, _ := json.Marshal(map[string]any{"artifact_path": "dist/app.bin", "upload_id": p2.UploadID})
	if _, _, _, err := env.svc.CommitArtifact(ctx, sysID, attID, att.FenceToken, "dist/app.bin", p2.UploadID, "commit-v2-mismatch", commitV2Body); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict on mismatched storage object, got %v", err)
	}
	if rec := readCommitted(); rec.SHA256 != v1SHA || rec.SizeBytes != int64(len(v1Payload)) {
		t.Fatalf("failed v2 commit modified committed v1: got %+v", rec)
	}

	// 4. Attempting to commit when storage reports ErrObjectNotFound must fail closed with ErrConflict.
	storedExists = false
	if _, _, _, err := env.svc.CommitArtifact(ctx, sysID, attID, att.FenceToken, "dist/app.bin", p2.UploadID, "commit-v2-missing", commitV2Body); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict when object missing in storage, got %v", err)
	}
	if rec := readCommitted(); rec.SHA256 != v1SHA || rec.SizeBytes != int64(len(v1Payload)) {
		t.Fatalf("missing-object commit modified committed v1: got %+v", rec)
	}
}

func TestCommitArtifactRejectsUnboundUnverifiedClientClaims(t *testing.T) {
	ctx := context.Background()
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-art", "trusted", true, []string{"github-app"})

	attID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attID, jobID)
	h := testHandler(t, env, sysID)
	claim := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attID}, map[string]string{"Idempotency-Key": "claim-unbound"})
	if claim.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", claim.Code, claim.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(claim.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}

	// Presigner that neither returns bound headers nor implements ArtifactVerifier.
	env.svc.deps.Presigner = &stubArtifactPresigner{
		fn: func(_ context.Context, req ArtifactPresignRequest) (PresignedArtifact, error) {
			return PresignedArtifact{
				URL:        "https://s3.local/put/" + req.ArtifactPath,
				ExpiresAt:  env.clock.Now().UTC().Add(5 * time.Minute),
				StorageKey: "trusted/" + req.TenantID + "/" + req.ArtifactPath,
			}, nil
		},
	}

	fakeSum := sha256.Sum256([]byte("forged"))
	fakeSHA := hex.EncodeToString(fakeSum[:])
	putBody, _ := json.Marshal(map[string]any{
		"artifact_path": "dist/forged.bin",
		"method":        "PUT",
		"sha256":        fakeSHA,
		"size_bytes":    6,
	})
	p, status, _, err := env.svc.PresignArtifact(ctx, sysID, attID, att.FenceToken, "dist/forged.bin", http.MethodPut, "presign-forged", putBody)
	if err != nil || status != http.StatusOK {
		t.Fatalf("presign=(%d,%v), want 200", status, err)
	}
	commitBody, _ := json.Marshal(map[string]any{"artifact_path": "dist/forged.bin", "upload_id": p.UploadID})
	if _, _, _, err := env.svc.CommitArtifact(ctx, sysID, attID, att.FenceToken, "dist/forged.bin", p.UploadID, "commit-forged", commitBody); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("expected ErrUnprocessable for unbound unverified client metadata, got %v", err)
	}

	artKey, err := redisstore.PoolAttemptArtifactsKey(poolID, attID)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.Mu.Lock()
	entries := len(env.fake.DB[artKey])
	env.fake.Mu.Unlock()
	if entries != 0 {
		t.Fatalf("forged metadata must not be written to artifact index, got %d entries", entries)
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
	env.svc.deps.ArtifactVerifier = &stubArtifactVerifier{
		fn: func(_ context.Context, _ ArtifactVerifyRequest) (VerifiedArtifact, error) {
			return VerifiedArtifact{
				ContentLength:    128,
				HasContentLength: true,
			}, nil
		},
	}

	artKey, err := redisstore.PoolAttemptArtifactsKey(poolID, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	var pexpireTTL string
	env.fake.OnCommand = func(args []string) {
		if len(args) >= 3 && strings.ToUpper(args[0]) == "PEXPIRE" && args[1] == artKey {
			pexpireTTL = args[2]
		}
	}

	// GET presign must not index anything.
	_, status, _, err := env.svc.PresignArtifact(context.Background(), sysID, attemptID, att.FenceToken, "reports/read-only.xml", http.MethodGet, "idem-get-1", []byte(`{"artifact_path":"reports/read-only.xml","method":"GET"}`))
	if err != nil || status != http.StatusOK {
		t.Fatalf("GET presign=(%d,%v), want 200", status, err)
	}
	env.fake.Mu.Lock()
	getEntries := len(env.fake.DB[artKey])
	env.fake.Mu.Unlock()
	if getEntries != 0 {
		t.Fatalf("GET presign indexed %d entries, want 0", getEntries)
	}

	// PUT presign must stage pending metadata without writing the committed artifact index.
	presignedPut, status, rawBody, err := env.svc.PresignArtifact(context.Background(), sysID, attemptID, att.FenceToken, "reports/junit.xml", http.MethodPut, "idem-put-1", []byte(`{"artifact_path":"reports/junit.xml","method":"PUT"}`))
	if err != nil || status != http.StatusOK || presignedPut.UploadID == "" {
		t.Fatalf("PUT presign=(%d,%v,upload_id=%q), want 200 with upload_id", status, err, presignedPut.UploadID)
	}
	if strings.Contains(string(rawBody), "storage_key") {
		t.Fatalf("wire response must not expose internal storage_key: %s", string(rawBody))
	}
	env.fake.Mu.Lock()
	preCommitEntries := len(env.fake.DB[artKey])
	env.fake.Mu.Unlock()
	if preCommitEntries != 0 {
		t.Fatalf("PUT presign must not write committed artifact index before commit; got %d entries", preCommitEntries)
	}

	// CommitArtifact must index metadata under {pool:<pid>}:att:<aid>:artifacts with LogRetentionTTL.
	commitBody := []byte(`{"artifact_path":"reports/junit.xml","upload_id":"` + presignedPut.UploadID + `"}`)
	_, status, _, err = env.svc.CommitArtifact(context.Background(), sysID, attemptID, att.FenceToken, "reports/junit.xml", presignedPut.UploadID, "idem-commit-1", commitBody)
	if err != nil || status != http.StatusOK {
		t.Fatalf("CommitArtifact=(%d,%v), want 200", status, err)
	}
	wantTTL := strconv.FormatInt(env.svc.cfg.LogRetentionTTL.Milliseconds(), 10)
	if pexpireTTL != wantTTL {
		t.Fatalf("PEXPIRE ttl=%q, want %q", pexpireTTL, wantTTL)
	}
	env.fake.Mu.Lock()
	rawRec, ok := env.fake.DB[artKey]["reports/junit.xml"]
	env.fake.Mu.Unlock()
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
		rec.SizeBytes != 128 ||
		!rec.RecordedAt.Equal(env.clock.Now().UTC()) {
		t.Fatalf("unexpected artifact record: %+v", rec)
	}
}

func TestCommitArtifactRejectsUnknownSize(t *testing.T) {
	ctx := context.Background()
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-art", "trusted", true, []string{"github-app"})
	attID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attID, jobID)
	h := testHandler(t, env, sysID)
	claim := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attID}, map[string]string{"Idempotency-Key": "claim-nosize"})
	if claim.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", claim.Code, claim.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(claim.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}
	env.svc.deps.Presigner = &stubArtifactPresigner{
		fn: func(_ context.Context, req ArtifactPresignRequest) (PresignedArtifact, error) {
			headers := map[string]string{}
			if req.HasSizeBytes {
				headers["Content-Length"] = strconv.FormatInt(req.SizeBytes, 10)
			}
			return PresignedArtifact{
				URL:        "https://s3.local/put/" + req.ArtifactPath,
				ExpiresAt:  env.clock.Now().UTC().Add(5 * time.Minute),
				Headers:    headers,
				StorageKey: "trusted/" + req.TenantID + "/" + req.ArtifactPath,
			}, nil
		},
	}

	// Case 1: no verifier and no client size_bytes must fail closed instead of committing 0.
	putNoSize := []byte(`{"artifact_path":"dist/unknown.bin","method":"PUT"}`)
	p1, status, _, err := env.svc.PresignArtifact(ctx, sysID, attID, att.FenceToken, "dist/unknown.bin", http.MethodPut, "presign-nosize-1", putNoSize)
	if err != nil || status != http.StatusOK {
		t.Fatalf("presign=(%d,%v), want 200", status, err)
	}
	c1Body, _ := json.Marshal(map[string]any{"artifact_path": "dist/unknown.bin", "upload_id": p1.UploadID})
	if _, _, _, err := env.svc.CommitArtifact(ctx, sysID, attID, att.FenceToken, "dist/unknown.bin", p1.UploadID, "commit-nosize-1", c1Body); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("expected ErrUnprocessable when neither storage nor client supplies size_bytes, got %v", err)
	}

	// Case 2: verifier omits ContentLength and client omits size_bytes must also fail closed.
	env.svc.deps.ArtifactVerifier = &stubArtifactVerifier{
		fn: func(_ context.Context, _ ArtifactVerifyRequest) (VerifiedArtifact, error) {
			return VerifiedArtifact{HasContentLength: false}, nil
		},
	}
	if _, _, _, err := env.svc.CommitArtifact(ctx, sysID, attID, att.FenceToken, "dist/unknown.bin", p1.UploadID, "commit-nosize-2", c1Body); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("expected ErrUnprocessable when verifier omits ContentLength, got %v", err)
	}

	artKey, err := redisstore.PoolAttemptArtifactsKey(poolID, attID)
	if err != nil {
		t.Fatal(err)
	}
	env.fake.Mu.Lock()
	count := len(env.fake.DB[artKey])
	env.fake.Mu.Unlock()
	if count != 0 {
		t.Fatalf("unknown-size commits must not write artifact index, got %d entries", count)
	}

	// Case 3: explicit bound 0-byte artifact is still allowed.
	env.svc.deps.ArtifactVerifier = nil
	putZero := []byte(`{"artifact_path":"dist/empty.bin","method":"PUT","size_bytes":0}`)
	pZero, status, _, err := env.svc.PresignArtifact(ctx, sysID, attID, att.FenceToken, "dist/empty.bin", http.MethodPut, "presign-zero", putZero)
	if err != nil || status != http.StatusOK {
		t.Fatalf("presign zero=(%d,%v), want 200", status, err)
	}
	cZeroBody, _ := json.Marshal(map[string]any{"artifact_path": "dist/empty.bin", "upload_id": pZero.UploadID})
	committed, status, _, err := env.svc.CommitArtifact(ctx, sysID, attID, att.FenceToken, "dist/empty.bin", pZero.UploadID, "commit-zero", cZeroBody)
	if err != nil || status != http.StatusOK || committed.SizeBytes != 0 {
		t.Fatalf("commit explicit zero-byte artifact=(%d,%+v,%v), want 200 size=0", status, committed, err)
	}
}

func TestCommitArtifactSurfacesHDelErrorAndAllowsRetry(t *testing.T) {
	ctx := context.Background()
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-art", "trusted", true, []string{"github-app"})
	attID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attID, jobID)
	h := testHandler(t, env, sysID)
	claim := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attID}, map[string]string{"Idempotency-Key": "claim-hdel"})
	if claim.Code != http.StatusOK {
		t.Fatalf("claim status=%d body=%s", claim.Code, claim.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(claim.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}
	env.svc.deps.Presigner = &stubArtifactPresigner{
		fn: func(_ context.Context, req ArtifactPresignRequest) (PresignedArtifact, error) {
			return PresignedArtifact{
				URL:        "https://s3.local/put/" + req.ArtifactPath,
				ExpiresAt:  env.clock.Now().UTC().Add(5 * time.Minute),
				Headers:    map[string]string{"Content-Length": "42"},
				StorageKey: "trusted/" + req.TenantID + "/" + req.ArtifactPath,
			}, nil
		},
	}

	putBody := []byte(`{"artifact_path":"dist/app.bin","method":"PUT","size_bytes":42}`)
	p, status, _, err := env.svc.PresignArtifact(ctx, sysID, attID, att.FenceToken, "dist/app.bin", http.MethodPut, "presign-hdel", putBody)
	if err != nil || status != http.StatusOK {
		t.Fatalf("presign=(%d,%v), want 200", status, err)
	}
	pendingKey, err := redisstore.PoolAttemptPendingArtifactsKey(poolID, attID)
	if err != nil {
		t.Fatal(err)
	}
	failHDel := true
	origSlots := env.svc.deps.Slots
	env.svc.deps.Slots = &hdelFailSlots{
		SlotClientProvider: origSlots,
		targetKey:          pendingKey,
		fail:               &failHDel,
	}
	defer func() { env.svc.deps.Slots = origSlots }()

	commitBody, _ := json.Marshal(map[string]any{"artifact_path": "dist/app.bin", "upload_id": p.UploadID})
	if _, _, _, err := env.svc.CommitArtifact(ctx, sysID, attID, att.FenceToken, "dist/app.bin", p.UploadID, "commit-hdel", commitBody); err == nil || !strings.Contains(err.Error(), "delete pending artifact") {
		t.Fatalf("expected HDel error to be surfaced, got %v", err)
	}

	// Once HDel recovers, retrying with the same Idempotency-Key succeeds and cleans up pending state.
	failHDel = false
	committed, status, _, err := env.svc.CommitArtifact(ctx, sysID, attID, att.FenceToken, "dist/app.bin", p.UploadID, "commit-hdel", commitBody)
	if err != nil || status != http.StatusOK || committed.SizeBytes != 42 {
		t.Fatalf("retry CommitArtifact=(%d,%+v,%v), want 200 size=42", status, committed, err)
	}
	env.fake.Mu.Lock()
	_, stillPending := env.fake.DB[pendingKey][p.UploadID]
	env.fake.Mu.Unlock()
	if stillPending {
		t.Fatalf("pending upload %q should be deleted after successful retry", p.UploadID)
	}
}

type hdelFailSlots struct {
	redisstore.SlotClientProvider
	targetKey string
	fail      *bool
}

func (w *hdelFailSlots) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	c, err := w.SlotClientProvider.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	return &hdelFailCmdable{Cmdable: c, targetKey: w.targetKey, fail: w.fail}, nil
}

type hdelFailCmdable struct {
	redis.Cmdable
	targetKey string
	fail      *bool
}

func (c *hdelFailCmdable) HDel(ctx context.Context, key string, fields ...string) *redis.IntCmd {
	if *c.fail && key == c.targetKey {
		cmd := redis.NewIntCmd(ctx)
		cmd.SetErr(errors.New("simulated hdel failure"))
		return cmd
	}
	return c.Cmdable.HDel(ctx, key, fields...)
}
