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
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
)

type stubDownloadPresigner struct {
	fn func(ctx context.Context, req telemetryapi.ArtifactDownloadRequest) (telemetryapi.PresignedArtifactDownload, error)
}

func (s *stubDownloadPresigner) PresignArtifactDownload(ctx context.Context, req telemetryapi.ArtifactDownloadRequest) (telemetryapi.PresignedArtifactDownload, error) {
	return s.fn(ctx, req)
}

func TestPresignUpstreamArtifactsLeaseFencedAndTenantScoped(t *testing.T) {
	ctx := context.Background()
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	upJobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-art", "trusted", true, []string{"github-app"})
	otherTenantJobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-other", "trusted", true, []string{"github-app"})
	unrelatedJobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-art", "trusted", true, []string{"github-app"})

	// Upstream attempt uploads an artifact with SHA-256 and SizeBytes.
	upAttID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, upAttID, upJobID)
	h := testHandler(t, env, sysID)
	upClaim := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": upAttID}, map[string]string{"Idempotency-Key": "claim-up"})
	if upClaim.Code != http.StatusOK {
		t.Fatalf("claim upstream status=%d body=%s", upClaim.Code, upClaim.Body.String())
	}
	var upAtt Attempt
	if err := json.Unmarshal(upClaim.Body.Bytes(), &upAtt); err != nil {
		t.Fatal(err)
	}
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
	var downloadPresignCalls int
	env.svc.deps.DownloadPresigner = &stubDownloadPresigner{
		fn: func(_ context.Context, req telemetryapi.ArtifactDownloadRequest) (telemetryapi.PresignedArtifactDownload, error) {
			downloadPresignCalls++
			return telemetryapi.PresignedArtifactDownload{
				URL:       "https://s3.local/get/" + req.AttemptID + "/" + req.ArtifactPath + "?n=" + strconv.Itoa(downloadPresignCalls),
				ExpiresAt: env.clock.Now().UTC().Add(5 * time.Minute),
			}, nil
		},
	}
	digestBytes := sha256.Sum256([]byte("hello-artifact"))
	digestHex := hex.EncodeToString(digestBytes[:])
	putBody, _ := json.Marshal(map[string]any{
		"artifact_path": "dist/app.tar.gz",
		"method":        "PUT",
		"sha256":        digestHex,
		"size_bytes":    14,
	})
	presignedPut, status, _, err := env.svc.PresignArtifact(ctx, sysID, upAttID, upAtt.FenceToken, "dist/app.tar.gz", http.MethodPut, "idem-put-up", putBody)
	if err != nil || status != http.StatusOK || presignedPut.UploadID == "" {
		t.Fatalf("PresignArtifact PUT=(%d,%v,upload_id=%q), want 200 with upload_id", status, err, presignedPut.UploadID)
	}
	commitBody, _ := json.Marshal(map[string]any{
		"artifact_path": "dist/app.tar.gz",
		"upload_id":     presignedPut.UploadID,
	})
	if _, status, _, err := env.svc.CommitArtifact(ctx, sysID, upAttID, upAtt.FenceToken, "dist/app.tar.gz", presignedPut.UploadID, "idem-commit-up", commitBody); err != nil || status != http.StatusOK {
		t.Fatalf("CommitArtifact=(%d,%v), want 200", status, err)
	}

	// Persist LatestAttemptID on upJob so PresignUpstreamArtifacts resolves it.
	rawUp, revUp, err := env.entities.Load(ctx, domain.KindJob, upJobID)
	if err != nil {
		t.Fatal(err)
	}
	var upJob domain.Job
	if err := json.Unmarshal(rawUp, &upJob); err != nil {
		t.Fatal(err)
	}
	upJob.LatestAttemptID = &upAttID
	upJob.Revision = revUp + 1
	updatedUp, _ := json.Marshal(upJob)
	if _, err := env.entities.Save(ctx, domain.KindJob, updatedUp, revUp); err != nil {
		t.Fatal(err)
	}

	// Downstream job depends directly on upJobID (and declared cross-tenant job for negative test).
	downJobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-art", "trusted", true, []string{"github-app"})
	rawDown, revDown, err := env.entities.Load(ctx, domain.KindJob, downJobID)
	if err != nil {
		t.Fatal(err)
	}
	var downJob domain.Job
	if err := json.Unmarshal(rawDown, &downJob); err != nil {
		t.Fatal(err)
	}
	downJob.DependsOn = []domain.JobDependency{
		{
			JobID:          upJobID,
			ArtifactInputs: []domain.ArtifactInput{{Path: "dist/*.tar.gz", Dest: "in/", Required: true}},
		},
		{
			JobID: otherTenantJobID,
		},
	}
	downJob.Revision = revDown + 1
	updatedDown, _ := json.Marshal(downJob)
	if _, err := env.entities.Save(ctx, domain.KindJob, updatedDown, revDown); err != nil {
		t.Fatal(err)
	}

	downAttID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, downAttID, downJobID)
	downClaim := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": downAttID}, map[string]string{"Idempotency-Key": "claim-down"})
	if downClaim.Code != http.StatusOK {
		t.Fatalf("claim downstream status=%d body=%s", downClaim.Code, downClaim.Body.String())
	}
	var downAtt Attempt
	if err := json.Unmarshal(downClaim.Body.Bytes(), &downAtt); err != nil {
		t.Fatal(err)
	}

	// GetAttemptJob must expose DependsOn with ArtifactInputs.
	attJob, err := env.svc.GetAttemptJob(ctx, sysID, downAttID)
	if err != nil {
		t.Fatalf("GetAttemptJob: %v", err)
	}
	if len(attJob.DependsOn) != 2 || len(attJob.DependsOn[0].ArtifactInputs) != 1 {
		t.Fatalf("GetAttemptJob DependsOn=%+v, want 2 deps with artifact_inputs", attJob.DependsOn)
	}

	// Valid HTTP POST /v1/node/attempts/{attId}/artifacts/upstream with glob matches dist/app.tar.gz + sha256.
	rec := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+downAttID+"/artifacts/upstream", map[string]any{
		"upstream_job_id": upJobID,
		"artifact_path":   "dist/*.tar.gz",
	}, map[string]string{
		"Idempotency-Key": "idem-upstream-1",
		"X-Fence-Token":   strconv.FormatInt(downAtt.FenceToken, 10),
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("upstream artifacts HTTP status=%d body=%s", rec.Code, rec.Body.String())
	}
	var resp UpstreamArtifactDownloadsResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Items) != 1 || resp.Items[0].ArtifactPath != "dist/app.tar.gz" || resp.Items[0].SHA256 != digestHex || resp.Items[0].SizeBytes != 14 {
		t.Fatalf("unexpected upstream response: %+v", resp.Items)
	}
	assertUpstreamArtifactIdempotencyReplay(t, h, downAttID, upJobID, downAtt.FenceToken, rec.Body.String(), &downloadPresignCalls)

	// Non-direct upstream job must fail closed with ErrForbidden.
	if _, _, _, err := env.svc.PresignUpstreamArtifacts(ctx, sysID, downAttID, downAtt.FenceToken, UpstreamArtifactRequest{
		UpstreamJobID: unrelatedJobID,
		ArtifactPath:  "dist/*.tar.gz",
	}, "idem-upstream-unrelated", nil); !errors.Is(err, ErrForbidden) {
		t.Fatalf("expected ErrForbidden for unrelated upstream, got %v", err)
	}

	// Cross-tenant upstream job must fail closed with ErrForbidden.
	if _, _, _, err := env.svc.PresignUpstreamArtifacts(ctx, sysID, downAttID, downAtt.FenceToken, UpstreamArtifactRequest{
		UpstreamJobID: otherTenantJobID,
		ArtifactPath:  "dist/*.tar.gz",
	}, "idem-upstream-cross-tenant", nil); !errors.Is(err, ErrForbidden) {
		t.Fatalf("expected ErrForbidden for cross-tenant upstream, got %v", err)
	}

	// Wrong fence token must fail closed with ErrConflict.
	if _, _, _, err := env.svc.PresignUpstreamArtifacts(ctx, sysID, downAttID, downAtt.FenceToken+99, UpstreamArtifactRequest{
		UpstreamJobID: upJobID,
		ArtifactPath:  "dist/*.tar.gz",
	}, "idem-upstream-stale-fence", nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for stale fence, got %v", err)
	}
}

func assertUpstreamArtifactIdempotencyReplay(t *testing.T, h http.Handler, downAttID, upJobID string, fence int64, wantBody string, presignCalls *int) {
	t.Helper()
	if *presignCalls != 1 {
		t.Fatalf("downloadPresignCalls=%d, want 1", *presignCalls)
	}
	replayRec := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+downAttID+"/artifacts/upstream", map[string]any{
		"upstream_job_id": upJobID,
		"artifact_path":   "dist/*.tar.gz",
	}, map[string]string{
		"Idempotency-Key": "idem-upstream-1",
		"X-Fence-Token":   strconv.FormatInt(fence, 10),
	})
	if replayRec.Code != http.StatusOK {
		t.Fatalf("upstream replay status=%d body=%s", replayRec.Code, replayRec.Body.String())
	}
	if replayRec.Body.String() != wantBody {
		t.Fatalf("replayed body=%s, want %s", replayRec.Body.String(), wantBody)
	}
	if *presignCalls != 1 {
		t.Fatalf("replay re-invoked DownloadPresigner: calls=%d, want 1", *presignCalls)
	}
	conflictRec := doJSON(t, h, http.MethodPost, "/v1/node/attempts/"+downAttID+"/artifacts/upstream", map[string]any{
		"upstream_job_id": upJobID,
		"artifact_path":   "dist/*.bin",
	}, map[string]string{
		"Idempotency-Key": "idem-upstream-1",
		"X-Fence-Token":   strconv.FormatInt(fence, 10),
	})
	if conflictRec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("idempotency mismatch status=%d body=%s, want 422", conflictRec.Code, conflictRec.Body.String())
	}
}

func TestParseArtifactUploadMetaRejectsMalformedJSON(t *testing.T) {
	if _, _, _, err := parseArtifactUploadMeta([]byte(`{"sha256":`)); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("malformed JSON error = %v, want ErrUnprocessable", err)
	}
	if sha, size, hasSize, err := parseArtifactUploadMeta(nil); err != nil || sha != "" || size != 0 || hasSize {
		t.Fatalf("empty body = (%q, %d, %v, %v), want empty nil", sha, size, hasSize, err)
	}
	if sha, size, hasSize, err := parseArtifactUploadMeta([]byte(`{"size_bytes":0}`)); err != nil || sha != "" || size != 0 || !hasSize {
		t.Fatalf("zero size_bytes = (%q, %d, %v, %v), want hasSize=true", sha, size, hasSize, err)
	}
}

func TestMatchArtifactPatternDoublestarBounded(t *testing.T) {
	if !matchArtifactPattern("a/**/z/*.bin", "a/b/c/z/out.bin") {
		t.Fatal("expected doublestar pattern to match")
	}
	if matchArtifactPattern("a/**/z/*.bin", "a/b/c/y/out.bin") {
		t.Fatal("expected non-matching doublestar pattern to return false")
	}
	// Pathological multi-** pattern against a long non-matching path must finish in O(P*C) time.
	pat := "**/**/**/**/**/**/**/**/**/**/**/**/**/target.bin"
	cand := "a/b/c/d/e/f/g/h/i/j/k/l/m/n/o/p/q/r/s/t/u/v/w/x/y/z/other.txt"
	if matchArtifactPattern(pat, cand) {
		t.Fatal("expected pathological non-matching pattern to return false")
	}
}

func TestPopulateCoreStoresPreservesExistingPorts(t *testing.T) {
	env := newNodeTestEnv(t)
	customOutbox := env.svc.deps.Outbox
	customTickets := env.svc.deps.Tickets
	deps := Dependencies{
		Slots:   env.svc.deps.Slots,
		Clock:   env.clock,
		Outbox:  customOutbox,
		Tickets: customTickets,
	}
	if err := deps.PopulateCoreStores(redisstore.Pin{}, "t1", 1); err != nil {
		t.Fatalf("PopulateCoreStores: %v", err)
	}
	if deps.Outbox != customOutbox {
		t.Fatal("PopulateCoreStores overwrote caller-supplied Outbox")
	}
	if deps.Tickets != customTickets {
		t.Fatal("PopulateCoreStores overwrote caller-supplied Tickets")
	}
	if deps.Idempotency == nil || deps.IDs == nil {
		t.Fatal("PopulateCoreStores did not initialize nil Idempotency/IDs ports")
	}
}

func seedUpstreamJobWithArtifact(t *testing.T, env *nodeTestEnv, h http.Handler, poolID, sysID, tenantID, tier, artifactPath, idemPrefix string) string {
	t.Helper()
	ctx := context.Background()
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, tenantID, tier, true, []string{"github-app"})
	attID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attID, jobID)
	claim := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attID}, map[string]string{"Idempotency-Key": idemPrefix + "-claim"})
	if claim.Code != http.StatusOK {
		t.Fatalf("claim %s status=%d body=%s", idemPrefix, claim.Code, claim.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(claim.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}
	digestBytes := sha256.Sum256([]byte("canary-bytes"))
	putBody, _ := json.Marshal(map[string]any{
		"artifact_path": artifactPath,
		"method":        "PUT",
		"sha256":        hex.EncodeToString(digestBytes[:]),
		"size_bytes":    12,
	})
	presigned, status, _, err := env.svc.PresignArtifact(ctx, sysID, attID, att.FenceToken, artifactPath, http.MethodPut, idemPrefix+"-put", putBody)
	if err != nil || status != http.StatusOK {
		t.Fatalf("PresignArtifact(%s)=(%d,%v), want 200", idemPrefix, status, err)
	}
	commitBody, _ := json.Marshal(map[string]any{"artifact_path": artifactPath, "upload_id": presigned.UploadID})
	if _, status, _, err := env.svc.CommitArtifact(ctx, sysID, attID, att.FenceToken, artifactPath, presigned.UploadID, idemPrefix+"-commit", commitBody); err != nil || status != http.StatusOK {
		t.Fatalf("CommitArtifact(%s)=(%d,%v), want 200", idemPrefix, status, err)
	}
	raw, rev, err := env.entities.Load(ctx, domain.KindJob, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		t.Fatal(err)
	}
	job.LatestAttemptID = &attID
	job.Revision = rev + 1
	updated, _ := json.Marshal(job)
	if _, err := env.entities.Save(ctx, domain.KindJob, updated, rev); err != nil {
		t.Fatal(err)
	}
	return jobID
}

func seedDownstreamAttemptWithDeps(t *testing.T, env *nodeTestEnv, h http.Handler, poolID, sysID, tenantID, tier string, deps []domain.JobDependency, idemKey string) (string, Attempt) {
	t.Helper()
	ctx := context.Background()
	jobID, _ := seedAttemptPolicyEntities(t, env, poolID, tenantID, tier, true, []string{"github-app"})
	raw, rev, err := env.entities.Load(ctx, domain.KindJob, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		t.Fatal(err)
	}
	job.DependsOn = deps
	job.Revision = rev + 1
	updated, _ := json.Marshal(job)
	if _, err := env.entities.Save(ctx, domain.KindJob, updated, rev); err != nil {
		t.Fatal(err)
	}
	attID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, attID, jobID)
	claim := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": attID}, map[string]string{"Idempotency-Key": idemKey})
	if claim.Code != http.StatusOK {
		t.Fatalf("claim downstream %s status=%d body=%s", idemKey, claim.Code, claim.Body.String())
	}
	var att Attempt
	if err := json.Unmarshal(claim.Body.Bytes(), &att); err != nil {
		t.Fatal(err)
	}
	return attID, att
}

func TestPresignUpstreamArtifactsCrossTrustTierForbidden(t *testing.T) {
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	h := testHandler(t, env, sysID)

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
				StorageKey: req.TrustTier + "/" + req.TenantID + "/" + req.ArtifactPath,
			}, nil
		},
	}
	var downloadPresignCalls int
	env.svc.deps.DownloadPresigner = &stubDownloadPresigner{
		fn: func(_ context.Context, req telemetryapi.ArtifactDownloadRequest) (telemetryapi.PresignedArtifactDownload, error) {
			downloadPresignCalls++
			return telemetryapi.PresignedArtifactDownload{
				URL:       "https://s3.local/get/" + req.TrustTier + "/" + req.ArtifactPath,
				ExpiresAt: env.clock.Now().UTC().Add(5 * time.Minute),
			}, nil
		},
	}

	trustedUpID := seedUpstreamJobWithArtifact(t, env, h, poolID, sysID, "tenant-art", "trusted", "dist/canary.txt", "up-trusted")
	untrustedUpID := seedUpstreamJobWithArtifact(t, env, h, poolID, sysID, "tenant-art", "untrusted", "dist/pr.txt", "up-untrusted")

	downSysID := env.createSystemInPool(t, domain.SystemOnline, poolID)
	downH := testHandler(t, env, downSysID)
	untrustedDownAttID, untrustedDownAtt := seedDownstreamAttemptWithDeps(t, env, downH, poolID, downSysID, "tenant-art", "untrusted", []domain.JobDependency{
		{JobID: trustedUpID},
		{JobID: untrustedUpID},
	}, "claim-down-untrusted")
	trustedDownAttID, trustedDownAtt := seedDownstreamAttemptWithDeps(t, env, downH, poolID, downSysID, "tenant-art", "trusted", []domain.JobDependency{
		{JobID: untrustedUpID},
	}, "claim-down-trusted")

	// Untrusted attempt requesting trusted upstream artifact -> HTTP 403, zero presign calls.
	recU2T := doJSON(t, downH, http.MethodPost, "/v1/node/attempts/"+untrustedDownAttID+"/artifacts/upstream", map[string]any{
		"upstream_job_id": trustedUpID,
		"artifact_path":   "dist/canary.txt",
	}, map[string]string{
		"Idempotency-Key": "idem-cross-tier-u2t",
		"X-Fence-Token":   strconv.FormatInt(untrustedDownAtt.FenceToken, 10),
	})
	if recU2T.Code != http.StatusForbidden {
		t.Fatalf("untrusted -> trusted upstream status=%d body=%s, want 403", recU2T.Code, recU2T.Body.String())
	}

	// Trusted attempt requesting untrusted upstream artifact -> HTTP 403, zero presign calls.
	recT2U := doJSON(t, downH, http.MethodPost, "/v1/node/attempts/"+trustedDownAttID+"/artifacts/upstream", map[string]any{
		"upstream_job_id": untrustedUpID,
		"artifact_path":   "dist/pr.txt",
	}, map[string]string{
		"Idempotency-Key": "idem-cross-tier-t2u",
		"X-Fence-Token":   strconv.FormatInt(trustedDownAtt.FenceToken, 10),
	})
	if recT2U.Code != http.StatusForbidden {
		t.Fatalf("trusted -> untrusted upstream status=%d body=%s, want 403", recT2U.Code, recT2U.Body.String())
	}
	if downloadPresignCalls != 0 {
		t.Fatalf("downloadPresignCalls=%d after cross-tier rejections, want 0", downloadPresignCalls)
	}

	// Same-tier untrusted -> untrusted handoff succeeds.
	recSame := doJSON(t, downH, http.MethodPost, "/v1/node/attempts/"+untrustedDownAttID+"/artifacts/upstream", map[string]any{
		"upstream_job_id": untrustedUpID,
		"artifact_path":   "dist/pr.txt",
	}, map[string]string{
		"Idempotency-Key": "idem-same-tier-u2u",
		"X-Fence-Token":   strconv.FormatInt(untrustedDownAtt.FenceToken, 10),
	})
	if recSame.Code != http.StatusOK || downloadPresignCalls != 1 {
		t.Fatalf("same-tier untrusted -> untrusted status=%d calls=%d body=%s, want 200 and 1 call", recSame.Code, downloadPresignCalls, recSame.Body.String())
	}
}
