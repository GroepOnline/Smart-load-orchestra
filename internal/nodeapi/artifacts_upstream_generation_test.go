package nodeapi

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
)

func TestPresignUpstreamArtifactsResolvesRedispatchedGenerationViaLatestJobAttemptID(t *testing.T) {
	ctx := context.Background()
	env := newNodeTestEnv(t)
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	upJobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-gen", "trusted", true, []string{"github-app"})

	// Create generation 0 and generation 1 attempts in the real AttemptJobIndexKey.
	// Leave upJob.LatestAttemptID nil so PresignUpstreamArtifacts resolves via LatestJobAttemptID.
	gen0AttID := domain.DeterministicEntityID(domain.KindAttempt, "dispatch", "attempt", upJobID)
	gen1AttID, err := domain.DeterministicGenerationEntityID(domain.KindAttempt, gen0AttID, 1, "dispatch", "attempt", upJobID)
	if err != nil {
		t.Fatalf("DeterministicGenerationEntityID: %v", err)
	}
	if gen1AttID <= gen0AttID {
		t.Fatalf("gen1AttID %q must sort > gen0AttID %q", gen1AttID, gen0AttID)
	}

	now := env.clock.Now().UTC()
	for _, attID := range []string{gen0AttID, gen1AttID} {
		att := domain.Attempt{
			ID: attID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now,
			JobID: upJobID, SystemID: sysID, FenceToken: 1,
			LeaseExpiresAtMs: now.UnixMilli() + 60_000,
			HandoffMode:      domain.HandoffJITEphemeral, IsolationClass: "moby-rootless",
			EstimatedUnits: 1, State: domain.AttemptOffered,
		}
		raw, err := json.Marshal(att)
		if err != nil {
			t.Fatal(err)
		}
		if err := env.entities.Create(ctx, domain.KindAttempt, raw); err != nil {
			t.Fatalf("create attempt %s: %v", attID, err)
		}
	}

	// Claim generation 1 attempt and upload an artifact on it.
	offerTestAttempt(t, env.store, poolID, sysID, gen1AttID, upJobID)
	h := testHandler(t, env, sysID)
	claimResp := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": gen1AttID}, map[string]string{"Idempotency-Key": "claim-gen1"})
	if claimResp.Code != http.StatusOK {
		t.Fatalf("claim gen1 status=%d body=%s", claimResp.Code, claimResp.Body.String())
	}
	var gen1Att Attempt
	if err := json.Unmarshal(claimResp.Body.Bytes(), &gen1Att); err != nil {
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
				ExpiresAt:  now.Add(5 * time.Minute),
				Headers:    headers,
				StorageKey: "trusted/" + req.TenantID + "/" + req.ArtifactPath,
			}, nil
		},
	}
	env.svc.deps.DownloadPresigner = &stubDownloadPresigner{
		fn: func(_ context.Context, req telemetryapi.ArtifactDownloadRequest) (telemetryapi.PresignedArtifactDownload, error) {
			return telemetryapi.PresignedArtifactDownload{
				URL:       "https://s3.local/get/" + req.AttemptID + "/" + req.ArtifactPath,
				ExpiresAt: now.Add(5 * time.Minute),
			}, nil
		},
	}

	digest := sha256.Sum256([]byte("gen1-output"))
	putBody, _ := json.Marshal(map[string]any{
		"artifact_path": "out/result.bin",
		"method":        "PUT",
		"sha256":        hex.EncodeToString(digest[:]),
		"size_bytes":    11,
	})
	putRes, status, _, err := env.svc.PresignArtifact(ctx, sysID, gen1AttID, gen1Att.FenceToken, "out/result.bin", http.MethodPut, "idem-put-gen1", putBody)
	if err != nil || status != http.StatusOK {
		t.Fatalf("PresignArtifact PUT=(%d,%v)", status, err)
	}
	commitBody, _ := json.Marshal(map[string]any{
		"artifact_path": "out/result.bin",
		"upload_id":     putRes.UploadID,
	})
	if _, status, _, err := env.svc.CommitArtifact(ctx, sysID, gen1AttID, gen1Att.FenceToken, "out/result.bin", putRes.UploadID, "idem-commit-gen1", commitBody); err != nil || status != http.StatusOK {
		t.Fatalf("CommitArtifact=(%d,%v)", status, err)
	}

	// Downstream job depends directly on upJobID and requests presigned upstream artifacts.
	downJobID, _ := seedAttemptPolicyEntities(t, env, poolID, "tenant-gen", "trusted", true, []string{"github-app"})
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
			ArtifactInputs: []domain.ArtifactInput{{Path: "out/*.bin", Dest: "in/", Required: true}},
		},
	}
	downJob.Revision = revDown + 1
	updatedDown, _ := json.Marshal(downJob)
	if _, err := env.entities.Save(ctx, domain.KindJob, updatedDown, revDown); err != nil {
		t.Fatal(err)
	}

	downAttID := env.id(t, domain.KindAttempt)
	offerTestAttempt(t, env.store, poolID, sysID, downAttID, downJobID)
	downClaim := doJSON(t, h, http.MethodPost, "/v1/node/"+sysID+"/leases/claim", map[string]any{"attempt_id": downAttID}, map[string]string{"Idempotency-Key": "claim-down-gen1"})
	if downClaim.Code != http.StatusOK {
		t.Fatalf("claim downstream status=%d body=%s", downClaim.Code, downClaim.Body.String())
	}
	var downAtt Attempt
	if err := json.Unmarshal(downClaim.Body.Bytes(), &downAtt); err != nil {
		t.Fatal(err)
	}

	reqBody, _ := json.Marshal(map[string]any{
		"upstream_job_id": upJobID,
		"artifact_path":   "out/*.bin",
	})
	resp, status, _, err := env.svc.PresignUpstreamArtifacts(ctx, sysID, downAttID, downAtt.FenceToken, UpstreamArtifactRequest{
		UpstreamJobID: upJobID,
		ArtifactPath:  "out/*.bin",
	}, "idem-upstream-gen1", reqBody)
	if err != nil || status != http.StatusOK {
		t.Fatalf("PresignUpstreamArtifacts=(%d,%v), want 200", status, err)
	}
	if len(resp.Items) != 1 || !strings.Contains(resp.Items[0].URL, gen1AttID) {
		t.Fatalf("expected artifact URL for gen1 attempt %s, got %+v", gen1AttID, resp.Items)
	}
}
