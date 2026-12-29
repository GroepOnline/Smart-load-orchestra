package nodeapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/telemetryapi"
)

type stubDownloadPresigner struct {
	reqs []telemetryapi.ArtifactDownloadRequest
}

func (s *stubDownloadPresigner) PresignArtifactDownload(_ context.Context, req telemetryapi.ArtifactDownloadRequest) (telemetryapi.PresignedArtifactDownload, error) {
	s.reqs = append(s.reqs, req)
	return telemetryapi.PresignedArtifactDownload{
		URL:       "https://s3.local/get/" + req.TenantID + "/" + req.AttemptID + "/" + req.ArtifactPath,
		ExpiresAt: time.UnixMilli(1700000000000).UTC().Add(5 * time.Minute),
	}, nil
}

func TestListUpstreamArtifactDownloadsLeaseFencedAndTenantIsolated(t *testing.T) {
	ctx := context.Background()
	dlPresigner := &stubDownloadPresigner{}
	env := newNodeTestEnv(t)
	env.svc.deps.Presigner = &stubArtifactPresigner{}
	env.svc.deps.DownloadPresigner = dlPresigner

	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	now := env.clock.Now().UTC()
	srcID := env.id(t, domain.KindSource)
	prfID := env.id(t, domain.KindExecutionProfile)
	upJobID := env.id(t, domain.KindJob)
	upAttID := env.id(t, domain.KindAttempt)
	downJobID := env.id(t, domain.KindJob)
	downAttID := env.id(t, domain.KindAttempt)
	otherJobID := env.id(t, domain.KindJob)

	env.saveEntity(t, domain.KindExecutionProfile, domain.ExecutionProfile{
		Envelope:         domain.Envelope{ID: prfID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		DefaultResources: domain.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30},
		CachePolicy:      "ephemeral",
	})

	// Seed upstream job with LatestAttemptID + claim attempt + presign PUT with SHA-256.
	env.saveEntity(t, domain.KindJob, domain.Job{
		Envelope:        domain.Envelope{ID: upJobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:        "tenant-a",
		PoolID:          poolID,
		SourceID:        srcID,
		ProfileID:       prfID,
		Priority:        10,
		TrustTier:       "trusted",
		HandoffMode:     domain.HandoffJITEphemeral,
		EstimatedUnits:  1,
		IdempotencyKey:  "up-job-key",
		State:           domain.JobSucceeded,
		LatestAttemptID: &upAttID,
		Impact:          &domain.JobImpact{WorkloadID: "w", WorkloadVersion: "v1", Repo: "org/repo"},
	})
	offerTestAttempt(t, env.store, poolID, sysID, upAttID, upJobID)
	upAtt, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-up", []byte(`{"attempt_id":"`+upAttID+`"}`), upAttID)
	if err != nil {
		t.Fatalf("ClaimLease(up): %v", err)
	}
	sum := sha256.Sum256([]byte("compiled-binary"))
	digest := hex.EncodeToString(sum[:])
	if _, _, _, err := env.svc.PresignArtifact(ctx, sysID, upAttID, upAtt.FenceToken, "dist/app.bin", http.MethodPut, "idem-put-1", []byte(`{"artifact_path":"dist/app.bin","method":"PUT"}`), digest); err != nil {
		t.Fatalf("PresignArtifact PUT: %v", err)
	}

	// Seed downstream job declaring direct dependency + ArtifactInputs.
	env.saveEntity(t, domain.KindJob, domain.Job{
		Envelope:       domain.Envelope{ID: downJobID, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		TenantID:       "tenant-a",
		PoolID:         poolID,
		SourceID:       srcID,
		ProfileID:      prfID,
		Priority:       10,
		TrustTier:      "trusted",
		HandoffMode:    domain.HandoffJITEphemeral,
		EstimatedUnits: 1,
		IdempotencyKey: "down-job-key",
		State:          domain.JobRunning,
		DependsOn: []domain.JobDependency{
			{
				JobID: upJobID,
				ArtifactInputs: []domain.ArtifactInput{
					{UpstreamPath: "dist/*.bin", DestPath: "in", Required: true},
				},
			},
		},
		Impact: &domain.JobImpact{WorkloadID: "w2", WorkloadVersion: "v1", Repo: "org/repo"},
	})
	offerTestAttempt(t, env.store, poolID, sysID, downAttID, downJobID)
	downAtt, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-down", []byte(`{"attempt_id":"`+downAttID+`"}`), downAttID)
	if err != nil {
		t.Fatalf("ClaimLease(down): %v", err)
	}

	// GetAttemptJob exposes DependsOn.
	attJob, err := env.svc.GetAttemptJob(ctx, sysID, downAttID)
	if err != nil {
		t.Fatalf("GetAttemptJob: %v", err)
	}
	if len(attJob.DependsOn) != 1 || attJob.DependsOn[0].JobID != upJobID {
		t.Fatalf("GetAttemptJob.DependsOn=%+v, want %s", attJob.DependsOn, upJobID)
	}

	// Authorized lease-fenced read returns presigned GET URL + SHA-256.
	res, err := env.svc.ListUpstreamArtifactDownloads(ctx, sysID, downAttID, downAtt.FenceToken, upJobID, "dist/*.bin")
	if err != nil {
		t.Fatalf("ListUpstreamArtifactDownloads: %v", err)
	}
	if res.UpstreamAttemptID != upAttID || len(res.Artifacts) != 1 {
		t.Fatalf("unexpected response: %+v", res)
	}
	if res.Artifacts[0].ArtifactPath != "dist/app.bin" || res.Artifacts[0].SHA256 != digest {
		t.Fatalf("unexpected artifact entry: %+v", res.Artifacts[0])
	}

	// Wrong fence token rejected with ErrConflict.
	if _, err := env.svc.ListUpstreamArtifactDownloads(ctx, sysID, downAttID, downAtt.FenceToken+99, upJobID, "dist/*.bin"); !errors.Is(err, ErrConflict) {
		t.Fatalf("wrong fence err=%v, want ErrConflict", err)
	}
	// Non-direct upstream rejected with ErrForbidden.
	if _, err := env.svc.ListUpstreamArtifactDownloads(ctx, sysID, downAttID, downAtt.FenceToken, otherJobID, "dist/*.bin"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("non-direct upstream err=%v, want ErrForbidden", err)
	}
	// Undeclared artifact path rejected with ErrForbidden.
	if _, err := env.svc.ListUpstreamArtifactDownloads(ctx, sysID, downAttID, downAtt.FenceToken, upJobID, "secrets/key.pem"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("undeclared path err=%v, want ErrForbidden", err)
	}
}
