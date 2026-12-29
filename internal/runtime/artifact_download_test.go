package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type stubArtifactDownloader struct {
	downloads map[string][]UpstreamArtifactDownload
	bodies    map[string]string
}

func (s *stubArtifactDownloader) PresignUpstreamArtifacts(_ context.Context, _ string, _ int64, req UpstreamArtifactRequest) ([]UpstreamArtifactDownload, error) {
	return s.downloads[req.UpstreamJobID+"|"+req.ArtifactPath], nil
}

func (s *stubArtifactDownloader) FetchPresignedArtifact(_ context.Context, rawURL string, dst io.Writer) (int64, error) {
	n, err := io.WriteString(dst, s.bodies[rawURL])
	return int64(n), err
}

func TestStageUpstreamArtifactsVerifySHA256AndPolicy(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	upJobID := "job_01J00000000000000000000001"
	upAttID := "att_01J00000000000000000000001"
	payload := "compiled-binary-bytes"
	sum := sha256.Sum256([]byte(payload))
	validSHA := hex.EncodeToString(sum[:])

	dl := &stubArtifactDownloader{
		downloads: map[string][]UpstreamArtifactDownload{
			upJobID + "|dist/app.bin": {{
				UpstreamJobID:     upJobID,
				UpstreamAttemptID: upAttID,
				ArtifactPath:      "dist/app.bin",
				URL:               "https://s3.local/app.bin",
				ExpiresAt:         time.Now().Add(time.Minute),
				SHA256:            validSHA,
				SizeBytes:         int64(len(payload)),
			}},
		},
		bodies: map[string]string{
			"https://s3.local/app.bin": payload,
		},
	}

	prep := &jobImpactPreparer{artifactDownloader: dl}
	att := Attempt{ID: "att_01J00000000000000000000002", JobID: "job_01J00000000000000000000002", FenceToken: 1}
	job := AttemptJob{
		JobID: att.JobID,
		DependsOn: []domain.JobDependency{{
			JobID: upJobID,
			ArtifactInputs: []domain.ArtifactInput{{
				Path:     "dist/app.bin",
				Dest:     "staged/app.bin",
				Required: true,
			}},
		}},
		Impact: domain.JobImpact{ArtifactFailurePolicy: domain.ArtifactFailurePolicyFail},
	}

	staged, err := prep.stageUpstreamArtifacts(ctx, att, job, ws)
	if err != nil {
		t.Fatalf("stageUpstreamArtifacts: %v", err)
	}
	if len(staged) != 1 || staged[0].SHA256 != validSHA || staged[0].SizeBytes != int64(len(payload)) {
		t.Fatalf("unexpected staged=%+v", staged)
	}
	gotBytes, err := os.ReadFile(filepath.Join(ws, "staged", "app.bin"))
	if err != nil || string(gotBytes) != payload {
		t.Fatalf("staged file content=%q err=%v, want %q", string(gotBytes), err, payload)
	}

	// Corrupted payload must ALWAYS fail SHA-256 verification even under ArtifactFailurePolicyWarn.
	dl.bodies["https://s3.local/app.bin"] = "tampered-bytes"
	job.Impact.ArtifactFailurePolicy = domain.ArtifactFailurePolicyWarn
	if _, err := prep.stageUpstreamArtifacts(ctx, att, job, ws); err == nil || !strings.Contains(err.Error(), "sha256 mismatch") {
		t.Fatalf("expected sha256 mismatch error, got %v", err)
	}

	// Missing required input: warn policy succeeds, fail policy fails.
	missingJob := AttemptJob{
		JobID: att.JobID,
		DependsOn: []domain.JobDependency{{
			JobID:          upJobID,
			ArtifactInputs: []domain.ArtifactInput{{Path: "dist/missing.bin", Required: true}},
		}},
		Impact: domain.JobImpact{ArtifactFailurePolicy: domain.ArtifactFailurePolicyWarn},
	}
	if _, err := prep.stageUpstreamArtifacts(ctx, att, missingJob, ws); err != nil {
		t.Fatalf("warn policy should tolerate missing required artifact, got %v", err)
	}
	missingJob.Impact.ArtifactFailurePolicy = domain.ArtifactFailurePolicyFail
	if _, err := prep.stageUpstreamArtifacts(ctx, att, missingJob, ws); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("fail policy should reject missing required artifact, got %v", err)
	}

	// Symlink escape inside workspace must fail closed.
	outside := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(ws, "escape-link")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	dl.bodies["https://s3.local/app.bin"] = payload
	symlinkJob := AttemptJob{
		JobID: att.JobID,
		DependsOn: []domain.JobDependency{{
			JobID: upJobID,
			ArtifactInputs: []domain.ArtifactInput{{
				Path:     "dist/app.bin",
				Dest:     "escape-link/pwn.bin",
				Required: true,
			}},
		}},
	}
	if _, err := prep.stageUpstreamArtifacts(ctx, att, symlinkJob, ws); err == nil || !strings.Contains(err.Error(), "symlink") {
		t.Fatalf("expected symlink escape rejection, got %v", err)
	}
}

func TestMeasureArtifactUploadBodyBoundsNonSeekableStreams(t *testing.T) {
	type nonSeekReader struct{ io.Reader }

	// Within limit succeeds and computes SHA-256.
	r, gotSHA, n, err := measureArtifactUploadBody(nonSeekReader{strings.NewReader("hello")}, 16)
	if err != nil || n != 5 || gotSHA == "" {
		t.Fatalf("measureArtifactUploadBody(within limit) = (%v, %q, %d, %v)", r, gotSHA, n, err)
	}
	// Exceeding limit fails closed instead of buffering unbounded memory.
	if _, _, _, err := measureArtifactUploadBody(nonSeekReader{strings.NewReader("0123456789abcdefX")}, 16); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected bounded buffer error, got %v", err)
	}
	// Seekable reader streams without memory buffer cap.
	if _, _, n, err := measureArtifactUploadBody(strings.NewReader("0123456789abcdefX"), 16); err != nil || n != 17 {
		t.Fatalf("seekable reader should succeed without buffering cap: n=%d err=%v", n, err)
	}
}
