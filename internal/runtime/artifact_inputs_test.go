package runtime

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type fakeArtifactDownloader struct {
	artifacts map[string][]DownloadedArtifact
	err       error
}

func (f *fakeArtifactDownloader) DownloadUpstreamArtifacts(_ context.Context, _ string, _ int64, upstreamJobID, upstreamPath string) ([]DownloadedArtifact, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.artifacts[upstreamJobID+"|"+upstreamPath], nil
}

func newPrepareWithDownloader(t *testing.T, remoteBase string, job AttemptJob, dl ArtifactDownloader) PrepareCommand {
	t.Helper()
	materializer, err := NewExactRepoMaterializer(ExactRepoMaterializerConfig{
		WorkspaceRoot:      filepath.Join(t.TempDir(), "workspaces"),
		RemoteBase:         remoteBase,
		MaterializeTimeout: 30 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	prepare, err := NewJobImpactPrepareCommandWithOptions(JobImpactPrepareOptions{
		Plane:              &fakeAttemptJobPlane{job: job},
		Materializer:       materializer,
		ArtifactDownloader: dl,
		EnvAllow:           []string{"PATH"},
		ProbeTimeout:       time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	return prepare
}

func TestJobImpactPrepareStagesVerifiedUpstreamArtifacts(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	upID := "job_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	payload := []byte("built-binary-contents")
	sum := sha256.Sum256(payload)
	digest := hex.EncodeToString(sum[:])

	impact := validPrepareImpact(sha, tree, "cat in/app.bin")
	impact.ArtifactFailurePolicy = domain.ArtifactFailurePolicyFail
	job := AttemptJob{
		JobID:  "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		Impact: impact,
		DependsOn: []domain.JobDependency{
			{
				JobID: upID,
				ArtifactInputs: []domain.ArtifactInput{
					{UpstreamPath: "dist/app.bin", DestPath: "in/app.bin", Required: true},
				},
			},
		},
	}
	dl := &fakeArtifactDownloader{
		artifacts: map[string][]DownloadedArtifact{
			upID + "|dist/app.bin": {{ArtifactPath: "dist/app.bin", Data: payload, SHA256: digest}},
		},
	}
	prepare := newPrepareWithDownloader(t, remoteBase, job, dl)
	prepared, err := prepare(context.Background(), Attempt{ID: "att_01ARZ3NDEKTSV4RRFFQ69G5FAV", JobID: job.JobID, FenceToken: 1})
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer func() { _ = prepared.Cleanup() }()

	if len(prepared.ArtifactInputs) != 1 || len(prepared.ArtifactInputs[0].StagedPaths) != 1 {
		t.Fatalf("unexpected prepared.ArtifactInputs: %+v", prepared.ArtifactInputs)
	}
	got, err := os.ReadFile(filepath.Join(prepared.Dir, "in", "app.bin"))
	if err != nil {
		t.Fatalf("read staged artifact: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("staged content=%q, want %q", got, payload)
	}
}

func TestJobImpactPrepareRejectsSHA256MismatchAndEnforcesFailurePolicy(t *testing.T) {
	remoteBase, sha, tree := createExactGitRemote(t)
	upID := "job_01ARZ3NDEKTSV4RRFFQ69G5FAW"

	t.Run("sha256 mismatch always fails closed", func(t *testing.T) {
		impact := validPrepareImpact(sha, tree, "true")
		impact.ArtifactFailurePolicy = domain.ArtifactFailurePolicyWarn
		job := AttemptJob{
			JobID:  "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			Impact: impact,
			DependsOn: []domain.JobDependency{
				{JobID: upID, ArtifactInputs: []domain.ArtifactInput{{UpstreamPath: "dist/a", DestPath: "in/a", Required: true}}},
			},
		}
		dl := &fakeArtifactDownloader{
			artifacts: map[string][]DownloadedArtifact{
				upID + "|dist/a": {{ArtifactPath: "dist/a", Data: []byte("tampered"), SHA256: strings.Repeat("0", 64)}},
			},
		}
		prepare := newPrepareWithDownloader(t, remoteBase, job, dl)
		if _, err := prepare(context.Background(), Attempt{ID: "att_01ARZ3NDEKTSV4RRFFQ69G5FAV", JobID: job.JobID, FenceToken: 1}); err == nil || !strings.Contains(err.Error(), "sha256 mismatch") {
			t.Fatalf("expected sha256 mismatch error, got %v", err)
		}
	})

	t.Run("missing required input fails under fail policy", func(t *testing.T) {
		impact := validPrepareImpact(sha, tree, "true")
		impact.ArtifactFailurePolicy = domain.ArtifactFailurePolicyFail
		job := AttemptJob{
			JobID:  "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			Impact: impact,
			DependsOn: []domain.JobDependency{
				{JobID: upID, ArtifactInputs: []domain.ArtifactInput{{UpstreamPath: "dist/missing", DestPath: "in/missing", Required: true}}},
			},
		}
		prepare := newPrepareWithDownloader(t, remoteBase, job, &fakeArtifactDownloader{})
		if _, err := prepare(context.Background(), Attempt{ID: "att_01ARZ3NDEKTSV4RRFFQ69G5FAV", JobID: job.JobID, FenceToken: 1}); err == nil {
			t.Fatal("expected failure on missing required input under fail policy")
		}
	})

	t.Run("missing required input warns under warn policy", func(t *testing.T) {
		impact := validPrepareImpact(sha, tree, "true")
		impact.ArtifactFailurePolicy = domain.ArtifactFailurePolicyWarn
		job := AttemptJob{
			JobID:  "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			Impact: impact,
			DependsOn: []domain.JobDependency{
				{JobID: upID, ArtifactInputs: []domain.ArtifactInput{{UpstreamPath: "dist/missing", DestPath: "in/missing", Required: true}}},
			},
		}
		prepare := newPrepareWithDownloader(t, remoteBase, job, &fakeArtifactDownloader{})
		prepared, err := prepare(context.Background(), Attempt{ID: "att_01ARZ3NDEKTSV4RRFFQ69G5FAV", JobID: job.JobID, FenceToken: 1})
		if err != nil {
			t.Fatalf("expected warn policy to continue, got err=%v", err)
		}
		_ = prepared.Cleanup()
	})
}
