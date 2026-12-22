package domain

import (
	"strings"
	"testing"
	"time"
)

func sampleArtifactJob() Job {
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	return Job{
		Envelope: Envelope{
			ID:            "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			SchemaVersion: SchemaV1,
			Revision:      1,
			CreatedAt:     now,
			UpdatedAt:     now,
		},
		TenantID:       "tenant-1",
		PoolID:         "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		SourceID:       "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		ProfileID:      "prf_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		TrustTier:      "trusted",
		IdempotencyKey: "idem-art-1",
		State:          JobQueued,
		HandoffMode:    HandoffJITEphemeral,
		EstimatedUnits: 1,
		Impact: &JobImpact{
			WorkloadID:        "ci-build",
			WorkloadVersion:   "v1",
			Repo:              "GroepOnline/Smart-load-orchestra",
			HeadSHA:           strings.Repeat("a", 40),
			TreeSHA:           strings.Repeat("b", 40),
			Command:           "go test ./...",
			LockfileDigest:    "sha256:" + strings.Repeat("1", 64),
			Platform:          "linux/amd64",
			PolicyDigest:      "sha256:" + strings.Repeat("2", 64),
			ScanFreshnessSec:  60,
			ScannedAt:         now,
			DependencyClosure: []ImpactDependency{},
		},
	}
}

func TestJobImpactArtifactsValidation(t *testing.T) {
	valid := sampleArtifactJob()
	valid.Impact.ArtifactPaths = []string{"dist/app", "reports/**/*.xml", "logs/*.log"}
	valid.Impact.ArtifactFailurePolicy = ArtifactFailurePolicyFail
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid job with artifacts, got %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*JobImpact)
	}{
		{"empty path", func(i *JobImpact) { i.ArtifactPaths = []string{""} }},
		{"leading slash", func(i *JobImpact) { i.ArtifactPaths = []string{"/etc/passwd"} }},
		{"backslash", func(i *JobImpact) { i.ArtifactPaths = []string{`dist\app.exe`} }},
		{"traversal dotdot", func(i *JobImpact) { i.ArtifactPaths = []string{"dist/../secret"} }},
		{"traversal dot", func(i *JobImpact) { i.ArtifactPaths = []string{"./dist/app"} }},
		{"empty segment", func(i *JobImpact) { i.ArtifactPaths = []string{"dist//app"} }},
		{"control char", func(i *JobImpact) { i.ArtifactPaths = []string{"dist/app\n"} }},
		{"too long", func(i *JobImpact) { i.ArtifactPaths = []string{strings.Repeat("a", 1025)} }},
		{"bad glob", func(i *JobImpact) { i.ArtifactPaths = []string{"dist/[unclosed"} }},
		{"invalid policy", func(i *JobImpact) { i.ArtifactFailurePolicy = "explode" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			j := sampleArtifactJob()
			tc.mutate(j.Impact)
			if err := j.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestImpactIdentityUnchangedWhenArtifactsOmitted(t *testing.T) {
	base := sampleArtifactJob()
	baseHash := base.ImpactIdentitySHA256()

	withWarn := sampleArtifactJob()
	withWarn.Impact.ArtifactFailurePolicy = ArtifactFailurePolicyWarn
	if got := withWarn.ImpactIdentitySHA256(); got != baseHash {
		t.Fatalf("default warn policy changed canonical hash: got %s want %s", got, baseHash)
	}

	withEmptyPaths := sampleArtifactJob()
	withEmptyPaths.Impact.ArtifactPaths = []string{}
	if got := withEmptyPaths.ImpactIdentitySHA256(); got != baseHash {
		t.Fatalf("empty artifact paths changed canonical hash: got %s want %s", got, baseHash)
	}

	withPathsA := sampleArtifactJob()
	withPathsA.Impact.ArtifactPaths = []string{"b/*.txt", "a/*.bin"}
	withPathsB := sampleArtifactJob()
	withPathsB.Impact.ArtifactPaths = []string{"a/*.bin", "b/*.txt"}
	hashA := withPathsA.ImpactIdentitySHA256()
	hashB := withPathsB.ImpactIdentitySHA256()
	if hashA == baseHash {
		t.Fatal("non-empty artifact paths should affect canonical hash")
	}
	if hashA != hashB {
		t.Fatalf("artifact path order changed canonical hash: %s != %s", hashA, hashB)
	}

	withFail := sampleArtifactJob()
	withFail.Impact.ArtifactFailurePolicy = ArtifactFailurePolicyFail
	if got := withFail.ImpactIdentitySHA256(); got == baseHash {
		t.Fatal("fail artifact policy should affect canonical hash")
	}
}
