package domain

import (
	"strings"
	"testing"
	"time"
)

func testImpactDigest(ch byte) string {
	return "sha256:" + strings.Repeat(string(ch), 64)
}

func testImpactGitSHA(ch byte) string {
	return strings.Repeat(string(ch), 40)
}

func testJobImpact() *JobImpact {
	return &JobImpact{
		WorkloadID:       "chefgroep-status:test-build",
		WorkloadVersion:  "1",
		Repo:             "GroepOnline/chefgroep-status",
		HeadSHA:          testImpactGitSHA('a'),
		TreeSHA:          testImpactGitSHA('b'),
		Command:          "npm test",
		LockfileDigest:   testImpactDigest('c'),
		Platform:         "linux/amd64",
		PolicyDigest:     testImpactDigest('d'),
		ScanFreshnessSec: 300,
		ScannedAt:        time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC),
		DependencyClosure: []ImpactDependency{
			{Name: "node", Digest: testImpactDigest('e')},
			{Name: "npm-lock", Digest: testImpactDigest('f')},
		},
	}
}

func TestImpactIdentityChangesWithEveryIdentityInput(t *testing.T) {
	base := Job{SourceID: "src_01H8X6R5H6NGQP4WY3D0KZ4S05", TrustTier: "trusted", Impact: testJobImpact()}
	baseIdentity := base.ImpactIdentitySHA256()
	if !validSHA256Digest(baseIdentity) {
		t.Fatalf("identity %q is not a sha256 digest", baseIdentity)
	}

	cases := map[string]func(*Job){
		"head_sha":           func(j *Job) { j.Impact.HeadSHA = testImpactGitSHA('1') },
		"tree_sha":           func(j *Job) { j.Impact.TreeSHA = testImpactGitSHA('2') },
		"command":            func(j *Job) { j.Impact.Command = "npm run build" },
		"lockfile":           func(j *Job) { j.Impact.LockfileDigest = testImpactDigest('3') },
		"platform":           func(j *Job) { j.Impact.Platform = "linux/arm64" },
		"trust":              func(j *Job) { j.TrustTier = "untrusted" },
		"policy":             func(j *Job) { j.Impact.PolicyDigest = testImpactDigest('4') },
		"scan freshness":     func(j *Job) { j.Impact.ScanFreshnessSec++ },
		"dependency closure": func(j *Job) { j.Impact.DependencyClosure[0].Digest = testImpactDigest('5') },
		"unknown changes":    func(j *Job) { j.Impact.UnknownChanges = true },
		"workload":           func(j *Job) { j.Impact.WorkloadID = "other" },
		"repo":               func(j *Job) { j.Impact.Repo = "GroepOnline/other" },
		"source":             func(j *Job) { j.SourceID = "src_01H8X6R5H6NGQP4WY3D0KZ4S06" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			changed := base
			impact := *base.Impact
			impact.DependencyClosure = append([]ImpactDependency(nil), base.Impact.DependencyClosure...)
			changed.Impact = &impact
			mutate(&changed)
			if got := changed.ImpactIdentitySHA256(); got == baseIdentity {
				t.Fatalf("identity did not change: %q", got)
			}
		})
	}
}

func TestImpactIdentityCanonicalizesDependencyOrderAndExcludesScanTime(t *testing.T) {
	first := Job{SourceID: "src_01H8X6R5H6NGQP4WY3D0KZ4S05", TrustTier: "trusted", Impact: testJobImpact()}
	secondImpact := *first.Impact
	secondImpact.DependencyClosure = []ImpactDependency{
		first.Impact.DependencyClosure[1], first.Impact.DependencyClosure[0],
	}
	secondImpact.ScannedAt = secondImpact.ScannedAt.Add(time.Minute)
	second := first
	second.Impact = &secondImpact
	if first.ImpactIdentitySHA256() != second.ImpactIdentitySHA256() {
		t.Fatal("dependency order or scan time changed canonical impact identity")
	}
}

func TestImpactScanFreshness(t *testing.T) {
	impact := testJobImpact()
	if !impact.ScanFreshAt(impact.ScannedAt.Add(299 * time.Second)) {
		t.Fatal("scan inside freshness window is not fresh")
	}
	if impact.ScanFreshAt(impact.ScannedAt.Add(300*time.Second)) || impact.ScanFreshAt(impact.ScannedAt.Add(-time.Second)) {
		t.Fatal("expired or future scan classified as fresh")
	}
}
