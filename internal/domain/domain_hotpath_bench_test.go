package domain

import (
	"testing"
	"time"
)

var (
	benchSinkString string
	benchSinkULID   ULID
	benchSinkBytes  []byte
	benchSinkBool   bool
	benchSinkErr    error
	benchSinkCron   CronSpec
	benchSinkTime   time.Time
	benchSinkTimes  []time.Time
)

func BenchmarkULIDString(b *testing.B) {
	u, err := ParseULID("01ARZ3NDEKTSV4RRFFQ69G5FAV")
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchSinkString = u.String()
	}
}

func BenchmarkParseULID(b *testing.B) {
	const raw = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchSinkULID, benchSinkErr = ParseULID(raw)
	}
}

func BenchmarkULIDMarshalText(b *testing.B) {
	u, err := ParseULID("01ARZ3NDEKTSV4RRFFQ69G5FAV")
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchSinkBytes, benchSinkErr = u.MarshalText()
	}
}

func BenchmarkULIDUnmarshalText(b *testing.B) {
	raw := []byte("01ARZ3NDEKTSV4RRFFQ69G5FAV")
	var u ULID
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchSinkErr = u.UnmarshalText(raw)
	}
	benchSinkULID = u
}

func BenchmarkValidateEntityID(b *testing.B) {
	const id = "polp_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchSinkErr = ValidateEntityID(KindPool, id)
	}
}

func BenchmarkNewEntityID(b *testing.B) {
	gen, err := NewULIDGenerator(fixedClock{time.UnixMilli(1700000000000)}, &seqReader{})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchSinkString, benchSinkErr = gen.NewEntityID(KindJob)
	}
}

func BenchmarkParseCron(b *testing.B) {
	const expr = "*/15 0-23/2 1,15 1-6 1-5"
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchSinkCron, benchSinkErr = ParseCron(expr)
	}
}

func BenchmarkCronNextUTC(b *testing.B) {
	spec, err := ParseCron("59 23 * * *")
	if err != nil {
		b.Fatal(err)
	}
	after := time.Date(2026, 5, 10, 0, 1, 0, 0, time.UTC)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchSinkTime, benchSinkErr = spec.Next(after, time.UTC)
	}
}

func BenchmarkCronNextIANA(b *testing.B) {
	loc, err := time.LoadLocation("Europe/Amsterdam")
	if err != nil {
		b.Skipf("tzdata unavailable: %v", err)
	}
	spec, err := ParseCron("59 23 * * 1-5")
	if err != nil {
		b.Fatal(err)
	}
	after := time.Date(2026, 5, 10, 0, 1, 0, 0, time.UTC)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchSinkTime, benchSinkErr = spec.Next(after, loc)
	}
}

func BenchmarkCronBetween(b *testing.B) {
	spec, err := ParseCron("45 6,18 * * *")
	if err != nil {
		b.Fatal(err)
	}
	start := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(2026, 5, 15, 0, 0, 0, 0, time.UTC)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchSinkTimes, benchSinkErr = spec.Between(start, end, time.UTC, 64)
	}
}

func BenchmarkValidSHA256Digest(b *testing.B) {
	const digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchSinkBool = ValidSHA256Digest(digest)
	}
}

func BenchmarkValidGitSHA(b *testing.B) {
	const sha = "0123456789abcdef0123456789abcdef01234567"
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchSinkBool = validGitSHA(sha)
	}
}

func BenchmarkValidExecutionFreshnessRef(b *testing.B) {
	refs := []string{
		"refs/heads/feature/go-autoresearch-21",
		"refs/pull/4281/merge",
		"refs/heads/gh-readonly-queue/main/pr-588-0123456789abcdef0123456789abcdef01234567",
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		benchSinkBool = ValidExecutionFreshnessRef(refs[i%len(refs)])
	}
}

func BenchmarkImpactIdentitySHA256(b *testing.B) {
	grpA := "ci-linux"
	grpB := "ci-arm64"
	timeout := int64(600)
	depth := int64(2)
	job := Job{
		SourceID:  "src_01ARZ3NDEKTSV4RRFFQ69G5FAV",
		TrustTier: "trusted",
		Impact: &JobImpact{
			WorkloadID:          "wl-build-go",
			WorkloadVersion:     "1.0.0",
			Repo:                "GroepOnline/Smart-load-orchestra",
			RepositoryID:        123456,
			HeadSHA:             "0123456789abcdef0123456789abcdef01234567",
			TreeSHA:             "fedcba9876543210fedcba9876543210fedcba98",
			Command:             "go test ./...",
			LockfileDigest:      "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
			Platform:            "linux/amd64",
			PolicyDigest:        "sha256:fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210",
			ScanFreshnessSec:    300,
			ExecutionTimeoutSec: &timeout,
			CheckoutFetchDepth:  &depth,
			ArtifactPaths:       []string{"dist/z.bin", "dist/a.bin", "coverage.out"},
			DependencyClosure: []ImpactDependency{
				{Name: "mod-c", Digest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"},
				{Name: "mod-a", Digest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
				{Name: "mod-b", Digest: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
			},
			SourceEvent: &ImpactSourceEvent{
				EventType:       "pull_request",
				Ref:             "refs/pull/588/merge",
				PullNumber:      588,
				WorkflowPath:    ".github/workflows/verify.yml",
				WorkflowJobID:   "unit",
				WorkflowBlobSHA: "0123456789abcdef0123456789abcdef01234567",
				TriggerEvents:   []string{"push", "pull_request", "merge_group"},
				Selectors: []ImpactWorkflowSelector{
					{Group: &grpB, Labels: []string{"self-hosted", "linux", "arm64"}},
					{Group: &grpA, Labels: []string{"self-hosted", "linux", "x64"}},
					{Labels: []string{"ubuntu-latest", "large"}},
					{Group: &grpA, Labels: []string{"self-hosted", "linux", "amd64"}},
				},
				FindingCodes: []string{"F02", "F01"},
			},
		},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchSinkString = job.ImpactIdentitySHA256()
	}
}

func BenchmarkETag(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		benchSinkString = ETag(42195)
	}
}

func BenchmarkEntityKindPrefix(b *testing.B) {
	kinds := EntityKinds()
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		k := kinds[i%len(kinds)]
		if k.Valid() {
			benchSinkString = k.Prefix()
		}
	}
}
