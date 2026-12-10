package control

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func contractDigest(ch byte) string {
	return "sha256:" + strings.Repeat(string(ch), 64)
}

func contractImpact() *domain.JobImpact {
	return &domain.JobImpact{
		WorkloadID:       "workload",
		WorkloadVersion:  "1",
		Repo:             "GroepOnline/chefgroep-status",
		HeadSHA:          strings.Repeat("a", 40),
		CurrentHeadSHA:   strings.Repeat("a", 40),
		TreeSHA:          strings.Repeat("b", 40),
		Command:          "npm test",
		LockfileDigest:   contractDigest('c'),
		Platform:         "linux/amd64",
		PolicyDigest:     contractDigest('d'),
		ScanFreshnessSec: 300,
		ScannedAt:        time.Date(2026, 11, 27, 12, 0, 0, 0, time.UTC),
		DependencyClosure: []domain.ImpactDependency{
			{Name: "node", Digest: contractDigest('e')},
		},
		UnknownChanges: true,
	}
}

func TestJobImpactRoundTripThroughGeneratedContract(t *testing.T) {
	job := domain.Job{Impact: contractImpact()}
	generated, err := generatedJobFromDomain(job)
	if err != nil {
		t.Fatal(err)
	}
	if generated.Impact == nil {
		t.Fatal("generated Job contract dropped impact")
	}
	roundTrip, err := domainJobFromGenerated(generated)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(job.Impact, roundTrip.Impact) {
		t.Fatalf("impact round trip mismatch:\n%+v\n%+v", job.Impact, roundTrip.Impact)
	}
}

func TestDecisionTraceImpactRoundTripThroughGeneratedContract(t *testing.T) {
	reused := "job_01H8X6R5H6NGQP4WY3D0KZ4S05"
	trace := domain.DecisionTrace{Impact: &domain.TraceImpact{
		IdentitySHA256:   contractDigest('f'),
		Inputs:           *contractImpact(),
		ScanFresh:        true,
		ReuseDecision:    domain.ImpactReuseDropQueued,
		ReusedJobID:      &reused,
		SupersededJobIDs: []string{},
		Reason:           "reused_queued_match",
	}}
	generated, err := convertJSON[domain.DecisionTrace, DecisionTrace](trace)
	if err != nil {
		t.Fatal(err)
	}
	if generated.Impact == nil {
		t.Fatal("generated DecisionTrace contract dropped impact")
	}
	roundTrip, err := convertJSON[DecisionTrace, domain.DecisionTrace](generated)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(trace.Impact, roundTrip.Impact) {
		t.Fatalf("trace impact round trip mismatch:\n%+v\n%+v", trace.Impact, roundTrip.Impact)
	}
}
