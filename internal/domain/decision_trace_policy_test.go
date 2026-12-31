package domain

import "testing"

func TestDecisionTracePolicyMetadataValidation(t *testing.T) {
	base := func() *DecisionTrace {
		return &DecisionTrace{
			Envelope:   env("trc"),
			JobID:      "job_01ARZ3NDEKTSV4RRFFQ69G5FAV",
			Candidates: []TraceCandidate{},
		}
	}

	validDigest := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	for _, role := range []string{"", "active", "canary"} {
		dt := base()
		dt.PolicyRole = role
		dt.PolicyDigest = validDigest
		if err := dt.Validate(); err != nil {
			t.Fatalf("role=%q unexpectedly rejected: %v", role, err)
		}
	}

	badRole := base()
	badRole.PolicyRole = "shadow"
	if err := badRole.Validate(); err == nil {
		t.Fatal("expected invalid policy_role to fail validation")
	}

	for _, badDigest := range []string{"short", "ZZZZ456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"} {
		dt := base()
		dt.PolicyRole = "active"
		dt.PolicyDigest = badDigest
		if err := dt.Validate(); err == nil {
			t.Fatalf("expected invalid policy_digest %q to fail validation", badDigest)
		}
	}
}
