package onboarding

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type fakeScanner struct {
	pages map[domain.EntityKind][][]json.RawMessage
	err   error
}

func (f *fakeScanner) Scan(_ context.Context, kind domain.EntityKind, cursor string, _ int) ([]json.RawMessage, string, error) {
	if f.err != nil {
		return nil, "", f.err
	}
	pages := f.pages[kind]
	idx := 0
	if cursor != "" {
		if _, err := fmt.Sscanf(cursor, "p%d", &idx); err != nil {
			return nil, "", err
		}
	}
	if idx >= len(pages) {
		return nil, "", nil
	}
	next := ""
	if idx+1 < len(pages) {
		next = fmt.Sprintf("p%d", idx+1)
	}
	return pages[idx], next, nil
}

func TestBuildStatusAndHints(t *testing.T) {
	t.Parallel()
	snap := Snapshot{
		Pools: []domain.Pool{{
			ID:   "polp_01KE5Q86002G7PT7N53C4F5A0S",
			Name: "oci_arc_generic",
		}},
		Profiles: []domain.ExecutionProfile{{
			ID:          "prf_01KE5Q8600YP1F1M7WM20HANKA",
			TimeoutSec:  3600,
			CachePolicy: "none",
		}},
		Systems: []domain.System{
			{ID: "sys_01KE5Q86002G7PT7N53C4F5A0S", Status: domain.SystemOnline},
			{ID: "sys_01KE5Q86002G7PT7N53C4F5A0T", Status: domain.SystemPaused},
		},
	}
	pol := &domain.PlatformPolicy{DispatchMode: domain.DispatchShadow}
	st := BuildStatus(1, pol, snap)
	if !st.Bootstrapped || st.ConfigRevision != 1 || st.ETag != `"rev-1"` {
		t.Fatalf("unexpected status header: %+v", st)
	}
	if st.DefaultPoolID != "polp_01KE5Q86002G7PT7N53C4F5A0S" || st.DefaultProfileID != "prf_01KE5Q8600YP1F1M7WM20HANKA" {
		t.Fatalf("unexpected defaults: %+v", st)
	}
	if st.SystemCount != 2 || st.OnlineSystemCount != 1 || st.SourceCount != 0 {
		t.Fatalf("unexpected counts: %+v", st)
	}
	if len(st.ReadinessHints) < 2 {
		t.Fatalf("expected hints for missing source and shadow mode, got %v", st.ReadinessHints)
	}

	unboot := BuildStatus(0, nil, Snapshot{})
	if unboot.Bootstrapped || len(unboot.ReadinessHints) == 0 {
		t.Fatalf("expected unbootstrapped status with hints, got %+v", unboot)
	}

	livePol := &domain.PlatformPolicy{DispatchMode: domain.DispatchLive}
	snap.Sources = []domain.Source{{ID: "src_01KE5Q86002G7PT7N53C4F5A0S"}}
	ready := BuildStatus(2, livePol, snap)
	if ready.DefaultSourceID != "src_01KE5Q86002G7PT7N53C4F5A0S" || len(ready.ReadinessHints) != 1 {
		t.Fatalf("expected single ready hint, got %+v", ready)
	}
}

func TestLoadSnapshotPaginationAndSorting(t *testing.T) {
	t.Parallel()
	rawPoolB, _ := json.Marshal(domain.Pool{ID: "polp_01KE5Q86002G7PT7N53C4F5A0T", Name: "b"})
	rawPoolA, _ := json.Marshal(domain.Pool{ID: "polp_01KE5Q86002G7PT7N53C4F5A0S", Name: "a"})
	scanner := &fakeScanner{
		pages: map[domain.EntityKind][][]json.RawMessage{
			domain.KindPool: {{rawPoolB}, {rawPoolA}},
		},
	}
	snap, err := LoadSnapshot(context.Background(), scanner, 0)
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	if len(snap.Pools) != 2 || snap.Pools[0].Name != "a" || snap.Pools[1].Name != "b" {
		t.Fatalf("expected sorted pools, got %+v", snap.Pools)
	}
}

func TestPlanCIRepository(t *testing.T) {
	t.Parallel()
	now := time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	snap := Snapshot{
		Pools: []domain.Pool{{
			ID:   "polp_01KE5Q86002G7PT7N53C4F5A0S",
			Name: "oci_arc_generic",
		}},
		Profiles: []domain.ExecutionProfile{{
			ID:                      "prf_01KE5Q8600YP1F1M7WM20HANKA",
			PreferredIsolationOrder: []string{"oci_arc_partial_pod"},
			TimeoutSec:              3600,
			CachePolicy:             "none",
		}},
		Rules: []domain.Rule{{
			Weights:        map[string]float64{"fit": 0.5},
			PsiThresholds:  map[string]float64{"max_age_ms": 30000},
			TierHysteresis: 0.1,
		}},
	}
	seq := 0
	newID := func(kind domain.EntityKind) (string, error) {
		seq++
		prefix := map[domain.EntityKind]string{
			domain.KindSecretRef: "sec_",
			domain.KindSource:    "src_",
			domain.KindRule:      "rul_",
		}[kind]
		return fmt.Sprintf("%s01KE5Q86002G7PT7N53C4F5A0%d", prefix, seq), nil
	}

	plan, err := PlanCIRepository(CIRepositoryRequest{
		Repository: "GroepOnline/example-app",
		Labels:     []string{"self-hosted", "linux", "self-hosted"},
		Pool:       "oci_arc_generic",
	}, &domain.PlatformPolicy{DispatchMode: domain.DispatchShadow}, snap, now, newID)
	if err != nil {
		t.Fatalf("PlanCIRepository: %v", err)
	}
	if len(plan.Resources) != 3 {
		t.Fatalf("expected 3 resources (SecretRef, Source, Rule), got %d", len(plan.Resources))
	}
	if plan.Result.TenantID != "GroepOnline" || plan.Result.PoolName != "oci_arc_generic" || len(plan.Result.Labels) != 2 {
		t.Fatalf("unexpected plan result: %+v", plan.Result)
	}

	// Existing secret_ref_id skips creating a new SecretRef.
	plan2, err := PlanCIRepository(CIRepositoryRequest{
		Repository:   "GroepOnline/example-app",
		Labels:       []string{"linux"},
		SecretRefID:  "sec_01KE5Q86002G7PT7N53C4F5A0S",
		DispatchMode: "live",
	}, nil, snap, now, newID)
	if err != nil {
		t.Fatalf("PlanCIRepository with existing secret ref: %v", err)
	}
	if len(plan2.Resources) != 2 || plan2.ExistingSecRef != "sec_01KE5Q86002G7PT7N53C4F5A0S" || plan2.Result.CanaryPercent != 100 {
		t.Fatalf("unexpected existing-secret plan: %+v", plan2)
	}

	// Error cases.
	badPct := int64(150)
	for _, tc := range []struct {
		name string
		req  CIRepositoryRequest
		want error
	}{
		{"bad repo", CIRepositoryRequest{Repository: "invalid", Labels: []string{"x"}}, ErrValidation},
		{"empty labels", CIRepositoryRequest{Repository: "org/repo", Labels: nil}, ErrValidation},
		{"blank label", CIRepositoryRequest{Repository: "org/repo", Labels: []string{" "}}, ErrValidation},
		{"missing pool", CIRepositoryRequest{Repository: "org/repo", Labels: []string{"x"}, Pool: "nope"}, ErrNotFound},
		{"missing profile", CIRepositoryRequest{Repository: "org/repo", Labels: []string{"x"}, Profile: "prf_missing"}, ErrNotFound},
		{"bad dispatch mode", CIRepositoryRequest{Repository: "org/repo", Labels: []string{"x"}, DispatchMode: "bogus"}, ErrValidation},
		{"bad canary pct", CIRepositoryRequest{Repository: "org/repo", Labels: []string{"x"}, CanaryPercent: &badPct}, ErrValidation},
		{"bad secret ref", CIRepositoryRequest{Repository: "org/repo", Labels: []string{"x"}, SecretRefID: "bad"}, ErrValidation},
	} {
		_, err := PlanCIRepository(tc.req, nil, snap, now, newID)
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: got err=%v, want %v", tc.name, err, tc.want)
		}
	}
}
