package control

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/control/onboarding"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func seedBootstrapEntities(t *testing.T, h *testControlHarness) {
	t.Helper()
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeNone)
	for _, item := range []struct {
		kind domain.EntityKind
		path string
	}{
		{domain.KindPool, "../../configs/bootstrap/pool.json"},
		{domain.KindExecutionProfile, "../../configs/bootstrap/execution-profile.json"},
		{domain.KindRule, "../../configs/bootstrap/rule.json"},
	} {
		raw, err := os.ReadFile(item.path)
		if err != nil {
			t.Fatalf("read %s: %v", item.path, err)
		}
		if err := h.store.Create(ctx, item.kind, json.RawMessage(raw)); err != nil {
			t.Fatalf("seed %s: %v", item.kind, err)
		}
	}
}

func TestOnboardingStatusBeforeAndAfterBootstrap(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()

	// Before bootstrap: returns bootstrapped=false with readiness hints.
	emptyStatus, rev0, err := h.svc.GetOnboardingStatus(ctx)
	if err != nil {
		t.Fatalf("GetOnboardingStatus before bootstrap: %v", err)
	}
	if emptyStatus.Bootstrapped || rev0 != 0 || emptyStatus.ETag != `"rev-0"` || len(emptyStatus.ReadinessHints) == 0 {
		t.Fatalf("unexpected pre-bootstrap status: %+v rev=%d", emptyStatus, rev0)
	}

	seedBootstrapEntities(t, h)

	status, rev1, err := h.svc.GetOnboardingStatus(ctx)
	if err != nil {
		t.Fatalf("GetOnboardingStatus after bootstrap: %v", err)
	}
	if !status.Bootstrapped || rev1 != 1 || status.ETag != `"rev-1"` {
		t.Fatalf("unexpected bootstrapped status: %+v rev=%d", status, rev1)
	}
	if status.DefaultPoolID != "polp_01KE5Q86002G7PT7N53C4F5A0S" || status.DefaultProfileID != "prf_01KE5Q8600YP1F1M7WM20HANKA" {
		t.Fatalf("unexpected defaults: %+v", status)
	}
	if status.SourceCount != 0 || status.RuleCount != 1 {
		t.Fatalf("unexpected counts: %+v", status)
	}
}

func TestOnboardCIRepositoryValidationErrors(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedBootstrapEntities(t, h)

	req := onboarding.CIRepositoryRequest{
		Repository: "GroepOnline/smart-demo",
		Labels:     []string{"self-hosted", "linux"},
		Pool:       "oci_arc_generic",
	}

	cases := []struct {
		name       string
		opts       MutateOptions
		wantStatus int
	}{
		{
			name:       "missing_if_match",
			opts:       MutateOptions{IdempotencyKey: "k-no-ifmatch"},
			wantStatus: http.StatusPreconditionRequired,
		},
		{
			name:       "missing_idempotency_key",
			opts:       MutateOptions{Precondition: Precondition{IfMatch: new(`"rev-1"`)}},
			wantStatus: http.StatusBadRequest,
		},
		{
			name: "stale_if_match",
			opts: MutateOptions{
				Precondition:   Precondition{IfMatch: new(`"rev-99"`)},
				IdempotencyKey: "k-stale",
			},
			wantStatus: http.StatusPreconditionFailed,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := h.svc.OnboardCIRepository(ctx, tc.opts, req)
			if err == nil {
				t.Fatalf("expected status %d, got nil error", tc.wantStatus)
			}
			ce, ok := errors.AsType[*ControlError](err)
			if !ok || ce.StatusHint != tc.wantStatus {
				t.Fatalf("got err=%v, want status %d", err, tc.wantStatus)
			}
		})
	}
}

func TestOnboardCIRepositoryDryRunLiveAndReplay(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedBootstrapEntities(t, h)

	req := onboarding.CIRepositoryRequest{
		Repository: "GroepOnline/smart-demo",
		Labels:     []string{"self-hosted", "linux"},
		Pool:       "oci_arc_generic",
	}

	// Dry-run validates without mutating store.
	beforeWrites := h.store.writes
	dry, dryRev, err := h.svc.OnboardCIRepository(ctx, MutateOptions{
		Precondition:   Precondition{IfMatch: new(`"rev-1"`)},
		IdempotencyKey: "k-dry",
		DryRun:         true,
	}, req)
	if err != nil {
		t.Fatalf("dry-run OnboardCIRepository: %v", err)
	}
	if !dry.DryRun || dryRev != 2 || dry.ETag != `"rev-2"` || h.store.writes != beforeWrites {
		t.Fatalf("unexpected dry-run result=%+v rev=%d writes=%d/%d", dry, dryRev, h.store.writes, beforeWrites)
	}

	// Live atomic onboarding persists SecretRef, Source, Rule and advances ConfigRevision.
	opts := MutateOptions{
		Precondition:   Precondition{IfMatch: new(`"rev-1"`)},
		IdempotencyKey: "k-live-1",
	}
	live, rev2, err := h.svc.OnboardCIRepository(ctx, opts, req)
	if err != nil {
		t.Fatalf("live OnboardCIRepository: %v", err)
	}
	if live.DryRun || rev2 != 2 || live.ETag != `"rev-2"` || live.PoolID != "polp_01KE5Q86002G7PT7N53C4F5A0S" {
		t.Fatalf("unexpected live result=%+v rev=%d", live, rev2)
	}
	for _, check := range []struct {
		kind domain.EntityKind
		id   string
	}{
		{domain.KindSecretRef, live.SecretRefID},
		{domain.KindSource, live.SourceID},
		{domain.KindRule, live.RuleID},
	} {
		if _, _, err := h.store.Load(ctx, check.kind, check.id); err != nil {
			t.Fatalf("expected persisted %s %s: %v", check.kind, check.id, err)
		}
	}

	// Idempotent replay with same key returns identical result without bumping revision.
	replay, revReplay, err := h.svc.OnboardCIRepository(ctx, opts, req)
	if err != nil {
		t.Fatalf("replay OnboardCIRepository: %v", err)
	}
	if revReplay != 2 || replay.SourceID != live.SourceID || replay.RuleID != live.RuleID || replay.SecretRefID != live.SecretRefID {
		t.Fatalf("replay mismatch: got %+v rev=%d, want %+v", replay, revReplay, live)
	}

	// Status now reflects source_count=1, rule_count=2, config_revision=2.
	after, revAfter, err := h.svc.GetOnboardingStatus(ctx)
	if err != nil {
		t.Fatalf("GetOnboardingStatus after onboard: %v", err)
	}
	if revAfter != 2 || after.SourceCount != 1 || after.RuleCount != 2 || after.DefaultSourceID != live.SourceID {
		t.Fatalf("unexpected post-onboard status: %+v rev=%d", after, revAfter)
	}
}
