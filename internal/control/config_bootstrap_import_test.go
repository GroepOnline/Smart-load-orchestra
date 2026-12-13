package control

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func readBootstrapFixture(t *testing.T, name string) []byte {
	t.Helper()
	raw, err := os.ReadFile("../bootstrap/testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestImportConfigAcceptsCIRunnersBootstrapBundle(t *testing.T) {
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeNone)
	result, err := bootstrap.Import(
		readBootstrapFixture(t, "workflow-routing.json"),
		readBootstrapFixture(t, "dynamic-ci-capacity-policy.json"),
		readBootstrapFixture(t, "bootstrap-mapping.json"),
		time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC),
	)
	if err != nil {
		t.Fatal(err)
	}
	rawBundle, err := result.MarshalConfigBundle()
	if err != nil {
		t.Fatal(err)
	}
	var bundle ConfigBundle
	if err := json.Unmarshal(rawBundle, &bundle); err != nil {
		t.Fatalf("generated bundle is invalid: %v", err)
	}
	if len(bundle.Resources) != len(result.AdapterTypes)+len(result.Pools)+len(result.Systems)+len(result.ExecutionProfiles)+len(result.Rules) {
		t.Fatalf("generated bundle resources=%d", len(bundle.Resources))
	}

	ctx := context.Background()
	beforeWrites := h.store.writes
	dry, dryRev, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}, DryRun: true}, bundle)
	if err != nil || dry.State != "validated" || dryRev != 2 || h.store.writes != beforeWrites {
		t.Fatalf("dry-run import=%+v rev=%d writes=%d/%d err=%v", dry, dryRev, h.store.writes, beforeWrites, err)
	}
	live, rev, err := h.svc.ImportConfig(ctx, MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, bundle)
	if err != nil || live.State != "accepted" || rev != 2 {
		t.Fatalf("live import=%+v rev=%d err=%v", live, rev, err)
	}

	adapterIDs := map[string]bool{}
	for _, adapter := range result.AdapterTypes {
		adapterIDs[adapter.ID] = true
		if _, _, err := h.store.Load(ctx, domain.KindAdapterType, adapter.ID); err != nil {
			t.Errorf("adapter type %s was not imported: %v", adapter.ID, err)
		}
	}
	for _, system := range result.Systems {
		if !adapterIDs[system.AdapterTypeID] {
			t.Errorf("system %s references adapter outside bundle %s", system.ID, system.AdapterTypeID)
		}
		if _, _, err := h.store.Load(ctx, domain.KindSystem, system.ID); err != nil {
			t.Errorf("system %s was not imported: %v", system.ID, err)
		}
	}
	for _, rule := range result.Rules {
		if _, _, err := h.store.Load(ctx, domain.KindRule, rule.ID); err != nil {
			t.Errorf("rule %s was not imported: %v", rule.ID, err)
		}
	}
}
