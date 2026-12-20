package control

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func seedRegistrationFixture(t *testing.T, h *testControlHarness, resources domain.Resources, capabilities []string) domain.Registration {
	t.Helper()
	ctx := context.Background()
	id, err := h.ids.NewEntityID(domain.KindRegistration)
	if err != nil {
		t.Fatal(err)
	}
	now := h.clock.Now().UTC()
	reg := domain.Registration{
		Envelope:     domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
		Status:       domain.RegistrationPending,
		Resources:    resources,
		Capabilities: capabilities,
	}
	raw, err := json.Marshal(reg)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.Create(ctx, domain.KindRegistration, raw); err != nil {
		t.Fatal(err)
	}
	return reg
}

func createRegistrationSystem(t *testing.T, h *testControlHarness, key, adapterID, poolID string, status domain.SystemStatus) domain.System {
	t.Helper()
	sys, _, err := h.svc.CreateSystem(context.Background(), MutateOptions{IdempotencyKey: key}, domain.System{
		AdapterTypeID: adapterID, PoolID: poolID, Tier: 1,
		Resources:          domain.Resources{CPUMillis: 4000, MemoryBytes: 4096},
		SupportedIsolation: []string{"moby-rootless"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{"linux"}, Labels: []string{"amd64"},
		TrustPolicy: "trusted", MaxConcurrency: 1, Status: status,
	})
	if err != nil {
		t.Fatal(err)
	}
	return sys
}

func registrationFitFixture(t *testing.T, h *testControlHarness) (domain.System, domain.Registration) {
	t.Helper()
	pool, onlineSys, _, _, _ := seedBasicInfra(t, h)
	sys := createRegistrationSystem(t, h, "seed-registration-system", onlineSys.AdapterTypeID, pool.ID, domain.SystemPending)
	reg := seedRegistrationFixture(t, h, domain.Resources{CPUMillis: 8000, MemoryBytes: 8192}, []string{"linux", "moby-rootless"})
	return sys, reg
}

func seedRegistrationInflightRecovery(t *testing.T, h *testControlHarness, op, id, key string, reqPayload map[string]any, sagaToken string) {
	t.Helper()
	reqHash, err := canonicalRequestHash(op, id, reqPayload)
	if err != nil {
		t.Fatal(err)
	}
	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	h.store.idem["default:"+op+":"+id+":"+key] = memIdemEntry{state: "IN_PROGRESS", reqHash: reqHash, resourceID: sagaToken, exp: h.clock.Now().Add(-time.Second)}
}

func requireControlStatus(t *testing.T, err error, want int) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected status %d, got nil error", want)
	}
	ce, ok := AsControlError(err)
	if !ok || ce.StatusHint != want {
		t.Fatalf("err=%v, want control status %d", err, want)
	}
}

func TestApproveRegistrationBindsExactPendingSystem(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	sys, reg := registrationFitFixture(t, h)
	binding := RegistrationBinding{SystemID: sys.ID, SystemRevision: 1}

	if _, err := h.svc.ApproveRegistration(ctx, MutateOptions{IdempotencyKey: "registration-approve-missing-precondition"}, reg.ID, binding); true {
		requireControlStatus(t, err, 428)
	}
	if _, err := h.svc.ApproveRegistration(ctx, MutateOptions{IdempotencyKey: "registration-approve-stale", Precondition: Precondition{IfMatch: ptrStr(`"rev-99"`)}}, reg.ID, binding); true {
		requireControlStatus(t, err, 412)
	}
	if _, err := h.svc.ApproveRegistration(ctx, MutateOptions{IdempotencyKey: "registration-approve-stale-system", Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, reg.ID, RegistrationBinding{SystemID: sys.ID, SystemRevision: 99}); true {
		requireControlStatus(t, err, 412)
	}

	res, err := h.svc.ApproveRegistration(ctx, MutateOptions{IdempotencyKey: "registration-approve-1", Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}, Reviewer: "reviewer-1"}, reg.ID, binding)
	if err != nil || res.State != string(domain.RegistrationApproved) {
		t.Fatalf("ApproveRegistration=%+v err=%v", res, err)
	}
	storedRaw, rev, err := h.store.Load(ctx, domain.KindRegistration, reg.ID)
	if err != nil {
		t.Fatal(err)
	}
	var stored domain.Registration
	if err := json.Unmarshal(storedRaw, &stored); err != nil {
		t.Fatal(err)
	}
	if rev != 2 || stored.Status != domain.RegistrationApproved || stored.SystemID == nil || *stored.SystemID != sys.ID {
		t.Fatalf("stored registration rev=%d value=%+v", rev, stored)
	}
	sysStored, sysRev, err := h.svc.GetSystem(ctx, sys.ID)
	if err != nil {
		t.Fatal(err)
	}
	if sysRev != 1 || sysStored.Status != domain.SystemPending {
		t.Fatalf("binding activated or mutated system rev=%d value=%+v", sysRev, sysStored)
	}
	events := h.store.outboxEvents("registration.approve")
	if len(events) != 1 || events[0].Data["reviewer"] != "reviewer-1" || events[0].Data["registration_revision"] != int64(2) || events[0].Data["system_id"] != sys.ID || events[0].Data["system_revision"] != int64(1) {
		t.Fatalf("approval events=%+v", events)
	}

	replayed, err := h.svc.ApproveRegistration(ctx, MutateOptions{IdempotencyKey: "registration-approve-1", Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, reg.ID, binding)
	if err != nil || replayed != res {
		t.Fatalf("replayed=%+v first=%+v err=%v", replayed, res, err)
	}
	if got := len(h.store.outboxEvents("registration.approve")); got != 1 {
		t.Fatalf("replay emitted %d approval events", got)
	}
	if _, err := h.svc.ApproveRegistration(ctx, MutateOptions{IdempotencyKey: "registration-approve-1", Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, reg.ID, RegistrationBinding{SystemID: sys.ID, SystemRevision: 2}); true {
		requireControlStatus(t, err, 422)
	}
	if _, err := h.svc.ApproveRegistration(ctx, MutateOptions{IdempotencyKey: "registration-approve-again", Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}, reg.ID, binding); true {
		requireControlStatus(t, err, 409)
	}

	dryReg := seedRegistrationFixture(t, h, domain.Resources{CPUMillis: 8000, MemoryBytes: 8192}, []string{"linux", "moby-rootless"})
	dry, err := h.svc.ApproveRegistration(ctx, MutateOptions{IdempotencyKey: "registration-approve-dry", DryRun: true, Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, dryReg.ID, binding)
	if err != nil || dry.State != string(domain.RegistrationApproved) {
		t.Fatalf("dry ApproveRegistration=%+v err=%v", dry, err)
	}
	dryRaw, _, err := h.store.Load(ctx, domain.KindRegistration, dryReg.ID)
	if err != nil {
		t.Fatal(err)
	}
	var dryStored domain.Registration
	if err := json.Unmarshal(dryRaw, &dryStored); err != nil {
		t.Fatal(err)
	}
	if dryStored.Status != domain.RegistrationPending || dryStored.SystemID != nil {
		t.Fatalf("dry-run stored registration=%+v", dryStored)
	}
}

func TestApproveRegistrationRequiresExactNodeSystemFit(t *testing.T) {
	for _, tc := range []struct {
		name         string
		resources    domain.Resources
		capabilities []string
		systemStatus domain.SystemStatus
		want         int
	}{
		{"missing isolation capability", domain.Resources{CPUMillis: 8000, MemoryBytes: 8192}, []string{"linux"}, domain.SystemPending, 422},
		{"insufficient cpu", domain.Resources{CPUMillis: 3999, MemoryBytes: 8192}, []string{"linux", "moby-rootless"}, domain.SystemPending, 422},
		{"online system", domain.Resources{CPUMillis: 8000, MemoryBytes: 8192}, []string{"linux", "moby-rootless"}, domain.SystemOnline, 409},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestControlHarness(t)
			ctx := context.Background()
			pool, onlineSys, _, _, _ := seedBasicInfra(t, h)
			sys := createRegistrationSystem(t, h, "seed-fit-system", onlineSys.AdapterTypeID, pool.ID, tc.systemStatus)
			reg := seedRegistrationFixture(t, h, tc.resources, tc.capabilities)
			_, err := h.svc.ApproveRegistration(ctx, MutateOptions{IdempotencyKey: "registration-approve-fit", Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, reg.ID, RegistrationBinding{SystemID: sys.ID, SystemRevision: 1})
			requireControlStatus(t, err, tc.want)
			if _, exists := h.store.idem["default:registration:approve:"+reg.ID+":registration-approve-fit"]; exists {
				t.Fatalf("validation failure left inflight idempotency evidence: %+v", h.store.idem)
			}
		})
	}
}

func TestRejectRegistrationLifecycle(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	reg := seedRegistrationFixture(t, h, domain.Resources{CPUMillis: 1000, MemoryBytes: 1024}, []string{"linux"})

	if _, err := h.svc.RejectRegistration(ctx, MutateOptions{IdempotencyKey: "registration-reject-missing-precondition"}, reg.ID); true {
		requireControlStatus(t, err, 428)
	}
	res, err := h.svc.RejectRegistration(ctx, MutateOptions{IdempotencyKey: "registration-reject-1", Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}, Reviewer: "reviewer-1"}, reg.ID)
	if err != nil || res.State != string(domain.RegistrationRejected) {
		t.Fatalf("RejectRegistration=%+v err=%v", res, err)
	}
	storedRaw, rev, err := h.store.Load(ctx, domain.KindRegistration, reg.ID)
	if err != nil {
		t.Fatal(err)
	}
	var stored domain.Registration
	if err := json.Unmarshal(storedRaw, &stored); err != nil {
		t.Fatal(err)
	}
	if rev != 2 || stored.Status != domain.RegistrationRejected {
		t.Fatalf("stored registration rev=%d value=%+v", rev, stored)
	}
	events := h.store.outboxEvents("registration.reject")
	if len(events) != 1 || events[0].Data["reviewer"] != "reviewer-1" || events[0].Data["registration_revision"] != int64(2) {
		t.Fatalf("rejection events=%+v", events)
	}
	replayed, err := h.svc.RejectRegistration(ctx, MutateOptions{IdempotencyKey: "registration-reject-1", Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, reg.ID)
	if err != nil || replayed != res {
		t.Fatalf("replayed=%+v first=%+v err=%v", replayed, res, err)
	}
	if _, err := h.svc.RejectRegistration(ctx, MutateOptions{IdempotencyKey: "registration-reject-again", Precondition: Precondition{IfMatch: ptrStr(`"rev-2"`)}}, reg.ID); true {
		requireControlStatus(t, err, 409)
	}
}

func TestApproveRegistrationRecoversExactPostMutationState(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	sys, reg := registrationFitFixture(t, h)
	binding := RegistrationBinding{SystemID: sys.ID, SystemRevision: 1}

	crashed := reg
	if err := crashed.Apply(domain.DecisionApprove); err != nil {
		t.Fatal(err)
	}
	crashed.SystemID = &sys.ID
	crashed.Revision = 2
	crashed.UpdatedAt = h.clock.Now().UTC()
	raw, err := json.Marshal(crashed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.store.Save(ctx, domain.KindRegistration, raw, 1); err != nil {
		t.Fatal(err)
	}
	reqPayload := map[string]any{"id": reg.ID, "event": string(domain.DecisionApprove), "if_match": `"rev-1"`, "system_id": sys.ID, "system_revision": int64(1)}
	seedRegistrationInflightRecovery(t, h, "registration:"+string(domain.DecisionApprove), reg.ID, "registration-approve-recover", reqPayload, reg.ID+"#rev:1")

	res, err := h.svc.ApproveRegistration(ctx, MutateOptions{IdempotencyKey: "registration-approve-recover", Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}, Reviewer: "reviewer-1"}, reg.ID, binding)
	if err != nil || res.State != string(domain.RegistrationApproved) {
		t.Fatalf("recovered ApproveRegistration=%+v err=%v", res, err)
	}
	events := h.store.outboxEvents("registration.approve")
	if len(events) != 1 || events[0].Data["registration_revision"] != int64(2) || events[0].Data["system_id"] != sys.ID {
		t.Fatalf("recovery events=%+v", events)
	}
	replayed, err := h.svc.ApproveRegistration(ctx, MutateOptions{IdempotencyKey: "registration-approve-recover", Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}}, reg.ID, binding)
	if err != nil || replayed != res {
		t.Fatalf("recovery replay=%+v first=%+v err=%v", replayed, res, err)
	}
	if got := len(h.store.outboxEvents("registration.approve")); got != 1 {
		t.Fatalf("recovery replay emitted %d events", got)
	}
}

func TestGetRegistration(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	reg := seedRegistrationFixture(t, h, domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}, []string{"linux"})

	got, rev, err := h.svc.GetRegistration(ctx, reg.ID)
	if err != nil {
		t.Fatalf("GetRegistration: %v", err)
	}
	if rev != 1 || got.ID != reg.ID || got.Status != domain.RegistrationPending {
		t.Fatalf("GetRegistration rev=%d got=%+v", rev, got)
	}

	unknownID, err := h.ids.NewEntityID(domain.KindRegistration)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.GetRegistration(ctx, unknownID); true {
		requireControlStatus(t, err, 404)
	}
	if _, _, err := h.svc.GetRegistration(ctx, "not-a-reg-id"); true {
		requireControlStatus(t, err, 400)
	}
}

func TestListRegistrationsFilteringAndPagination(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	sys, reg1 := registrationFitFixture(t, h)
	reg2 := seedRegistrationFixture(t, h, domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}, []string{"linux"})
	reg3 := seedRegistrationFixture(t, h, domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}, []string{"linux"})
	reg4 := seedRegistrationFixture(t, h, domain.Resources{CPUMillis: 4000, MemoryBytes: 4096}, []string{"linux"})

	if _, err := h.svc.ApproveRegistration(ctx, MutateOptions{
		IdempotencyKey: "list-reg-approve-1",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, reg1.ID, RegistrationBinding{SystemID: sys.ID, SystemRevision: 1}); err != nil {
		t.Fatalf("ApproveRegistration: %v", err)
	}
	if _, err := h.svc.RejectRegistration(ctx, MutateOptions{
		IdempotencyKey: "list-reg-reject-2",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, reg2.ID); err != nil {
		t.Fatalf("RejectRegistration: %v", err)
	}

	// Unfiltered pagination returns all 4 registrations in lexicographic ID order.
	p1, err := h.svc.ListRegistrations(ctx, nil, "", 2)
	if err != nil || len(p1.Items) != 2 || p1.NextCursor == "" {
		t.Fatalf("unfiltered page1=%+v err=%v", p1, err)
	}
	p2, err := h.svc.ListRegistrations(ctx, nil, p1.NextCursor, 2)
	if err != nil || len(p2.Items) != 2 || p2.NextCursor != "" {
		t.Fatalf("unfiltered page2=%+v err=%v", p2, err)
	}

	// Status-filtered pagination for pending returns reg3 and reg4 across pages.
	pending := domain.RegistrationPending
	fp1, err := h.svc.ListRegistrations(ctx, &pending, "", 1)
	if err != nil || len(fp1.Items) != 1 || fp1.Items[0].Status != domain.RegistrationPending || fp1.NextCursor == "" {
		t.Fatalf("pending page1=%+v err=%v", fp1, err)
	}
	fp2, err := h.svc.ListRegistrations(ctx, &pending, fp1.NextCursor, 1)
	if err != nil || len(fp2.Items) != 1 || fp2.Items[0].Status != domain.RegistrationPending || fp2.NextCursor != "" {
		t.Fatalf("pending page2=%+v err=%v", fp2, err)
	}
	if fp1.Items[0].ID == fp2.Items[0].ID {
		t.Fatalf("pending pagination returned duplicate id %q", fp1.Items[0].ID)
	}
	gotPending := map[string]bool{fp1.Items[0].ID: true, fp2.Items[0].ID: true}
	if !gotPending[reg3.ID] || !gotPending[reg4.ID] {
		t.Fatalf("pending ids=%v; want %q and %q", gotPending, reg3.ID, reg4.ID)
	}

	// Status-filtered query for approved returns only reg1 with empty NextCursor.
	approved := domain.RegistrationApproved
	ap, err := h.svc.ListRegistrations(ctx, &approved, "", 10)
	if err != nil || len(ap.Items) != 1 || ap.Items[0].ID != reg1.ID || ap.NextCursor != "" {
		t.Fatalf("approved page=%+v err=%v", ap, err)
	}

	// Status-filtered query for rejected returns only reg2 with empty NextCursor.
	rejected := domain.RegistrationRejected
	rp, err := h.svc.ListRegistrations(ctx, &rejected, "", 10)
	if err != nil || len(rp.Items) != 1 || rp.Items[0].ID != reg2.ID || rp.NextCursor != "" {
		t.Fatalf("rejected page=%+v err=%v", rp, err)
	}

	// Invalid status and invalid limits return HTTP 400.
	badStatus := domain.RegistrationStatus("bogus")
	if _, err := h.svc.ListRegistrations(ctx, &badStatus, "", 10); true {
		requireControlStatus(t, err, 400)
	}
	if _, err := h.svc.ListRegistrations(ctx, &pending, "", -1); true {
		requireControlStatus(t, err, 400)
	}
	if _, err := h.svc.ListRegistrations(ctx, nil, "", h.svc.cfg.MaxPageLimit+1); true {
		requireControlStatus(t, err, 400)
	}
}
