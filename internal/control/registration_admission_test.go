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

func TestRegistrationTransitionsSupportEnrollingSubjectAndLegacy(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	pool, onlineSys, _, _, _ := seedBasicInfra(t, h)
	sysA := createRegistrationSystem(t, h, "sys-with-sub", onlineSys.AdapterTypeID, pool.ID, domain.SystemPending)
	sysB := createRegistrationSystem(t, h, "sys-legacy", onlineSys.AdapterTypeID, pool.ID, domain.SystemPending)

	seedWithSubject := func(subject string) domain.Registration {
		t.Helper()
		id, err := h.ids.NewEntityID(domain.KindRegistration)
		if err != nil {
			t.Fatal(err)
		}
		now := h.clock.Now().UTC()
		reg := domain.Registration{
			Envelope:         domain.Envelope{ID: id, SchemaVersion: domain.SchemaV1, Revision: 1, CreatedAt: now, UpdatedAt: now},
			Status:           domain.RegistrationPending,
			Resources:        domain.Resources{CPUMillis: 8000, MemoryBytes: 8192},
			Capabilities:     []string{"linux", "moby-rootless"},
			EnrollingSubject: subject,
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

	regWithSubApprove := seedWithSubject("node:cluster-1:runner-a")
	if _, err := h.svc.ApproveRegistration(ctx, MutateOptions{
		IdempotencyKey: "approve-with-sub",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, regWithSubApprove.ID, RegistrationBinding{SystemID: sysA.ID, SystemRevision: 1}); err != nil {
		t.Fatalf("ApproveRegistration with enrolling_subject: %v", err)
	}
	got, _, err := h.svc.GetRegistration(ctx, regWithSubApprove.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != domain.RegistrationApproved || got.EnrollingSubject != "node:cluster-1:runner-a" {
		t.Fatalf("approved registration=%+v, want status=approved enrolling_subject preserved", got)
	}

	regLegacyApprove := seedWithSubject("")
	if _, err := h.svc.ApproveRegistration(ctx, MutateOptions{
		IdempotencyKey: "approve-legacy",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, regLegacyApprove.ID, RegistrationBinding{SystemID: sysB.ID, SystemRevision: 1}); err != nil {
		t.Fatalf("ApproveRegistration legacy: %v", err)
	}
	gotLegacy, _, err := h.svc.GetRegistration(ctx, regLegacyApprove.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotLegacy.Status != domain.RegistrationApproved || gotLegacy.EnrollingSubject != "" {
		t.Fatalf("legacy approved registration=%+v", gotLegacy)
	}

	regWithSubReject := seedWithSubject("node:cluster-1:runner-b")
	if _, err := h.svc.RejectRegistration(ctx, MutateOptions{
		IdempotencyKey: "reject-with-sub",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, regWithSubReject.ID); err != nil {
		t.Fatalf("RejectRegistration with enrolling_subject: %v", err)
	}
	gotRej, _, err := h.svc.GetRegistration(ctx, regWithSubReject.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotRej.Status != domain.RegistrationRejected || gotRej.EnrollingSubject != "node:cluster-1:runner-b" {
		t.Fatalf("rejected registration=%+v", gotRej)
	}

	regLegacyReject := seedWithSubject("")
	if _, err := h.svc.RejectRegistration(ctx, MutateOptions{
		IdempotencyKey: "reject-legacy",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
	}, regLegacyReject.ID); err != nil {
		t.Fatalf("RejectRegistration legacy: %v", err)
	}
}
