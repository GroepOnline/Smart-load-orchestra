package control

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestJobAdmission_ServiceRefsPolicy(t *testing.T) {
	ctx := context.Background()
	h := newTestControlHarness(t)
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeDropIfQueued)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	const (
		pgImg     = "ghcr.io/groeponline/postgres@sha256:1111111111111111111111111111111111111111111111111111111111111111"
		valkeyImg = "ghcr.io/groeponline/valkey@sha256:2222222222222222222222222222222222222222222222222222222222222222"
	)

	prfID, err := h.ids.NewEntityID(domain.KindExecutionProfile)
	if err != nil {
		t.Fatal(err)
	}
	prf.ID = prfID
	prf.ServiceTemplates = map[string]domain.ServiceTemplate{
		"postgres-16": {
			Image:     pgImg,
			Ports:     []int{5432},
			Resources: domain.Resources{CPUMillis: 1000, MemoryBytes: 512 << 20},
		},
		"valkey-8": {
			Image:     valkeyImg,
			Ports:     []int{6379},
			Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 256 << 20},
		},
		"postgres-collide": {
			Image:     pgImg,
			Ports:     []int{5432},
			Resources: domain.Resources{CPUMillis: 500, MemoryBytes: 256 << 20},
		},
	}
	rawPrf, err := json.Marshal(prf)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.store.Create(ctx, domain.KindExecutionProfile, rawPrf); err != nil {
		t.Fatal(err)
	}

	okJob := makeTestJob(pool.ID, src.ID, prf.ID, "t-svc", 10, "svc-ok")
	okJob.ServiceRefs = []string{"postgres-16", "valkey-8"}
	created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-svc-ok", TenantID: "t-svc"}, okJob)
	if err != nil {
		t.Fatalf("expected job with approved non-colliding service_refs to be admitted: %v", err)
	}
	if len(created.ServiceRefs) != 2 {
		t.Fatalf("created.ServiceRefs = %v, want 2 refs", created.ServiceRefs)
	}

	unknownJob := makeTestJob(pool.ID, src.ID, prf.ID, "t-svc", 10, "svc-unknown")
	unknownJob.ServiceRefs = []string{"mysql-8"}
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-svc-unknown", TenantID: "t-svc"}, unknownJob); err == nil {
		t.Fatal("expected unapproved service_ref to be rejected at admission")
	}

	collideJob := makeTestJob(pool.ID, src.ID, prf.ID, "t-svc", 10, "svc-collide")
	collideJob.ServiceRefs = []string{"postgres-16", "postgres-collide"}
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-svc-collide", TenantID: "t-svc"}, collideJob); err == nil {
		t.Fatal("expected colliding loopback ports to be rejected at admission")
	}
}
