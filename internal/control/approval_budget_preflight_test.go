package control

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func budgetApprovalHarness(t *testing.T) (*testControlHarness, context.Context, domain.Budget, domain.Approval) {
	t.Helper()
	h := newTestControlHarness(t, func(c *Config, _ *Dependencies) {
		c.ApprovalPolicy.Required = map[domain.ApprovalAction]bool{domain.ApprovalBudgetsIncrease: true}
	})
	ctx := context.Background()
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "k-budget-preflight"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowRolling24h, Limit: 100,
	})
	if err != nil {
		t.Fatalf("create budget: %v", err)
	}
	apr, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "k-apr-preflight"}, domain.Approval{
		Action: domain.ApprovalBudgetsIncrease, ResourceID: bud.ID,
	})
	if err != nil {
		t.Fatalf("create approval: %v", err)
	}
	apr.Status = domain.ApprovalApproved
	if _, _, err := h.svc.PutApproval(ctx, apr.ID, approvalDecisionOptions(`"rev-1"`), apr); err != nil {
		t.Fatalf("approve: %v", err)
	}
	return h, ctx, bud, apr
}

// Regression: an approval must not be spent by a request that the guarded
// mutation then rejects with 412. PutBudget used to consume before putEntity ran
// its If-Match check, so a stale revision burned a valid approval.
func TestPutBudgetRejectedPreconditionKeepsApproval(t *testing.T) {
	h, ctx, bud, apr := budgetApprovalHarness(t)
	raised := bud
	raised.Limit = 200
	opts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-99"`)}, IdempotencyKey: "k-budget-raise"}

	if _, _, err := h.svc.PutBudget(ctx, bud.ID, opts, raised); err == nil {
		t.Fatal("expected a precondition failure for a stale If-Match")
	} else if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodePreconditionFailed {
		t.Fatalf("want precondition_failed, got %v", err)
	}

	after, _, err := h.svc.GetApproval(ctx, apr.ID)
	if err != nil {
		t.Fatalf("read approval: %v", err)
	}
	if after.Consumption != nil {
		t.Fatalf("approval was consumed by a rejected mutation: %+v", after.Consumption)
	}

	// The same approval still authorizes the corrected retry.
	opts.Precondition = Precondition{IfMatch: ptrStr(`"rev-1"`)}
	if _, rev, err := h.svc.PutBudget(ctx, bud.ID, opts, raised); err != nil || rev != 2 {
		t.Fatalf("retry with the same approval: rev=%d err=%v", rev, err)
	}
	consumed, _, err := h.svc.GetApproval(ctx, apr.ID)
	if err != nil {
		t.Fatalf("read approval: %v", err)
	}
	if consumed.Consumption == nil {
		t.Fatal("approval not consumed by the successful mutation")
	}
	if !consumed.Consumption.ConsumedAt.Equal(consumed.UpdatedAt) {
		t.Fatalf("consumed_at %s != updated_at %s", consumed.Consumption.ConsumedAt, consumed.UpdatedAt)
	}
}

// The consumed short-circuit is what makes an identical guarded mutation
// resumable after a crash. Replaying it must neither fail nor mint a second
// approval.
func TestRequireApprovalReplayOfConsumedMutationShortCircuits(t *testing.T) {
	h, ctx, bud, apr := budgetApprovalHarness(t)
	raised := bud
	raised.Limit = 200
	opts := MutateOptions{Precondition: Precondition{IfMatch: ptrStr(`"rev-1"`)}, IdempotencyKey: "k-budget-replay"}

	if _, _, err := h.svc.PutBudget(ctx, bud.ID, opts, raised); err != nil {
		t.Fatalf("guarded mutation: %v", err)
	}
	reqHash, err := canonicalRequestHash("put:budget", bud.ID, raised)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.svc.requireApproval(ctx, domain.ApprovalBudgetsIncrease, bud.ID, opts, "put:budget:"+reqHash); err != nil {
		t.Fatalf("replay of the same guarded mutation should short-circuit: %v", err)
	}
	page, err := h.svc.ListApprovals(ctx, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].ID != apr.ID {
		t.Fatalf("replay created another approval: %d records", len(page.Items))
	}
}

type racingBudgetStore struct {
	*memStore
	raced bool
}

func (r *racingBudgetStore) SaveWithJournal(ctx context.Context, kind domain.EntityKind, payload json.RawMessage, ifMatch int64, mutationID string, journal json.RawMessage, journalTTL time.Duration, lifecycle string) (int64, error) {
	if kind != domain.KindBudget || r.raced {
		return r.memStore.SaveWithJournal(ctx, kind, payload, ifMatch, mutationID, journal, journalTTL, lifecycle)
	}
	var env struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(payload, &env); err != nil {
		return 0, err
	}
	r.mu.Lock()
	ent, ok := r.entities[kind][env.ID]
	if ok {
		ent.rev++
		r.entities[kind][env.ID] = ent
	}
	r.mu.Unlock()
	r.raced = true
	return 0, redisstore.ErrRevisionMismatch
}

// Regression for the remaining race after the initial If-Match check: another
// writer can win before SaveWithJournal. The atomic journal miss proves the
// guarded write never happened, so its approval spend is compensated and the
// same approval remains usable for the corrected retry.
func TestPutBudgetLostCASRestoresApproval(t *testing.T) {
	var racing *racingBudgetStore
	h := newTestControlHarness(t, func(c *Config, d *Dependencies) {
		c.ApprovalPolicy.Required = map[domain.ApprovalAction]bool{domain.ApprovalBudgetsIncrease: true}
		base := d.Entities.(*memStore)
		racing = &racingBudgetStore{memStore: base}
		d.Entities = racing
	})
	ctx := context.Background()
	bud, _, err := h.svc.CreateBudget(ctx, MutateOptions{IdempotencyKey: "k-budget-cas-race"}, domain.Budget{
		Unit: domain.UnitCredits, Window: domain.WindowRolling24h, Limit: 100,
	})
	if err != nil {
		t.Fatalf("create budget: %v", err)
	}
	apr, _, err := h.svc.CreateApproval(ctx, MutateOptions{IdempotencyKey: "k-apr-cas-race"}, domain.Approval{
		Action: domain.ApprovalBudgetsIncrease, ResourceID: bud.ID,
	})
	if err != nil {
		t.Fatalf("create approval: %v", err)
	}
	apr.Status = domain.ApprovalApproved
	if _, _, err := h.svc.PutApproval(ctx, apr.ID, approvalDecisionOptions(`"rev-1"`), apr); err != nil {
		t.Fatalf("approve: %v", err)
	}

	raised := bud
	raised.Limit = 200
	if _, _, err := h.svc.PutBudget(ctx, bud.ID, MutateOptions{
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-1"`)},
		IdempotencyKey: "k-budget-lost-cas",
	}, raised); err == nil {
		t.Fatal("expected the losing CAS to fail")
	} else if ce, ok := AsControlError(err); !ok || ce.Code != ErrCodePreconditionFailed {
		t.Fatalf("want precondition_failed, got %v", err)
	}

	after, _, err := h.svc.GetApproval(ctx, apr.ID)
	if err != nil {
		t.Fatalf("read approval: %v", err)
	}
	if after.Consumption != nil {
		t.Fatalf("approval stayed consumed after a mutation that never committed: %+v", after.Consumption)
	}

	if _, rev, err := h.svc.PutBudget(ctx, bud.ID, MutateOptions{
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-2"`)},
		IdempotencyKey: "k-budget-corrected-cas",
	}, raised); err != nil || rev != 3 {
		t.Fatalf("corrected retry with restored approval: rev=%d err=%v", rev, err)
	}
	consumed, _, err := h.svc.GetApproval(ctx, apr.ID)
	if err != nil {
		t.Fatalf("read approval: %v", err)
	}
	if consumed.Consumption == nil {
		t.Fatal("restored approval was not consumed by the successful retry")
	}
}
