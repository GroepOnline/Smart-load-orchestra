package control

import (
	"context"
	"errors"
	"testing"
	"time"

	controlsvc "github.com/GroepOnline/Smart-load-orchestra/internal/control"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type stubPoolService struct {
	page     controlsvc.ListPage[domain.Pool]
	pool     domain.Pool
	rev      int64
	err      error
	lastOpts controlsvc.MutateOptions
	lastID   string
}

func (s *stubPoolService) ListPools(context.Context, string, int) (controlsvc.ListPage[domain.Pool], error) {
	return s.page, s.err
}
func (s *stubPoolService) CreatePool(_ context.Context, opts controlsvc.MutateOptions, p domain.Pool) (domain.Pool, int64, error) {
	s.lastOpts = opts
	return s.pool, s.rev, s.err
}
func (s *stubPoolService) GetPool(_ context.Context, id string) (domain.Pool, int64, error) {
	s.lastID = id
	return s.pool, s.rev, s.err
}
func (s *stubPoolService) PutPool(_ context.Context, id string, opts controlsvc.MutateOptions, p domain.Pool) (domain.Pool, int64, error) {
	s.lastID = id
	s.lastOpts = opts
	return s.pool, s.rev, s.err
}
func (s *stubPoolService) DeletePool(_ context.Context, id string, opts controlsvc.MutateOptions) error {
	s.lastID = id
	s.lastOpts = opts
	return s.err
}

func testDomainPool() domain.Pool {
	now := time.Date(2026, 11, 28, 1, 0, 0, 0, time.UTC)
	return domain.Pool{
		Envelope: domain.Envelope{ID: "polp_1", SchemaVersion: domain.SchemaV1, Revision: 3, CreatedAt: now, UpdatedAt: now},
		Name:     "pool",
		Tiers:    []domain.PoolTier{{Tier: 2, Placement: domain.PlacementSpread}},
	}
}

func TestPoolConversionRoundTrip(t *testing.T) {
	in := testDomainPool()
	generated, err := generatedPoolFromDomain(in)
	if err != nil {
		t.Fatal(err)
	}
	if generated.Id != in.ID || generated.Revision != 3 || generated.Tiers[0].Tier != 2 || generated.Tiers[0].Placement != PoolTiersPlacement(domain.PlacementSpread) {
		t.Fatalf("generated pool=%+v", generated)
	}
	out, err := domainPoolFromGenerated(generated)
	if err != nil {
		t.Fatal(err)
	}
	if out.ID != in.ID || out.Revision != in.Revision || out.Tiers[0] != in.Tiers[0] || out.Name != in.Name {
		t.Fatalf("roundtrip=%+v", out)
	}
}

func TestPoolTransportCreateMapsOptionsAndETag(t *testing.T) {
	dry := true
	stub := &stubPoolService{pool: testDomainPool(), rev: 3}
	adapter := NewPoolTransport(stub, 20)
	body := Pool{Name: "pool", Tiers: []struct {
		Placement PoolTiersPlacement `json:"placement"`
		Tier      int                `json:"tier"`
	}{{Placement: PoolTiersPlacement(domain.PlacementSpread), Tier: 2}}}
	res, err := adapter.CreatePool(context.Background(), CreatePoolRequestObject{
		Params: CreatePoolParams{IdempotencyKey: "idem", DryRun: &dry},
		Body:   &body,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := res.(CreatePool201JSONResponse); !ok {
		t.Fatalf("response type=%T", res)
	}
	if stub.lastOpts.IdempotencyKey != "idem" || !stub.lastOpts.DryRun {
		t.Fatalf("opts=%+v", stub.lastOpts)
	}
	created := res.(CreatePool201JSONResponse)
	if created.Headers.ETag == nil || *created.Headers.ETag != `"rev-3"` {
		t.Fatalf("etag=%v", created.Headers.ETag)
	}
}

func TestPoolTransportErrorPassthrough(t *testing.T) {
	errWant := errors.New("store failed")
	adapter := NewPoolTransport(&stubPoolService{err: errWant}, 20)
	if _, err := adapter.ListPool(context.Background(), ListPoolRequestObject{}); !errors.Is(err, errWant) {
		t.Fatalf("err=%v, want passthrough", err)
	}
}

func TestPoolTransportDeletePrecondition(t *testing.T) {
	stub := &stubPoolService{}
	adapter := NewPoolTransport(stub, 20)
	_, err := adapter.DeletePool(context.Background(), DeletePoolRequestObject{Id: "polp_1", Params: DeletePoolParams{IfMatch: `"rev-3"`}})
	if err != nil {
		t.Fatal(err)
	}
	if stub.lastID != "polp_1" || stub.lastOpts.Precondition.IfMatch == nil || *stub.lastOpts.Precondition.IfMatch != `"rev-3"` {
		t.Fatalf("delete id=%q opts=%+v", stub.lastID, stub.lastOpts)
	}
}
