package control

import (
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func TestPoolConversionRoundTrip(t *testing.T) {
	now := time.Date(2026, 11, 28, 1, 0, 0, 0, time.UTC)
	in := domain.Pool{
		Envelope: domain.Envelope{ID: "polp_1", SchemaVersion: domain.SchemaV1, Revision: 3, CreatedAt: now, UpdatedAt: now},
		Name:     "pool",
		Tiers:    []domain.PoolTier{{Tier: 2, Placement: domain.PlacementSpread}},
	}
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
