package bootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// SeedStatusStore is the read-only persistence surface needed to check whether
// the control plane has been seeded with bootstrap state. *redisstore.EntityStore
// implements it.
type SeedStatusStore interface {
	LoadConfigRevision(ctx context.Context) (int64, string, error)
	Scan(ctx context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error)
}

// ErrControlBootstrapUnseeded indicates that neither ConfigRevision nor
// PlatformPolicy exists in Valkey yet.
var ErrControlBootstrapUnseeded = errors.New("control plane bootstrap config is not seeded; start chef-server with --bootstrap-write or CHEF_BOOTSTRAP_WRITE=true")

// CheckInitialConfigSeeded verifies via read-only Valkey probes that either
// ConfigRevision or at least one PlatformPolicy exists. It never mutates state.
func CheckInitialConfigSeeded(ctx context.Context, store SeedStatusStore) error {
	if store == nil {
		return errors.New("bootstrap: nil seed status store")
	}
	if _, _, err := store.LoadConfigRevision(ctx); err == nil {
		return nil
	} else if !errors.Is(err, redisstore.ErrNotFound) {
		return fmt.Errorf("bootstrap: load config revision: %w", err)
	}
	raws, _, err := store.Scan(ctx, domain.KindPlatformPolicy, "", 1)
	if err != nil {
		return fmt.Errorf("bootstrap: scan platform policy: %w", err)
	}
	if len(raws) > 0 {
		return nil
	}
	return ErrControlBootstrapUnseeded
}
