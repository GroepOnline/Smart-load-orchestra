// Package cacheguard validates optional CacheStore foreign-key references for control CRUD.
package cacheguard

import (
	"context"
	"errors"
	"fmt"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// RequireExists returns a pre-mutation guard that verifies cacheStoreID exists
// in entities, returning nil when cacheStoreID is nil or empty.
func RequireExists(
	entities domain.EntityStore,
	cacheStoreID *string,
	onMissing func(msg string, err error) error,
	onErr func(error) error,
) func(context.Context) error {
	if cacheStoreID == nil || *cacheStoreID == "" {
		return nil
	}
	id := *cacheStoreID
	return func(ctx context.Context) error {
		_, _, err := entities.Load(ctx, domain.KindCacheStore, id)
		if errors.Is(err, redisstore.ErrNotFound) {
			return onMissing(fmt.Sprintf("cache_store_id %q does not exist", id), err)
		}
		if err != nil {
			return onErr(err)
		}
		return nil
	}
}
