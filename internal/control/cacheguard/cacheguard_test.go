package cacheguard

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type stubStore struct {
	domain.EntityStore
	err error
}

func (s stubStore) Load(context.Context, domain.EntityKind, string) (json.RawMessage, int64, error) {
	return nil, 1, s.err
}

func TestRequireExists(t *testing.T) {
	errMissing := errors.New("missing")
	errOther := errors.New("other")
	onMissing := func(string, error) error { return errMissing }
	onErr := func(error) error { return errOther }

	if g := RequireExists(stubStore{}, nil, onMissing, onErr); g != nil {
		t.Fatal("expected nil guard for nil id")
	}
	empty := ""
	if g := RequireExists(stubStore{}, &empty, onMissing, onErr); g != nil {
		t.Fatal("expected nil guard for empty id")
	}
	id := "cs_1"
	if err := RequireExists(stubStore{}, &id, onMissing, onErr)(context.Background()); err != nil {
		t.Fatalf("expected nil err when found, got %v", err)
	}
	if err := RequireExists(stubStore{err: redisstore.ErrNotFound}, &id, onMissing, onErr)(context.Background()); !errors.Is(err, errMissing) {
		t.Fatalf("expected errMissing, got %v", err)
	}
	if err := RequireExists(stubStore{err: errors.New("boom")}, &id, onMissing, onErr)(context.Background()); !errors.Is(err, errOther) {
		t.Fatalf("expected errOther, got %v", err)
	}
}
