package valkey_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	bootstrap "github.com/GroepOnline/Smart-load-orchestra/internal/bootstrap/valkey"
	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type fakeSeedStatusStore struct {
	rev       int64
	revErr    error
	policies  []json.RawMessage
	scanErr   error
	scanCalls int
}

func (f *fakeSeedStatusStore) LoadConfigRevision(context.Context) (int64, string, error) {
	if f.revErr != nil {
		return 0, "", f.revErr
	}
	if f.rev == 0 {
		return 0, "", redisstore.ErrNotFound
	}
	return f.rev, "", nil
}

func (f *fakeSeedStatusStore) Scan(_ context.Context, kind domain.EntityKind, _ string, _ int) ([]json.RawMessage, string, error) {
	f.scanCalls++
	if f.scanErr != nil {
		return nil, "", f.scanErr
	}
	if kind == domain.KindPlatformPolicy {
		return f.policies, "", nil
	}
	return nil, "", nil
}

func TestCheckInitialConfigSeeded(t *testing.T) {
	t.Run("nil store rejected", func(t *testing.T) {
		if err := bootstrap.CheckInitialConfigSeeded(t.Context(), nil); err == nil {
			t.Fatal("nil store accepted")
		}
	})

	t.Run("config revision present short-circuits", func(t *testing.T) {
		store := &fakeSeedStatusStore{rev: 1}
		if err := bootstrap.CheckInitialConfigSeeded(t.Context(), store); err != nil {
			t.Fatalf("CheckInitialConfigSeeded err=%v, want nil", err)
		}
		if store.scanCalls != 0 {
			t.Fatalf("scanCalls=%d, want 0 when ConfigRevision exists", store.scanCalls)
		}
	})

	t.Run("platform policy present without config revision", func(t *testing.T) {
		store := &fakeSeedStatusStore{policies: []json.RawMessage{json.RawMessage(`{"id":"pol_1"}`)}}
		if err := bootstrap.CheckInitialConfigSeeded(t.Context(), store); err != nil {
			t.Fatalf("CheckInitialConfigSeeded err=%v, want nil", err)
		}
		if store.scanCalls != 1 {
			t.Fatalf("scanCalls=%d, want 1", store.scanCalls)
		}
	})

	t.Run("both absent returns ErrControlBootstrapUnseeded", func(t *testing.T) {
		store := &fakeSeedStatusStore{}
		err := bootstrap.CheckInitialConfigSeeded(t.Context(), store)
		if !errors.Is(err, bootstrap.ErrControlBootstrapUnseeded) {
			t.Fatalf("err=%v, want ErrControlBootstrapUnseeded", err)
		}
		if !strings.Contains(err.Error(), "--bootstrap-write") || !strings.Contains(err.Error(), "CHEF_BOOTSTRAP_WRITE=true") {
			t.Fatalf("error message %q missing actionable guidance", err.Error())
		}
	})

	t.Run("config revision backend error propagates", func(t *testing.T) {
		want := errors.New("valkey down")
		store := &fakeSeedStatusStore{revErr: want}
		err := bootstrap.CheckInitialConfigSeeded(t.Context(), store)
		if !errors.Is(err, want) || errors.Is(err, bootstrap.ErrControlBootstrapUnseeded) {
			t.Fatalf("err=%v, want wrapped %v", err, want)
		}
	})

	t.Run("platform policy scan error propagates", func(t *testing.T) {
		want := errors.New("scan timeout")
		store := &fakeSeedStatusStore{scanErr: want}
		err := bootstrap.CheckInitialConfigSeeded(t.Context(), store)
		if !errors.Is(err, want) || errors.Is(err, bootstrap.ErrControlBootstrapUnseeded) {
			t.Fatalf("err=%v, want wrapped %v", err, want)
		}
	})
}
