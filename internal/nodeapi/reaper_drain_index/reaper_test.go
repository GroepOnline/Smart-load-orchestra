package reaperdrainindex

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type stubIndex struct {
	ready     bool
	readyErr  error
	pages     [][]string
	listErr   error
	loaded    map[string]redisstore.LoadedEntity
	loadErr   error
	badLen    bool
	pruned    []string
	listCalls int
}

func (s *stubIndex) SystemDrainingIndexBackfillCompleted(context.Context) (bool, error) {
	return s.ready, s.readyErr
}

func (s *stubIndex) ListDueDrainingSystemIDs(_ context.Context, _ time.Time, _, _ int) ([]string, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	if s.listCalls >= len(s.pages) {
		return nil, nil
	}
	out := s.pages[s.listCalls]
	s.listCalls++
	return out, nil
}

func (s *stubIndex) LoadSystemsBatch(_ context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	if s.loadErr != nil {
		return nil, s.loadErr
	}
	if s.badLen {
		return nil, nil
	}
	out := make([]redisstore.LoadedEntity, len(ids))
	for i, id := range ids {
		out[i] = s.loaded[id]
	}
	return out, nil
}

func (s *stubIndex) PruneSystemDrainingIDs(_ context.Context, ids ...string) error {
	s.pruned = append(s.pruned, ids...)
	return nil
}

func marshalSys(t *testing.T, id, pool string, st domain.SystemStatus, dl *time.Time) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(domain.System{ID: id, PoolID: pool, Status: st, DrainDeadlineAt: dl})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestRunIndexedAndPrune(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	past := now.Add(-time.Second)
	future := now.Add(time.Minute)

	idx := &stubIndex{
		ready: true,
		pages: [][]string{{"s_due", "s_online"}, {"s_missing", "s_future", "s_bad"}},
		loaded: map[string]redisstore.LoadedEntity{
			"s_due":    {Found: true, Payload: marshalSys(t, "s_due", "p1", domain.SystemDraining, &past)},
			"s_online": {Found: true, Payload: marshalSys(t, "s_online", "p1", domain.SystemOnline, nil)},
			"s_future": {Found: true, Payload: marshalSys(t, "s_future", "p1", domain.SystemDraining, &future)},
			"s_bad":    {Found: true, Payload: json.RawMessage("{bad")},
		},
	}
	var reapedIDs []string
	n, err := Run(context.Background(), now, 2, idx, nil, func(_ context.Context, sys domain.System) (int64, error) {
		reapedIDs = append(reapedIDs, sys.ID)
		return 3, nil
	})
	if err == nil || n != 3 {
		t.Fatalf("Run=(%d, %v), want (3, decode err)", n, err)
	}
	if !slices.Equal(reapedIDs, []string{"s_due"}) {
		t.Fatalf("reapedIDs=%v, want [s_due]", reapedIDs)
	}
	if !slices.Equal(idx.pruned, []string{"s_online", "s_missing"}) {
		t.Fatalf("pruned=%v, want [s_online s_missing]", idx.pruned)
	}
}

func TestRunErrorsAndScanFallback(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)
	past := now.Add(-time.Second)

	if _, err := Run(context.Background(), now, 10, &stubIndex{readyErr: errors.New("boom")}, nil, nil); err == nil {
		t.Fatal("expected backfill check error")
	}
	if _, err := Run(context.Background(), now, 10, &stubIndex{ready: true, listErr: errors.New("list")}, nil, nil); err == nil {
		t.Fatal("expected list error")
	}
	if _, err := Run(context.Background(), now, 10, &stubIndex{ready: true, pages: [][]string{{"s1"}}, loadErr: errors.New("load")}, nil, nil); err == nil {
		t.Fatal("expected load error")
	}
	if _, err := Run(context.Background(), now, 10, &stubIndex{ready: true, pages: [][]string{{"s1"}}, badLen: true}, nil, nil); err == nil {
		t.Fatal("expected batch count mismatch error")
	}

	page := 0
	scan := func(_ context.Context, cursor string, _ int) ([]json.RawMessage, string, error) {
		page++
		if page == 1 {
			return []json.RawMessage{
				marshalSys(t, "s_scan", "p1", domain.SystemDraining, &past),
				marshalSys(t, "s_online", "p1", domain.SystemOnline, nil),
				json.RawMessage("{bad"),
			}, "c2", nil
		}
		return nil, "", errors.New("scan err")
	}
	n, err := Run(context.Background(), now, 10, &stubIndex{ready: false}, scan, func(_ context.Context, _ domain.System) (int64, error) {
		return 2, nil
	})
	if err == nil || n != 2 {
		t.Fatalf("scan fallback=(%d, %v), want (2, err)", n, err)
	}
}
