package lexbatch

import (
	"context"
	"errors"
	"testing"

	"github.com/redis/go-redis/v9"
)

type stubCmdable struct {
	redis.Cmdable
	execCalls int
	execErr   error
	results   map[string][]string
}

func (s *stubCmdable) Pipeline() redis.Pipeliner {
	return &stubPipeliner{parent: s}
}

type stubPipeliner struct {
	redis.Pipeliner
	parent *stubCmdable
	cmds   []*redis.StringSliceCmd
	keys   []string
}

func (p *stubPipeliner) ZRangeArgs(ctx context.Context, z redis.ZRangeArgs) *redis.StringSliceCmd {
	cmd := redis.NewStringSliceCmd(ctx, "zrange", z.Key)
	p.cmds = append(p.cmds, cmd)
	p.keys = append(p.keys, z.Key)
	return cmd
}

func (p *stubPipeliner) Exec(_ context.Context) ([]redis.Cmder, error) {
	p.parent.execCalls++
	if p.parent.execErr != nil {
		return nil, p.parent.execErr
	}
	for i, cmd := range p.cmds {
		cmd.SetVal(p.parent.results[p.keys[i]])
	}
	return nil, nil
}

func TestScanEmptyChunkedAndErrors(t *testing.T) {
	ctx := context.Background()
	stub := &stubCmdable{
		results: map[string][]string{
			"k1": {"a", "b", "c"},
			"k2": {"x"},
		},
	}

	if pages, err := Scan(ctx, stub, nil, 2); err != nil || pages != nil {
		t.Fatalf("Scan(nil) = (%v, %v), want (nil, nil)", pages, err)
	}

	pages, err := Scan(ctx, stub, []Request{
		{Key: "k1", Start: "-", Limit: 2, Batch: 3},
		{Key: "k2", Start: "-", Limit: 2, Batch: 3},
		{Key: "k1", Start: "-", Limit: 3, Batch: 4},
	}, 2)
	if err != nil {
		t.Fatalf("Scan chunked: %v", err)
	}
	if stub.execCalls != 2 {
		t.Fatalf("execCalls = %d, want 2 chunks", stub.execCalls)
	}
	if len(pages) != 3 || len(pages[0].Members) != 2 || pages[0].NextCursor != "b" {
		t.Fatalf("pages[0] = %+v, want ([a b], b)", pages[0])
	}
	if len(pages[1].Members) != 1 || pages[1].NextCursor != "" {
		t.Fatalf("pages[1] = %+v, want ([x], '')", pages[1])
	}
	if len(pages[2].Members) != 3 || pages[2].NextCursor != "" {
		t.Fatalf("pages[2] = %+v, want ([a b c], '')", pages[2])
	}

	// Non-positive chunkSize falls back to single pipeline.
	stub.execCalls = 0
	if _, err := Scan(ctx, stub, []Request{{Key: "k2", Start: "-", Limit: 1, Batch: 2}}, 0); err != nil || stub.execCalls != 1 {
		t.Fatalf("default chunkSize: execCalls=%d err=%v", stub.execCalls, err)
	}

	// Pipeline execution error propagates.
	stub.execErr = errors.New("boom")
	if _, err := Scan(ctx, stub, []Request{{Key: "k1", Start: "-", Limit: 1, Batch: 2}}, 2); err == nil {
		t.Fatal("expected pipeline error, got nil")
	}
}

func TestPrepareValidationAndResolution(t *testing.T) {
	errBad := errors.New("bad input")
	resolveKey := func(kind IndexKind, upID string) (string, error) {
		if upID == "bad" {
			return "", errors.New("bad id")
		}
		return "k:" + upID, nil
	}
	checkCur := func(cur string) error {
		if cur == "badcur" {
			return errors.New("bad cursor")
		}
		return nil
	}
	batchCount := func(limit int) (int64, error) {
		if limit < 1 {
			return 0, errBad
		}
		return int64(limit + 1), nil
	}

	got, err := Prepare([]ScanRequest{
		{Kind: IndexLineage, UpstreamJobID: "j1", Limit: 5},
		{Kind: IndexDownstream, UpstreamJobID: "j2", Cursor: "c1", Limit: 3},
	}, resolveKey, checkCur, batchCount, errBad)
	if err != nil || len(got) != 2 || got[0].Start != "-" || got[1].Start != "(c1" || got[1].Batch != 4 {
		t.Fatalf("Prepare valid = (%+v, %v)", got, err)
	}
	if _, err := Prepare([]ScanRequest{{Kind: IndexLineage, UpstreamJobID: "j1", Limit: 0}}, resolveKey, checkCur, batchCount, errBad); !errors.Is(err, errBad) {
		t.Fatalf("bad limit err = %v", err)
	}
	if _, err := Prepare([]ScanRequest{{Kind: IndexLineage, UpstreamJobID: "j1", Cursor: "badcur", Limit: 1}}, resolveKey, checkCur, batchCount, errBad); !errors.Is(err, errBad) {
		t.Fatalf("bad cursor err = %v", err)
	}
	if _, err := Prepare([]ScanRequest{{Kind: IndexLineage, UpstreamJobID: "bad", Limit: 1}}, resolveKey, checkCur, batchCount, errBad); !errors.Is(err, errBad) {
		t.Fatalf("bad key err = %v", err)
	}
}

func TestBuildDependencyKeys(t *testing.T) {
	errBad := errors.New("bad")
	downFn := func(id string) (string, error) {
		if id == "bad-down" {
			return "", errors.New("down")
		}
		return "d:" + id, nil
	}
	linFn := func(id string) (string, error) {
		if id == "bad-lin" {
			return "", errors.New("lin")
		}
		return "l:" + id, nil
	}
	got, err := BuildDependencyKeys([]string{"b0"}, "j0", []string{"u1", "u2"}, 4, true, true, downFn, linFn, errBad)
	if err != nil || len(got) != 5 || got[1] != "d:u1" || got[4] != "l:u2" {
		t.Fatalf("BuildDependencyKeys = (%v, %v)", got, err)
	}
	gotDedup, err := BuildDependencyKeys([]string{"b0"}, "j0", []string{"u1", "u1"}, 4, false, false, downFn, nil, errBad)
	if err != nil || len(gotDedup) != 2 {
		t.Fatalf("BuildDependencyKeys dedup = (%v, %v)", gotDedup, err)
	}
	for _, tc := range []struct {
		name string
		ups  []string
	}{
		{"too_many", []string{"u1", "u2", "u3", "u4", "u5"}},
		{"self", []string{"j0"}},
		{"dup", []string{"u1", "u1"}},
		{"bad_down", []string{"bad-down"}},
		{"bad_lin", []string{"bad-lin"}},
	} {
		if _, err := BuildDependencyKeys([]string{"b0"}, "j0", tc.ups, 4, true, true, downFn, linFn, errBad); !errors.Is(err, errBad) {
			t.Fatalf("%s: err = %v, want %v", tc.name, err, errBad)
		}
	}
}

func TestScanRejectsNonPositiveLimitBeforePipeline(t *testing.T) {
	for _, limit := range []int{0, -1} {
		stub := &stubCmdable{results: map[string][]string{"k": {"a", "b"}}}
		got, err := Scan(t.Context(), stub, []Request{{Key: "k", Start: "-", Limit: 1, Batch: 2}, {Key: "k", Start: "-", Limit: limit, Batch: 2}}, 1)
		if err == nil || got != nil || stub.execCalls != 0 {
			t.Fatalf("limit=%d pages=%v error=%v execCalls=%d, want reject before any pipeline", limit, got, err, stub.execCalls)
		}
	}
}
