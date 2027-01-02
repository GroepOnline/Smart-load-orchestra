package cachetelemetry

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type fakeRollupCmdable struct {
	redis.Cmdable
	hashes    map[string]map[string]string
	strings   map[string]string
	hgetErr   error
	getErr    error
	hsetErr   error
	setErr    error
	hsetCalls int
}

func newFakeRollupCmdable() *fakeRollupCmdable {
	return &fakeRollupCmdable{
		hashes:  map[string]map[string]string{},
		strings: map[string]string{},
	}
}

func (f *fakeRollupCmdable) HGetAll(ctx context.Context, key string) *redis.MapStringStringCmd {
	if f.hgetErr != nil {
		return redis.NewMapStringStringResult(nil, f.hgetErr)
	}
	out := map[string]string{}
	for k, v := range f.hashes[key] {
		out[k] = v
	}
	return redis.NewMapStringStringResult(out, nil)
}

func (f *fakeRollupCmdable) Get(ctx context.Context, key string) *redis.StringCmd {
	if f.getErr != nil {
		return redis.NewStringResult("", f.getErr)
	}
	v, ok := f.strings[key]
	if !ok {
		return redis.NewStringResult("", redis.Nil)
	}
	return redis.NewStringResult(v, nil)
}

func (f *fakeRollupCmdable) HSet(ctx context.Context, key string, values ...any) *redis.IntCmd {
	f.hsetCalls++
	if f.hsetErr != nil {
		return redis.NewIntResult(0, f.hsetErr)
	}
	if f.hashes[key] == nil {
		f.hashes[key] = map[string]string{}
	}
	for i := 0; i+1 < len(values); i += 2 {
		field := values[i].(string)
		switch v := values[i+1].(type) {
		case int64:
			f.hashes[key][field] = json.Number(string(mustMarshal(v))).String()
		default:
			f.hashes[key][field] = string(mustMarshal(v))
		}
	}
	return redis.NewIntResult(int64(len(values)/2), nil)
}

func (f *fakeRollupCmdable) Set(ctx context.Context, key string, value any, _ time.Duration) *redis.StatusCmd {
	if f.setErr != nil {
		return redis.NewStatusResult("", f.setErr)
	}
	f.strings[key] = value.(string)
	return redis.NewStatusResult("OK", nil)
}

func mustMarshal(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

func TestLoadRollup(t *testing.T) {
	ctx := context.Background()
	fake := newFakeRollupCmdable()

	got, err := LoadRollup(ctx, fake)
	if err != nil || got != (Rollup{}) {
		t.Fatalf("empty LoadRollup = (%+v, %v), want zero", got, err)
	}

	fake.hashes[RollupKey()] = map[string]string{
		"sample_attempts":       "3",
		"hits":                  "10",
		"misses":                "2",
		"remote_hits":           "4",
		"remote_misses":         "1",
		"remote_download_bytes": "2048",
		"remote_upload_bytes":   "512",
	}
	got, err = LoadRollup(ctx, fake)
	want := Rollup{
		SampleAttempts: 3, Hits: 10, Misses: 2,
		RemoteHits: 4, RemoteMisses: 1,
		RemoteDownloadBytes: 2048, RemoteUploadBytes: 512,
	}
	if err != nil || got != want {
		t.Fatalf("LoadRollup = (%+v, %v), want %+v", got, err, want)
	}

	for _, field := range []string{"sample_attempts", "hits", "misses", "remote_hits", "remote_misses", "remote_download_bytes", "remote_upload_bytes"} {
		bad := newFakeRollupCmdable()
		bad.hashes[RollupKey()] = map[string]string{field: "bad"}
		if _, err := LoadRollup(ctx, bad); err == nil {
			t.Fatalf("expected error for malformed field %q", field)
		}
	}

	fake.hgetErr = errors.New("hgetall failed")
	if _, err := LoadRollup(ctx, fake); err == nil {
		t.Fatal("expected error from HGetAll failure")
	}
}

func TestBackfillRollupErrorsAndSuccess(t *testing.T) {
	ctx := context.Background()
	errBad := errors.New("bad input")
	cmdableErr := errors.New("cmdable failed")

	if _, err := BackfillRollup(ctx, nil, nil, 0, errBad); !errors.Is(err, errBad) {
		t.Fatalf("scanLimit=0 err=%v, want errBad", err)
	}
	if _, err := BackfillRollup(ctx, func(context.Context, string) (redis.Cmdable, error) {
		return nil, cmdableErr
	}, nil, 10, errBad); !errors.Is(err, cmdableErr) {
		t.Fatalf("cmdable err=%v, want cmdableErr", err)
	}

	fake := newFakeRollupCmdable()
	fake.getErr = errors.New("get failed")
	if _, err := BackfillRollup(ctx, func(context.Context, string) (redis.Cmdable, error) {
		return fake, nil
	}, nil, 10, errBad); err == nil {
		t.Fatal("expected error on Get failure")
	}

	fake.getErr = nil
	fake.strings[BackfillCompleteKey()] = "bad-version"
	if _, err := BackfillRollup(ctx, func(context.Context, string) (redis.Cmdable, error) {
		return fake, nil
	}, nil, 10, errBad); !errors.Is(err, errBad) {
		t.Fatalf("bad marker err=%v, want errBad", err)
	}

	fake.strings[BackfillCompleteKey()] = backfillMarkerVersion
	rep, err := BackfillRollup(ctx, func(context.Context, string) (redis.Cmdable, error) {
		return fake, nil
	}, nil, 10, errBad)
	if err != nil || !rep.AlreadyCompleted {
		t.Fatalf("completed backfill = (%+v, %v), want AlreadyCompleted", rep, err)
	}

	// Scan error and malformed JSON error.
	delete(fake.strings, BackfillCompleteKey())
	scanErr := errors.New("scan failed")
	if _, err := BackfillRollup(ctx, func(context.Context, string) (redis.Cmdable, error) {
		return fake, nil
	}, func(context.Context, string, int) ([]json.RawMessage, string, error) {
		return nil, "", scanErr
	}, 10, errBad); !errors.Is(err, scanErr) {
		t.Fatalf("scan err=%v, want scanErr", err)
	}
	if _, err := BackfillRollup(ctx, func(context.Context, string) (redis.Cmdable, error) {
		return fake, nil
	}, func(context.Context, string, int) ([]json.RawMessage, string, error) {
		return []json.RawMessage{json.RawMessage(`{bad`)}, "", nil
	}, 10, errBad); !errors.Is(err, errBad) {
		t.Fatalf("bad json err=%v, want errBad", err)
	}

	// Multi-page scan with HSet error, then Set error, then full success.
	fake.hsetErr = errors.New("hset failed")
	pages := [][]json.RawMessage{
		{json.RawMessage(`{"cache_telemetry":{"hits":5,"misses":-1,"remote_hits":2,"remote_misses":1,"remote_download_bytes":100,"remote_upload_bytes":50}}`)},
		{json.RawMessage(`{}`)},
	}
	scanFn := func(_ context.Context, cursor string, _ int) ([]json.RawMessage, string, error) {
		if cursor == "" {
			return pages[0], "p2", nil
		}
		return pages[1], "", nil
	}
	if _, err := BackfillRollup(ctx, func(context.Context, string) (redis.Cmdable, error) {
		return fake, nil
	}, scanFn, 1, errBad); err == nil {
		t.Fatal("expected error from HSet failure")
	}

	fake.hsetErr = nil
	fake.setErr = errors.New("set failed")
	if _, err := BackfillRollup(ctx, func(context.Context, string) (redis.Cmdable, error) {
		return fake, nil
	}, scanFn, 1, errBad); err == nil {
		t.Fatal("expected error from Set failure")
	}

	fake.setErr = nil
	rep, err = BackfillRollup(ctx, func(context.Context, string) (redis.Cmdable, error) {
		return fake, nil
	}, scanFn, 1, errBad)
	if err != nil || rep.AlreadyCompleted || rep.ScannedAttempts != 2 || rep.SampledAttempts != 1 {
		t.Fatalf("success backfill = (%+v, %v), want Scanned=2 Sampled=1", rep, err)
	}
	if fake.strings[BackfillCompleteKey()] != backfillMarkerVersion {
		t.Fatalf("marker = %q, want %q", fake.strings[BackfillCompleteKey()], backfillMarkerVersion)
	}
}
