package redisstore

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type backfillShiftPin struct {
	SlotClientProvider
	leasesKey string
	onSecond  func()
	calls     int
}

type backfillShiftClient struct {
	redis.Cmdable
	pin *backfillShiftPin
}

func (p *backfillShiftPin) Cmdable(ctx context.Context, key string) (redis.Cmdable, error) {
	c, err := p.SlotClientProvider.Cmdable(ctx, key)
	if err != nil {
		return nil, err
	}
	return &backfillShiftClient{Cmdable: c, pin: p}, nil
}

func (c *backfillShiftClient) ZRangeArgsWithScores(ctx context.Context, z redis.ZRangeArgs) *redis.ZSliceCmd {
	if z.Key == c.pin.leasesKey {
		c.pin.calls++
		if c.pin.calls == 2 {
			// Simulate the already-seen earlier lease completing between rank pages.
			c.pin.onSecond()
		}
	}
	return c.Cmdable.ZRangeArgsWithScores(ctx, z)
}

func TestBackfillPoolSystemLeasesDoesNotLoseContinuouslyLiveLease(t *testing.T) {
	e := newControlTestEnv(t, 4)
	ctx := t.Context()
	poolID := "p_shift"
	leases, _ := PoolLeasesKey(poolID)
	sysLeases, _ := PoolSystemLeasesKey(poolID, "s_shift")
	marker, _ := PoolSystemLeasesBackfillCompleteKey(poolID)
	expiry := e.clock.Now().Add(time.Hour).UnixMilli()
	e.fake.Mu.Lock()
	for i, aid := range []string{"a_first", "b_continuous"} {
		attempt, _ := PoolAttemptKey(poolID, aid)
		e.fake.ZSet(leases)[aid] = expiry + int64(i)
		e.fake.Hash(attempt)["sys"] = "s_shift"
	}
	e.fake.Mu.Unlock()
	pin := &backfillShiftPin{
		SlotClientProvider: e.pin,
		leasesKey:          leases,
		onSecond: func() {
			e.fake.Mu.Lock()
			delete(e.fake.ZSets[leases], "a_first")
			e.fake.Mu.Unlock()
		},
	}
	entities, err := NewEntityStore(pin, e.clock, Pin{})
	if err != nil {
		t.Fatal(err)
	}
	report, err := entities.BackfillPoolSystemLeases(ctx, poolID, 1)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.Mu.Lock()
	var active, indexed []string
	for aid := range e.fake.ZSets[leases] {
		active = append(active, aid)
	}
	for aid := range e.fake.ZSets[sysLeases] {
		indexed = append(indexed, aid)
	}
	done := e.fake.Hash(marker)["__str__"]
	e.fake.Mu.Unlock()
	if !slices.Contains(active, "b_continuous") {
		t.Fatalf("fixture lost remaining lease: %v", active)
	}
	if !slices.Contains(indexed, "b_continuous") {
		t.Fatalf("backfill marked %q with report %+v but continuously live lease b_continuous omitted from index %v (active=%v)", done, report, indexed, active)
	}
}

func TestIndexedDrainDoesNotOmitLegacyWriterAfterMarker(t *testing.T) {
	e := newControlTestEnv(t, 4)
	ctx := t.Context()
	store, err := NewStore(e.pin, e.clock)
	if err != nil {
		t.Fatal(err)
	}
	poolID, sysID, aid := "p1", "s1", "legacy_after_marker"
	leases, _ := PoolLeasesKey(poolID)
	sys, _ := PoolSystemKey(poolID, sysID)
	marker, _ := PoolSystemLeasesBackfillCompleteKey(poolID)
	attempt, _ := PoolAttemptKey(poolID, aid)
	expiry := e.clock.Now().Add(time.Hour).UnixMilli()
	e.fake.Mu.Lock()
	e.fake.Hash(marker)["__str__"] = poolSystemLeasesBackfillMarkerVersion
	e.fake.Hash(sys)["status"] = "draining"
	e.fake.ZSet(leases)[aid] = expiry
	h := e.fake.Hash(attempt)
	h["state"] = "offered"
	h["sys"] = sysID
	h["job"] = "job_" + aid
	h["fence"] = "1"
	h["lease_exp"] = itoa(expiry)
	h["revision"] = "1"
	h["capacity_reserved"] = "1"
	e.fake.Mu.Unlock()
	got, err := store.ReapDrainingSystemLeases(ctx, poolID, sysID, 10, Pin{})
	if err != nil || !slices.Equal(got, []string{aid}) {
		t.Fatalf("rolling writer's lease remains unfenced: reaped=%v err=%v", got, err)
	}
}
