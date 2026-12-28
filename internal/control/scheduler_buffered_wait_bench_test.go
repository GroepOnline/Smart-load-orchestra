package control

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type spyScheduleEntities struct {
	domain.EntityStore
	mutationJournalEntityStore
	sourceLoads atomic.Int64
	jobLoads    atomic.Int64
}

func (s *spyScheduleEntities) recordLoad(kind domain.EntityKind) {
	switch kind {
	case domain.KindSource:
		s.sourceLoads.Add(1)
	case domain.KindJob:
		s.jobLoads.Add(1)
	}
}

func (s *spyScheduleEntities) Load(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	s.recordLoad(kind)
	return s.EntityStore.Load(ctx, kind, id)
}

func (s *spyScheduleEntities) LoadWithLifecycle(ctx context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, string, error) {
	s.recordLoad(kind)
	return s.EntityStore.LoadWithLifecycle(ctx, kind, id)
}

type spyScheduleAux struct {
	AuxStore
	jobMutationJournalStore
	loadSchedulesBatchCalls atomic.Int64
	loadSourcesBatchCalls   atomic.Int64
	loadSourcesBatchIDs     atomic.Int64
	loadJobsBatchCalls      atomic.Int64
	loadJobsBatchIDs        atomic.Int64
}

func (s *spyScheduleAux) LoadSchedulesBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.loadSchedulesBatchCalls.Add(1)
	return s.AuxStore.LoadSchedulesBatch(ctx, ids)
}

func (s *spyScheduleAux) LoadSourcesBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.loadSourcesBatchCalls.Add(1)
	s.loadSourcesBatchIDs.Add(int64(len(ids)))
	return s.AuxStore.LoadSourcesBatch(ctx, ids)
}

func (s *spyScheduleAux) LoadJobsBatch(ctx context.Context, ids []string) ([]redisstore.LoadedEntity, error) {
	s.loadJobsBatchCalls.Add(1)
	s.loadJobsBatchIDs.Add(int64(len(ids)))
	return s.AuxStore.LoadJobsBatch(ctx, ids)
}

func (s *spyScheduleAux) reset(ent *spyScheduleEntities) {
	s.loadSchedulesBatchCalls.Store(0)
	s.loadSourcesBatchCalls.Store(0)
	s.loadSourcesBatchIDs.Store(0)
	s.loadJobsBatchCalls.Store(0)
	s.loadJobsBatchIDs.Store(0)
	ent.sourceLoads.Store(0)
	ent.jobLoads.Store(0)
}

func newSpyScheduleHarness(t testing.TB) (*testControlHarness, *spyScheduleEntities, *spyScheduleAux) {
	t.Helper()
	var entSpy *spyScheduleEntities
	var auxSpy *spyScheduleAux
	h := newTestControlHarness(t, func(_ *Config, deps *Dependencies) {
		em, _ := deps.Entities.(mutationJournalEntityStore)
		entSpy = &spyScheduleEntities{EntityStore: deps.Entities, mutationJournalEntityStore: em}
		deps.Entities = entSpy
		jm, _ := deps.Aux.(jobMutationJournalStore)
		auxSpy = &spyScheduleAux{AuxStore: deps.Aux, jobMutationJournalStore: jm}
		deps.Aux = auxSpy
	})
	return h, entSpy, auxSpy
}

func seedExtraSource(t testing.TB, h *testControlHarness, name string, capVal int64) string {
	t.Helper()
	ctx := context.Background()
	sec, _, err := h.svc.CreateSecretRef(ctx, MutateOptions{IdempotencyKey: "sec-" + name}, domain.SecretRef{
		Provider:        domain.SecretVault,
		ExternalURI:     "vault://kv/data/" + name,
		RotationVersion: 1,
		AllowedBindings: []string{"webhook"},
	})
	if err != nil {
		t.Fatal(err)
	}
	src, _, err := h.svc.CreateSource(ctx, MutateOptions{IdempotencyKey: "src-" + name}, domain.Source{
		TrustTier:       "trusted",
		SecretRef:       sec.ID,
		CronPriorityCap: capVal,
		LabelMapping:    map[string]string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	return src.ID
}

func seedHighCapacitySchedulePrereqs(t testing.TB, h *testControlHarness, cronPriorityCap int64) (poolID, sourceID, profileID string) {
	t.Helper()
	poolID, sourceID, profileID = seedSchedulePrereqs(t, h, cronPriorityCap)
	ctx := context.Background()
	adtID, err := h.ids.NewEntityID(domain.KindAdapterType)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.svc.CreateSystem(ctx, MutateOptions{IdempotencyKey: "seed-hi-sys-" + t.Name()}, domain.System{
		AdapterTypeID:      adtID,
		PoolID:             poolID,
		Tier:               1,
		Resources:          domain.Resources{CPUMillis: 1_000_000, MemoryBytes: 512 << 30},
		SupportedIsolation: []string{"container"},
		HandoffModes:       []domain.HandoffMode{domain.HandoffJITEphemeral},
		Capabilities:       []string{},
		Labels:             []string{},
		TrustPolicy:        "trusted",
		MaxConcurrency:     1000,
		Status:             domain.SystemOnline,
	}); err != nil {
		t.Fatal(err)
	}
	return poolID, sourceID, profileID
}

func BenchmarkRunScheduleTickBufferedWaitAndAllow(b *testing.B) {
	b.Run("50_buffered_parked_idle_tick", func(b *testing.B) {
		h, entSpy, auxSpy := newSpyScheduleHarness(b)
		ctx := context.Background()
		poolID, sourceID, profileID := seedHighCapacitySchedulePrereqs(b, h, 100)

		var firstDue time.Time
		for i := 0; i < 50; i++ {
			s := makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapBufferOne)
			s.Name = fmt.Sprintf("bench-buf-%02d", i)
			created, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: fmt.Sprintf("bench-buf-%02d", i)}, s)
			if err != nil {
				b.Fatal(err)
			}
			if i == 0 {
				firstDue = *created.NextRunAt
			}
		}
		h.clock.Advance(firstDue.Sub(h.clock.Now()))
		if _, err := h.svc.RunScheduleTick(ctx, 50); err != nil {
			b.Fatal(err)
		}
		h.clock.Advance(time.Hour)
		if _, err := h.svc.RunScheduleTick(ctx, 50); err != nil {
			b.Fatal(err)
		}

		auxSpy.reset(entSpy)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := h.svc.RunScheduleTick(ctx, 50); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		b.ReportMetric(float64(entSpy.sourceLoads.Load()+auxSpy.loadSourcesBatchIDs.Load())/float64(b.N), "source_loads/op")
		b.ReportMetric(float64(entSpy.jobLoads.Load()+auxSpy.loadJobsBatchIDs.Load())/float64(b.N), "job_loads/op")
	})

	b.Run("10_allow_due_tick", func(b *testing.B) {
		h, entSpy, auxSpy := newSpyScheduleHarness(b)
		ctx := context.Background()
		poolID, sourceID, profileID := seedHighCapacitySchedulePrereqs(b, h, 100)

		var firstDue time.Time
		for i := 0; i < 10; i++ {
			s := makeTestSchedule(poolID, sourceID, profileID, 10, domain.OverlapAllow)
			s.Name = fmt.Sprintf("bench-allow-%02d", i)
			s.CronExpression = "* * * * *"
			s.JobTemplate.HandoffMode = domain.HandoffExternalCI
			created, _, err := h.svc.CreateSchedule(ctx, MutateOptions{IdempotencyKey: fmt.Sprintf("bench-allow-%02d", i)}, s)
			if err != nil {
				b.Fatal(err)
			}
			if i == 0 {
				firstDue = *created.NextRunAt
			}
		}
		h.clock.Advance(firstDue.Sub(h.clock.Now()))

		auxSpy.reset(entSpy)
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := h.svc.RunScheduleTick(ctx, 50); err != nil {
				b.Fatal(err)
			}
			h.clock.Advance(time.Minute)
		}
		b.StopTimer()
		b.ReportMetric(float64(auxSpy.loadSourcesBatchCalls.Load())/float64(b.N), "source_batches/op")
		b.ReportMetric(float64(entSpy.sourceLoads.Load())/float64(b.N), "serial_source_loads/op")
		b.ReportMetric(float64(entSpy.jobLoads.Load()+auxSpy.loadJobsBatchIDs.Load())/float64(b.N), "job_loads/op")
	})
}
