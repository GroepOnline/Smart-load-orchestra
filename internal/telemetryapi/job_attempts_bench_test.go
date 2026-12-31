package telemetryapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

type runtimeBatchCounts struct {
	cmdableCalls  int
	roundTrips    int
	hGetAllCmds   int
	pipelineExecs int
}

type runtimeBatchSlots struct {
	values      map[string]map[string]string
	counts      *runtimeBatchCounts
	cmdableErr  error
	hgetallErr  error
	pipelineErr error
}

func (f runtimeBatchSlots) Run(context.Context, *redisstore.Script, []string, []any, redisstore.Pin) (any, error) {
	return nil, errors.New("unused")
}

func (f runtimeBatchSlots) RangeByScore(context.Context, string, int64, int) ([]string, error) {
	return nil, nil
}

func (f runtimeBatchSlots) ScanSlot(context.Context, string, string, int64) ([]string, error) {
	return nil, nil
}

func (f runtimeBatchSlots) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	if f.counts != nil {
		f.counts.cmdableCalls++
	}
	if f.cmdableErr != nil {
		return nil, f.cmdableErr
	}
	return runtimeBatchCmdable{
		values:      f.values,
		counts:      f.counts,
		hgetallErr:  f.hgetallErr,
		pipelineErr: f.pipelineErr,
	}, nil
}

type runtimeBatchCmdable struct {
	redis.Cmdable
	values      map[string]map[string]string
	counts      *runtimeBatchCounts
	hgetallErr  error
	pipelineErr error
}

func (f runtimeBatchCmdable) HGetAll(_ context.Context, key string) *redis.MapStringStringCmd {
	if f.counts != nil {
		f.counts.roundTrips++
		f.counts.hGetAllCmds++
	}
	if f.hgetallErr != nil {
		return redis.NewMapStringStringResult(nil, f.hgetallErr)
	}
	return redis.NewMapStringStringResult(f.values[key], nil)
}

func (f runtimeBatchCmdable) Pipeline() redis.Pipeliner {
	return &runtimeBatchPipeliner{cmdable: f}
}

type queuedHGetAll struct {
	key string
	cmd *redis.MapStringStringCmd
}

type runtimeBatchPipeliner struct {
	redis.Pipeliner
	cmdable runtimeBatchCmdable
	queued  []queuedHGetAll
}

func (p *runtimeBatchPipeliner) HGetAll(ctx context.Context, key string) *redis.MapStringStringCmd {
	cmd := redis.NewMapStringStringCmd(ctx, "hgetall", key)
	p.queued = append(p.queued, queuedHGetAll{key: key, cmd: cmd})
	return cmd
}

func (p *runtimeBatchPipeliner) Exec(_ context.Context) ([]redis.Cmder, error) {
	if p.cmdable.counts != nil {
		p.cmdable.counts.roundTrips++
		p.cmdable.counts.pipelineExecs++
		p.cmdable.counts.hGetAllCmds += len(p.queued)
	}
	cmds := make([]redis.Cmder, len(p.queued))
	if p.cmdable.pipelineErr != nil {
		for i, q := range p.queued {
			q.cmd.SetErr(p.cmdable.pipelineErr)
			cmds[i] = q.cmd
		}
		p.queued = nil
		return cmds, p.cmdable.pipelineErr
	}
	for i, q := range p.queued {
		if p.cmdable.hgetallErr != nil {
			q.cmd.SetErr(p.cmdable.hgetallErr)
		} else {
			q.cmd.SetVal(p.cmdable.values[q.key])
		}
		cmds[i] = q.cmd
	}
	p.queued = nil
	if p.cmdable.hgetallErr != nil {
		return cmds, p.cmdable.hgetallErr
	}
	return cmds, nil
}

func seedBenchEntity(b *testing.B, entities *memEntities, kind domain.EntityKind, v any) {
	b.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		b.Fatalf("marshal %s: %v", kind, err)
	}
	if err := entities.Create(context.Background(), kind, raw); err != nil {
		b.Fatalf("create %s: %v", kind, err)
	}
}

func seedJobAttemptsBench(b *testing.B, attemptCount int) (*Service, *runtimeBatchCounts, string, string) {
	b.Helper()
	const (
		poolID = "pol_01JTESTPOOLBENCH00000001"
		sysID  = "sys_01JTESTSYSBENCH000000001"
		jobID  = "job_01JTESTJOBBENCH000000001"
	)
	now := time.UnixMilli(1700000000000).UTC()
	entities := newMemEntities()
	seedBenchEntity(b, entities, domain.KindJob, domain.Job{
		Envelope: envelope(jobID),
		PoolID:   poolID,
		State:    domain.JobRunning,
	})
	values := make(map[string]map[string]string, attemptCount)
	ids := make([]string, 0, attemptCount)
	for i := range attemptCount {
		attID := fmt.Sprintf("att_01JTESTATTBENCH%09d", i+1)
		ids = append(ids, attID)
		seedBenchEntity(b, entities, domain.KindAttempt, domain.Attempt{
			Envelope:         envelope(attID),
			JobID:            jobID,
			SystemID:         sysID,
			FenceToken:       int64(i + 1),
			LeaseExpiresAtMs: now.UnixMilli() + 60_000,
			HandoffMode:      domain.HandoffJITEphemeral,
			IsolationClass:   "moby-rootless",
			EstimatedUnits:   1,
			State:            domain.AttemptRunning,
		})
		key, err := redisstore.PoolAttemptKey(poolID, attID)
		if err != nil {
			b.Fatalf("PoolAttemptKey: %v", err)
		}
		values[key] = map[string]string{
			"job":                  jobID,
			"sys":                  sysID,
			"fence":                strconv.Itoa(i + 1),
			"kind":                 string(domain.HandoffJITEphemeral),
			"isolation":            "moby-rootless",
			"estimated_units":      "1",
			"state":                string(domain.AttemptRunning),
			"revision":             "2",
			"created_ms":           "1700000000000",
			"updated_ms":           "1700000005000",
			"claimed_ms":           "1700000006000",
			"renewed_ms":           "1700000007000",
			"lease_exp":            "1700000060000",
			"measured_usage":       "10",
			"measured_duration_ms": "5000",
			"log_complete":         "false",
		}
	}
	indexed := &jobAttemptIndexedEntities{
		memEntities: entities,
		byJob:       map[string][]string{jobID: ids},
	}
	counts := &runtimeBatchCounts{}
	logs, _, err := NewRedisReadModel(runtimeBatchSlots{values: values, counts: counts})
	if err != nil {
		b.Fatalf("NewRedisReadModel: %v", err)
	}
	svc, err := NewService(
		Config{
			PageLimit:                   max(attemptCount, 1),
			MaxFilteredEventScanBatches: 16,
			TicketTTL:                   time.Minute,
			TicketTenant:                "telemetry",
			StreamPollInterval:          time.Millisecond,
			MutationIdempotencyTTL:      time.Minute,
			MaxBodyBytes:                1 << 20,
		},
		Dependencies{
			Entities:    indexed,
			Logs:        logs,
			Ledger:      memLedger{},
			Tickets:     &memTickets{},
			Idempotency: &memIdem{},
			Clock:       fixedClock{},
		},
	)
	if err != nil {
		b.Fatalf("NewService: %v", err)
	}
	return svc, counts, jobID, ids[0]
}

func BenchmarkListJobAttempts(b *testing.B) {
	ctx := context.Background()
	for _, pageSize := range []int{10, 50, 100} {
		b.Run(fmt.Sprintf("attempts=%d", pageSize), func(b *testing.B) {
			svc, counts, jobID, _ := seedJobAttemptsBench(b, pageSize)
			*counts = runtimeBatchCounts{}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				page, err := svc.ListJobAttempts(ctx, jobID, nil)
				if err != nil {
					b.Fatalf("ListJobAttempts: %v", err)
				}
				if len(page.Items) != pageSize {
					b.Fatalf("got %d items, want %d", len(page.Items), pageSize)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(counts.roundTrips)/float64(b.N), "round_trips/op")
			b.ReportMetric(float64(counts.cmdableCalls)/float64(b.N), "cmdable_calls/op")
			b.ReportMetric(float64(counts.hGetAllCmds)/float64(b.N), "hgetall_cmds/op")
		})
	}
}

func BenchmarkGetAttempt(b *testing.B) {
	ctx := context.Background()
	svc, counts, _, attID := seedJobAttemptsBench(b, 1)
	*counts = runtimeBatchCounts{}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		att, err := svc.GetAttempt(ctx, attID)
		if err != nil {
			b.Fatalf("GetAttempt: %v", err)
		}
		if att.Id != attID {
			b.Fatalf("got %q, want %q", att.Id, attID)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(counts.roundTrips)/float64(b.N), "round_trips/op")
}
