package webhook

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type batchingMasterCmdable struct {
	redis.Cmdable
	mu            sync.Mutex
	depths        map[string]int64
	keyErrors     map[string]error
	pipelineExecs atomic.Int64
	serialHLens   atomic.Int64
}

func (m *batchingMasterCmdable) HLen(ctx context.Context, key string) *redis.IntCmd {
	m.serialHLens.Add(1)
	cmd := redis.NewIntCmd(ctx)
	m.mu.Lock()
	defer m.mu.Unlock()
	if err, ok := m.keyErrors[key]; ok {
		cmd.SetErr(err)
		return cmd
	}
	cmd.SetVal(m.depths[key])
	return cmd
}

func (m *batchingMasterCmdable) Pipeline() redis.Pipeliner {
	return &batchingMasterPipeliner{master: m}
}

type queuedHLen struct {
	key string
	cmd *redis.IntCmd
}

type batchingMasterPipeliner struct {
	redis.Pipeliner
	master *batchingMasterCmdable
	queued []queuedHLen
}

func (p *batchingMasterPipeliner) HLen(ctx context.Context, key string) *redis.IntCmd {
	cmd := redis.NewIntCmd(ctx)
	p.queued = append(p.queued, queuedHLen{key: key, cmd: cmd})
	return cmd
}

func (p *batchingMasterPipeliner) Exec(_ context.Context) ([]redis.Cmder, error) {
	p.master.pipelineExecs.Add(1)
	p.master.mu.Lock()
	defer p.master.mu.Unlock()
	var firstErr error
	cmds := make([]redis.Cmder, 0, len(p.queued))
	for _, q := range p.queued {
		if err, ok := p.master.keyErrors[q.key]; ok {
			q.cmd.SetErr(err)
			if firstErr == nil {
				firstErr = err
			}
		} else {
			q.cmd.SetVal(p.master.depths[q.key])
		}
		cmds = append(cmds, q.cmd)
	}
	return cmds, firstErr
}

type routedSlotProvider struct {
	redisstore.SlotClientProvider
	routes map[string]redis.Cmdable
	errs   map[string]error
}

func (p *routedSlotProvider) Cmdable(_ context.Context, key string) (redis.Cmdable, error) {
	if err, ok := p.errs[key]; ok {
		return nil, err
	}
	return p.routes[key], nil
}

func TestDeadLetterDepthsBatchesPerMasterAndJoinsPartialErrors(t *testing.T) {
	ctx := context.Background()
	if _, err := DeadLetterDepths(ctx, nil, []string{"sub_1"}); err == nil {
		t.Fatal("expected error for nil slots")
	}

	masterA := &batchingMasterCmdable{
		depths: map[string]int64{
			"{dlq:sub_a1}": 3,
			"{dlq:sub_a2}": 7,
		},
	}
	errMasterB := errors.New("master-b hlen failed")
	masterB := &batchingMasterCmdable{
		depths: map[string]int64{
			"{dlq:sub_b1}": 5,
		},
		keyErrors: map[string]error{
			"{dlq:sub_b2}": errMasterB,
		},
	}
	errRoute := errors.New("slot route failed")
	slots := &routedSlotProvider{
		routes: map[string]redis.Cmdable{
			"{dlq:sub_a1}": masterA,
			"{dlq:sub_a2}": masterA,
			"{dlq:sub_b1}": masterB,
			"{dlq:sub_b2}": masterB,
		},
		errs: map[string]error{
			"{dlq:sub_route_err}": errRoute,
		},
	}

	empty, err := DeadLetterDepths(ctx, slots, nil)
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty subIDs got=%v err=%v", empty, err)
	}

	// Include duplicate sub_a1, invalid subID, routing failure, and partial HLen failure.
	got, err := DeadLetterDepths(ctx, slots, []string{
		"sub_a1", "sub_a1", "sub_a2",
		"sub_b1", "sub_b2",
		"sub_route_err", "bad{sub",
	})
	if !errors.Is(err, errMasterB) || !errors.Is(err, errRoute) {
		t.Fatalf("expected joined errors containing masterB and route errors, got %v", err)
	}
	if masterA.pipelineExecs.Load() != 1 || masterA.serialHLens.Load() != 0 {
		t.Fatalf("masterA pipelineExecs=%d serialHLens=%d, want 1 and 0", masterA.pipelineExecs.Load(), masterA.serialHLens.Load())
	}
	if masterB.pipelineExecs.Load() != 1 || masterB.serialHLens.Load() != 0 {
		t.Fatalf("masterB pipelineExecs=%d serialHLens=%d, want 1 and 0", masterB.pipelineExecs.Load(), masterB.serialHLens.Load())
	}
	if got["sub_a1"] != 3 || got["sub_a2"] != 7 || got["sub_b1"] != 5 {
		t.Fatalf("unexpected healthy depths: %v", got)
	}
	for _, omitted := range []string{"sub_b2", "sub_route_err", "bad{sub"} {
		if _, ok := got[omitted]; ok {
			t.Fatalf("failed subscription %q should be omitted, got %v", omitted, got)
		}
	}
}
