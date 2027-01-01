package streamworker

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type fakeStore struct {
	redisstore.SlotClientProvider
	mu            sync.Mutex
	groups        map[string]map[string]string
	streams       map[string][]redis.XMessage
	pending       map[string][]redis.XMessage
	outboxPending map[int64][]domain.Event
	createErrs    []error
	readErrs      []error
	claimErrs     []error
	infoErr       error
	pendingErr    error
	bridgeErr     error
	createStarts  []string
	claimStarts   []string
	claimNext     string
	createCallCnt int
	readCallCnt   int
	claimCallCnt  int
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		groups:        make(map[string]map[string]string),
		streams:       make(map[string][]redis.XMessage),
		pending:       make(map[string][]redis.XMessage),
		outboxPending: make(map[int64][]domain.Event),
		claimNext:     "0-0",
	}
}

func (s *fakeStore) Cmdable(_ context.Context, _ string) (redis.Cmdable, error) {
	return &fakeCmdable{store: s}, nil
}

func (s *fakeStore) Pending(_ context.Context, shard int64, _ string, limit int) ([]domain.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pendingErr != nil {
		return nil, s.pendingErr
	}
	evs := s.outboxPending[shard]
	if len(evs) > limit {
		evs = evs[:limit]
	}
	return append([]domain.Event(nil), evs...), nil
}

func (s *fakeStore) BridgeToStream(_ context.Context, shard int, events []domain.Event, _ int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.bridgeErr != nil {
		return 0, s.bridgeErr
	}
	key, err := redisstore.OutboxStreamKey(shard)
	if err != nil {
		return 0, err
	}
	for i, ev := range events {
		s.streams[key] = append(s.streams[key], redis.XMessage{
			ID:     "1-0" + string(rune('0'+i)),
			Values: map[string]any{"event_id": ev.ID},
		})
	}
	s.outboxPending[int64(shard)] = nil
	return int64(len(events)), nil
}

type fakeCmdable struct {
	redis.Cmdable
	store *fakeStore
}

func (c *fakeCmdable) XGroupCreateMkStream(_ context.Context, stream, group, start string) *redis.StatusCmd {
	cmd := redis.NewStatusCmd(context.Background())
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	c.store.createCallCnt++
	c.store.createStarts = append(c.store.createStarts, start)
	if len(c.store.createErrs) > 0 {
		err := c.store.createErrs[0]
		c.store.createErrs = c.store.createErrs[1:]
		if err != nil {
			cmd.SetErr(err)
			return cmd
		}
	}
	if c.store.groups[stream] == nil {
		c.store.groups[stream] = make(map[string]string)
	}
	if _, exists := c.store.groups[stream][group]; exists {
		cmd.SetErr(errors.New("BUSYGROUP Consumer Group name already exists"))
		return cmd
	}
	c.store.groups[stream][group] = start
	cmd.SetVal("OK")
	return cmd
}

func (c *fakeCmdable) XReadGroup(_ context.Context, a *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
	cmd := redis.NewXStreamSliceCmd(context.Background())
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	c.store.readCallCnt++
	if len(c.store.readErrs) > 0 {
		err := c.store.readErrs[0]
		c.store.readErrs = c.store.readErrs[1:]
		if err != nil {
			cmd.SetErr(err)
			return cmd
		}
	}
	stream := a.Streams[0]
	msgs := c.store.streams[stream]
	if len(msgs) == 0 {
		cmd.SetErr(redis.Nil)
		return cmd
	}
	c.store.streams[stream] = nil
	c.store.pending[stream] = append(c.store.pending[stream], msgs...)
	cmd.SetVal([]redis.XStream{{Stream: stream, Messages: msgs}})
	return cmd
}

func (c *fakeCmdable) XAutoClaim(_ context.Context, a *redis.XAutoClaimArgs) *redis.XAutoClaimCmd {
	cmd := redis.NewXAutoClaimCmd(context.Background())
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	c.store.claimCallCnt++
	c.store.claimStarts = append(c.store.claimStarts, a.Start)
	if len(c.store.claimErrs) > 0 {
		err := c.store.claimErrs[0]
		c.store.claimErrs = c.store.claimErrs[1:]
		if err != nil {
			cmd.SetErr(err)
			return cmd
		}
	}
	msgs := c.store.pending[a.Stream]
	c.store.pending[a.Stream] = nil
	cmd.SetVal(msgs, c.store.claimNext)
	return cmd
}

func (c *fakeCmdable) XInfoGroups(ctx context.Context, stream string) *redis.XInfoGroupsCmd {
	cmd := redis.NewXInfoGroupsCmd(ctx, stream)
	c.store.mu.Lock()
	defer c.store.mu.Unlock()
	if c.store.infoErr != nil {
		cmd.SetErr(c.store.infoErr)
		return cmd
	}
	var out []redis.XInfoGroup
	for name := range c.store.groups[stream] {
		out = append(out, redis.XInfoGroup{
			Name:    name,
			Pending: int64(len(c.store.pending[stream])),
			Lag:     int64(len(c.store.streams[stream])),
		})
	}
	cmd.SetVal(out)
	return cmd
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
