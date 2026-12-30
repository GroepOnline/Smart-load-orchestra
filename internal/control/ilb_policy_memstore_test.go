package control

import (
	"context"
	"encoding/json"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type memILBPolicyStore struct {
	state           *memEntry
	counters        map[string]redisstore.ILBShadowCounters
	subs            map[uint64]chan int64
	nextSubID       uint64
	dropPubSub      bool
	subErr          error
	incrCounterErr  error
	publishCount    int
	lastPublishedTo int64
}

func (m *memStore) ilbPolicyLocked() *memILBPolicyStore {
	if m.ilbPolicy == nil {
		m.ilbPolicy = &memILBPolicyStore{
			counters: make(map[string]redisstore.ILBShadowCounters),
			subs:     make(map[uint64]chan int64),
		}
	}
	return m.ilbPolicy
}

func (m *memStore) LoadILBPolicyState(_ context.Context) (json.RawMessage, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.ilbPolicyLocked().state
	if st == nil {
		return nil, 0, redisstore.ErrNotFound
	}
	return slices.Clone(st.payload), st.rev, nil
}

func (m *memStore) CreateILBPolicyState(_ context.Context, payload json.RawMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ilb := m.ilbPolicyLocked()
	if ilb.state != nil {
		return redisstore.ErrAlreadyExists
	}
	ilb.state = &memEntry{rev: 1, payload: slices.Clone(payload)}
	m.writes++
	return nil
}

func (m *memStore) SaveILBPolicyState(_ context.Context, payload json.RawMessage, ifMatch int64) (int64, error) {
	if ifMatch < 1 {
		return 0, redisstore.ErrPreconditionRequired
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ilb := m.ilbPolicyLocked()
	if ilb.state == nil {
		return 0, redisstore.ErrNotFound
	}
	if ilb.state.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	ilb.state = &memEntry{rev: ifMatch + 1, payload: slices.Clone(payload)}
	m.writes++
	return ilb.state.rev, nil
}

func (m *memStore) IncrILBShadowCounters(_ context.Context, shadowDigest string, delta redisstore.ILBShadowCounterDelta) error {
	if _, err := redisstore.ILBShadowCountersKey(shadowDigest); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ilb := m.ilbPolicyLocked()
	if ilb.incrCounterErr != nil {
		return ilb.incrCounterErr
	}
	cur := ilb.counters[shadowDigest]
	cur.Observations += delta.Observations
	cur.Divergences += delta.Divergences
	cur.Errors += delta.Errors
	cur.Panics += delta.Panics
	cur.OfflineAssigns += delta.OfflineAssigns
	cur.PSIAssigns += delta.PSIAssigns
	ilb.counters[shadowDigest] = cur
	m.writes++
	return nil
}

func (m *memStore) LoadILBShadowCounters(_ context.Context, shadowDigest string) (redisstore.ILBShadowCounters, error) {
	if _, err := redisstore.ILBShadowCountersKey(shadowDigest); err != nil {
		return redisstore.ILBShadowCounters{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ilbPolicyLocked().counters[shadowDigest], nil
}

func (m *memStore) ResetILBShadowCounters(_ context.Context, shadowDigest string) error {
	if _, err := redisstore.ILBShadowCountersKey(shadowDigest); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.ilbPolicyLocked().counters, shadowDigest)
	m.writes++
	return nil
}

func (m *memStore) PublishILBPolicyRevision(_ context.Context, revision int64) error {
	if revision < 1 {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ilb := m.ilbPolicyLocked()
	ilb.publishCount++
	ilb.lastPublishedTo = revision
	if ilb.dropPubSub {
		return nil
	}
	for _, ch := range ilb.subs {
		select {
		case ch <- revision:
		default:
		}
	}
	return nil
}

func (m *memStore) SubscribeILBPolicyRevisions(ctx context.Context) (<-chan int64, func() error, error) {
	m.mu.Lock()
	ilb := m.ilbPolicyLocked()
	if ilb.subErr != nil {
		err := ilb.subErr
		m.mu.Unlock()
		return nil, nil, err
	}
	ilb.nextSubID++
	id := ilb.nextSubID
	ch := make(chan int64, 16)
	ilb.subs[id] = ch
	m.mu.Unlock()

	closeFn := func() error {
		m.mu.Lock()
		if existing, ok := m.ilbPolicyLocked().subs[id]; ok {
			delete(m.ilbPolicyLocked().subs, id)
			close(existing)
		}
		m.mu.Unlock()
		return nil
	}
	go func() {
		<-ctx.Done()
		_ = closeFn()
	}()
	return ch, closeFn, nil
}
