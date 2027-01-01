package control

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (m *memStore) LoadILBPolicyState(_ context.Context) (json.RawMessage, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ilbLoadStateErr != nil {
		return nil, 0, m.ilbLoadStateErr
	}
	if m.ilbState == nil {
		return nil, 0, redisstore.ErrNotFound
	}
	return slices.Clone(m.ilbState.payload), m.ilbState.rev, nil
}

func (m *memStore) CreateILBPolicyState(_ context.Context, payload json.RawMessage) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ilbState != nil {
		return redisstore.ErrAlreadyExists
	}
	m.ilbState = &memEntry{rev: 1, payload: slices.Clone(payload)}
	m.writes++
	return nil
}

func (m *memStore) SaveILBPolicyState(_ context.Context, payload json.RawMessage, ifMatch int64) (int64, error) {
	if ifMatch < 1 {
		return 0, redisstore.ErrPreconditionRequired
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ilbState == nil {
		return 0, redisstore.ErrNotFound
	}
	if m.ilbState.rev != ifMatch {
		return 0, redisstore.ErrRevisionMismatch
	}
	m.ilbState.rev++
	m.ilbState.payload = slices.Clone(payload)
	m.writes++
	return m.ilbState.rev, nil
}

func (m *memStore) IncrILBCounters(_ context.Context, digest string, epoch int64, deltas map[string]int64) error {
	key, err := redisstore.ILBPolicyCountersKey(digest, epoch)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ilbCounters == nil {
		m.ilbCounters = make(map[string]map[string]int64)
	}
	bucket := m.ilbCounters[key]
	if bucket == nil {
		bucket = make(map[string]int64)
		m.ilbCounters[key] = bucket
	}
	for k, v := range deltas {
		if k == "" || v == 0 {
			continue
		}
		bucket[k] += v
	}
	m.writes++
	return nil
}

func (m *memStore) LoadILBCounters(_ context.Context, digest string, epoch int64) (map[string]int64, error) {
	key, err := redisstore.ILBPolicyCountersKey(digest, epoch)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ilbLoadCountersErr != nil {
		return nil, m.ilbLoadCountersErr
	}
	out := make(map[string]int64)
	if m.ilbCounters != nil {
		maps.Copy(out, m.ilbCounters[key])
	}
	return out, nil
}

func (m *memStore) PublishILBPolicyUpdate(_ context.Context, payload string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ilbPubSubDisabled {
		return errors.New("memstore: pubsub disabled")
	}
	for _, ch := range m.ilbPubSubSubs {
		select {
		case ch <- payload:
		default:
			m.ilbPubSubDropped++
		}
	}
	return nil
}

func (m *memStore) SubscribeILBPolicyUpdates(ctx context.Context) (<-chan string, func() error, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ilbPubSubDisabled {
		return nil, nil, errors.New("memstore: pubsub disabled")
	}
	if m.ilbPubSubSubs == nil {
		m.ilbPubSubSubs = make(map[int]chan string)
	}
	m.ilbPubSubNextID++
	id := m.ilbPubSubNextID
	ch := make(chan string, 32)
	m.ilbPubSubSubs[id] = ch
	closeFn := func() error {
		m.mu.Lock()
		if existing, ok := m.ilbPubSubSubs[id]; ok {
			delete(m.ilbPubSubSubs, id)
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
