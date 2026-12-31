package control

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (m *memStore) EnqueueJobRetry(_ context.Context, jobID string, nextRetryAt time.Time) error {
	if err := domain.ValidateEntityID(domain.KindJob, jobID); err != nil {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.jobRetryIdx == nil {
		m.jobRetryIdx = make(map[string]int64)
	}
	m.jobRetryIdx[jobID] = nextRetryAt.UTC().UnixMilli()
	m.writes++
	return nil
}

func (m *memStore) RemoveJobRetry(_ context.Context, jobID string) error {
	if err := domain.ValidateEntityID(domain.KindJob, jobID); err != nil {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if byKind := m.entities[domain.KindJob]; byKind != nil {
		if entry, ok := byKind[jobID]; ok {
			var decoded struct {
				State domain.JobState `json:"state"`
			}
			if json.Unmarshal(entry.payload, &decoded) == nil && decoded.State == domain.JobRetryWait {
				return nil
			}
		}
	}
	delete(m.jobRetryIdx, jobID)
	m.writes++
	return nil
}

func (m *memStore) ListDueJobRetryIDs(_ context.Context, now time.Time, limit int) ([]string, error) {
	if limit < 1 {
		return nil, redisstore.ErrBadInput
	}
	cutoff := now.UTC().UnixMilli()
	m.mu.Lock()
	defer m.mu.Unlock()
	type item struct {
		id    string
		score int64
	}
	var due []item
	for id, score := range m.jobRetryIdx {
		if score <= cutoff {
			due = append(due, item{id: id, score: score})
		}
	}
	slices.SortFunc(due, func(a, b item) int {
		if c := cmp.Compare(a.score, b.score); c != 0 {
			return c
		}
		return cmp.Compare(a.id, b.id)
	})
	if len(due) > limit {
		due = due[:limit]
	}
	out := make([]string, len(due))
	for i, it := range due {
		out[i] = it.id
	}
	return out, nil
}
