package control

import (
	"context"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func (m *memStore) SetPoolSystemTelemetry(poolID, sysID string, tel redisstore.PoolSystemTelemetry) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.poolTelemetry == nil {
		m.poolTelemetry = make(map[string]redisstore.PoolSystemTelemetry)
	}
	m.poolTelemetry[poolID+":"+sysID] = tel
}

func (m *memStore) LoadPoolSystemsTelemetryBatch(_ context.Context, poolID string, systemIDs []string, nowMs int64) ([]redisstore.PoolSystemTelemetry, error) {
	if _, err := redisstore.PoolCtrKey(poolID); err != nil {
		return nil, redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]redisstore.PoolSystemTelemetry, len(systemIDs))
	cutoff := nowMs - 60_000
	for i, sid := range systemIDs {
		key := poolID + ":" + sid
		var tel redisstore.PoolSystemTelemetry
		if stored, ok := m.poolTelemetry[key]; ok {
			tel = stored
		}
		if reserved := m.poolReserved[key]; reserved > tel.InFlight {
			tel.InFlight = reserved
		}
		if starts := m.poolBurstStarts[key]; len(starts) > 0 {
			var count int64
			for _, ts := range starts {
				if ts > cutoff {
					count++
				}
			}
			tel.BurstStartsRecent += count
		}
		out[i] = tel
	}
	return out, nil
}

func (m *memStore) RecordPoolSystemAssignment(
	_ context.Context,
	poolID, sysID, attemptID string,
	handoffMode domain.HandoffMode,
	_, _, nowMs int64,
) error {
	if attemptID == "" {
		return redisstore.ErrBadInput
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := poolID + ":" + sysID
	if m.poolTelemetry == nil {
		m.poolTelemetry = make(map[string]redisstore.PoolSystemTelemetry)
	}
	if m.poolLastAssign == nil {
		m.poolLastAssign = make(map[string]string)
	}
	tel := m.poolTelemetry[key]
	if m.poolLastAssign[key] != attemptID {
		tel.Learn = ilb.UpdateOnAssign(tel.Learn)
		m.poolLastAssign[key] = attemptID
		m.poolTelemetry[key] = tel
	}
	if handoffMode == domain.HandoffHTTPBurst {
		if m.poolBurstStarts == nil {
			m.poolBurstStarts = make(map[string]map[string]int64)
		}
		if m.poolBurstStarts[key] == nil {
			m.poolBurstStarts[key] = make(map[string]int64)
		}
		m.poolBurstStarts[key][attemptID] = nowMs
	}
	return nil
}
