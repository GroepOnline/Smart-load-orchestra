package telemetryapi

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strconv"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type jobFilterIndexCardinalityReader interface {
	JobFilterIndexCardinalities(ctx context.Context, indexes []redisstore.JobFilterIndex) ([]int64, error)
}

func (s *Service) scanCount(ctx context.Context, kind domain.EntityKind, match func(json.RawMessage) bool) (int, error) {
	count := 0
	cursor := ""
	pageLimit := s.cfg.PageLimit
	for {
		raws, next, err := s.deps.Entities.Scan(ctx, kind, cursor, pageLimit)
		if err != nil {
			return 0, err
		}
		for _, raw := range raws {
			if match == nil || match(raw) {
				count++
			}
		}
		if next == "" {
			return count, nil
		}
		cursor = next
	}
}

func (s *Service) countQueuedJobs(ctx context.Context) (int, error) {
	if reader, ok := s.deps.Entities.(jobFilterIndexCardinalityReader); ok {
		counts, err := reader.JobFilterIndexCardinalities(ctx, []redisstore.JobFilterIndex{
			{Kind: redisstore.JobFilterState, State: domain.JobQueued},
		})
		if err != nil {
			return 0, err
		}
		if len(counts) != 1 || counts[0] < 0 || counts[0] > math.MaxInt {
			return 0, fmt.Errorf("telemetryapi: invalid queued job cardinality response")
		}
		return int(counts[0]), nil
	}
	return s.scanCount(ctx, domain.KindJob, func(raw json.RawMessage) bool {
		var job domain.Job
		return json.Unmarshal(raw, &job) == nil && job.State == domain.JobQueued
	})
}

func (s *Service) Overview(ctx context.Context) (telemetryhttp.Overview, error) {
	systems, err := s.scanCount(ctx, domain.KindSystem, func(raw json.RawMessage) bool {
		var sys domain.System
		return json.Unmarshal(raw, &sys) == nil && sys.Status == domain.SystemOnline
	})
	if err != nil {
		return telemetryhttp.Overview{}, err
	}
	queued, err := s.countQueuedJobs(ctx)
	if err != nil {
		return telemetryhttp.Overview{}, err
	}
	return telemetryhttp.Overview{
		QueuedJobs:     queued,
		Systems:        systems,
		SnapshotCursor: strconv.FormatInt(s.deps.Clock.Now().UnixMilli(), 10),
	}, nil
}
