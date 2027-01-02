package diagnostics

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

type fakeEntities struct {
	domain.EntityStore
	items map[domain.EntityKind]map[string]json.RawMessage
}

func (f *fakeEntities) Load(_ context.Context, kind domain.EntityKind, id string) (json.RawMessage, int64, error) {
	if m := f.items[kind]; m != nil {
		if raw, ok := m[id]; ok {
			return raw, 1, nil
		}
	}
	return nil, 0, redisstore.ErrNotFound
}

func (f *fakeEntities) Scan(_ context.Context, kind domain.EntityKind, cursor string, limit int) ([]json.RawMessage, string, error) {
	m := f.items[kind]
	var out []json.RawMessage
	for id, raw := range m {
		if cursor != "" && id <= cursor {
			continue
		}
		out = append(out, raw)
		if len(out) == limit {
			return out, id, nil
		}
	}
	return out, "", nil
}

type fakeLogs struct {
	records []telemetryhttp.LogRecord
}

func (f fakeLogs) AttemptLogsPage(_ context.Context, _, _ string, after int64, limit int) ([]telemetryhttp.LogRecord, bool, error) {
	var out []telemetryhttp.LogRecord
	for _, r := range f.records {
		if int64(r.Offset) <= after {
			continue
		}
		if len(out) == limit {
			return out, true, nil
		}
		out = append(out, r)
	}
	return out, false, nil
}

func TestBuildAndTruncationEdges(t *testing.T) {
	now := time.Unix(1700000000, 0).UTC()
	cacheID := "csh_01"
	profileRaw, _ := json.Marshal(domain.ExecutionProfile{
		ID: "prf_1", SchemaVersion: "1.0", Revision: 1, CreatedAt: now, UpdatedAt: now,
		CacheStoreID: &cacheID,
	})
	outcome := domain.OutcomeClassPassed
	attRaw, _ := json.Marshal(domain.Attempt{
		ID: "att_1", SchemaVersion: "1.0", Revision: 1, CreatedAt: now, UpdatedAt: now,
		JobID:          "job_1",
		SystemID:       "sys_1",
		FenceToken:     1,
		HandoffMode:    domain.HandoffJITEphemeral,
		IsolationClass: "moby-rootless",
		EstimatedUnits: 1,
		State:          domain.AttemptSucceeded,
		OutcomeClass:   &outcome,
		CacheTelemetry: &domain.AttemptCacheTelemetry{Hits: 5, Misses: 1, RemoteHits: 2},
		Outputs:        map[string]string{"k": strings.Repeat("a", MaxOutputValueBytes+50)},
	})
	entities := &fakeEntities{
		items: map[domain.EntityKind]map[string]json.RawMessage{
			domain.KindExecutionProfile: {"prf_1": profileRaw},
			domain.KindAttempt:          {"att_1": attRaw},
		},
	}
	job := domain.Job{
		ID: "job_1", SchemaVersion: "1.0", Revision: 2, CreatedAt: now, UpdatedAt: now,
		PoolID:      "pool_1",
		ProfileID:   "prf_1",
		Priority:    10,
		State:       domain.JobSucceeded,
		ServiceRefs: []string{"db"},
		Services: []domain.ServiceContainer{{
			Name:      "db",
			Image:     "postgres@sha256:" + strings.Repeat("b", 64),
			Ports:     []int32{5432},
			Readiness: &domain.ServiceReadinessCheck{TCPPort: 5432, TimeoutSec: 10, IntervalMs: 250},
			Resources: &domain.ServiceResources{CPUMillis: 500, MemoryBytes: 128 << 20},
		}},
		DependsOn: []domain.JobDependency{{
			JobID:        "job_0",
			AllowFailure: true,
			OutputInputs: []domain.OutputInput{{Key: "sha", Env: "SHA", NeedsJobID: "build", Required: true}},
		}},
		Outputs:         map[string]string{"out": "val"},
		ResolvedOutputs: &domain.ResolvedJobOutputs{Env: map[string]string{"SHA": "abc"}, Needs: map[string]string{"build.sha": "abc"}},
	}
	logs := fakeLogs{records: []telemetryhttp.LogRecord{
		{Offset: 0, Message: "line-0"},
		{Offset: 1, Message: strings.Repeat("z", MaxLogLineBytes+20)},
		{Offset: 2, Message: "line-2"},
	}}
	errBadReq := errors.New("bad request")
	tail := 2
	diag, err := Build(context.Background(), Params{
		Entities:     entities,
		Logs:         logs,
		PageLimit:    10,
		MaxBodyBytes: 1 << 20,
		ProjectAttempts: func(_ context.Context, _ string, attempts []domain.Attempt) []telemetryhttp.RuntimeAttempt {
			out := make([]telemetryhttp.RuntimeAttempt, len(attempts))
			for i, a := range attempts {
				out[i] = telemetryhttp.RuntimeAttempt{
					Id: a.ID, Revision: a.Revision, SystemId: a.SystemID, State: telemetryhttp.RuntimeAttemptState(a.State),
					HandoffMode: telemetryhttp.RuntimeAttemptHandoffMode(a.HandoffMode), IsolationClass: a.IsolationClass,
					CreatedAt: a.CreatedAt, UpdatedAt: a.UpdatedAt,
				}
			}
			return out
		},
		LoadJob:       func(context.Context, string) (domain.Job, error) { return job, nil },
		TranslateErr:  func(err error) error { return err },
		ErrBadRequest: errBadReq,
	}, "job_1", &tail)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if !diag.LogTailTruncated || !diag.OutputsTruncated || len(diag.LatestAttemptLogs) != 2 {
		t.Fatalf("unexpected diagnostics flags/logs: logTrunc=%v outTrunc=%v logs=%d", diag.LogTailTruncated, diag.OutputsTruncated, len(diag.LatestAttemptLogs))
	}
	if diag.CacheStoreId == nil || *diag.CacheStoreId != cacheID {
		t.Fatalf("expected cache_store_id=%q, got %v", cacheID, diag.CacheStoreId)
	}

	// Enforce extreme tight budget clears outputs when needed.
	enforceSizeBudget(&diag, 200)
	if diag.Outputs != nil || diag.ResolvedOutputs != nil || len(diag.LatestAttemptLogs) != 0 {
		t.Fatalf("expected tight budget to clear logs and outputs")
	}
}

func TestTruncateUTF8MultiByteSafe(t *testing.T) {
	s, cut := truncateUTF8("hello-世界-world", 10)
	if !cut || !strings.HasSuffix(s, "...") || len(s) > 10 {
		t.Fatalf("unexpected truncateUTF8 result: %q cut=%v", s, cut)
	}
	short, cut := truncateUTF8("abcdef", 2)
	if !cut || short != ".." {
		t.Fatalf("unexpected tiny truncateUTF8 result: %q cut=%v", short, cut)
	}
}
