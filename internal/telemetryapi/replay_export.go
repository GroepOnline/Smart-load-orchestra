package telemetryapi

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/replayschema"
)

// ReplayExportFilter constrains which production telemetry records are exported
// into an anonymized JSONL replay bundle.
type ReplayExportFilter struct {
	SinceMs   int64
	UntilMs   int64
	MaxEvents int
	Salt      string
}

// ReplayExportSummary reports how many anonymized records were written.
type ReplayExportSummary struct {
	Snapshots   int `json:"snapshots"`
	PSIRecords  int `json:"psi_records"`
	JobArrivals int `json:"job_arrivals"`
	Outcomes    int `json:"outcomes"`
	Total       int `json:"total"`
}

func anonymizeID(prefix, salt, raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	h := sha256.New()
	_, _ = h.Write([]byte(salt))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(prefix))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(trimmed))
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return prefix + "_" + hex.EncodeToString(sum[:6])
}

func (c *telemetryReplayService) scanAllKind(ctx context.Context, kind domain.EntityKind) ([]json.RawMessage, error) {
	s := c.svc
	var all []json.RawMessage
	cursor := ""
	limit := max(s.cfg.MaxPageLimit, s.cfg.PageLimit, 100)
	for {
		raws, next, err := s.deps.Entities.Scan(ctx, kind, cursor, limit)
		if err != nil {
			return nil, translateError(err)
		}
		all = append(all, raws...)
		if next == "" {
			break
		}
		cursor = next
	}
	return all, nil
}

func validateReplayExportFilter(filter ReplayExportFilter) (string, error) {
	if filter.MaxEvents < 0 {
		return "", badRequestDetail("max_events must be >= 0")
	}
	if filter.UntilMs > 0 && filter.SinceMs > filter.UntilMs {
		return "", badRequestDetail("since_ms must be <= until_ms")
	}
	if filter.Salt == "" {
		return "slo-replay-v1", nil
	}
	return filter.Salt, nil
}

func encodeReplayRecords(w io.Writer, records []replayschema.ReplayRecord) error {
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	for i := range records {
		records[i].Sequence = int64(i + 1)
		if err := enc.Encode(records[i]); err != nil {
			return fmt.Errorf("telemetryapi: encode replay record: %w", err)
		}
	}
	return nil
}

// ExportReplayBundle writes a deterministic, anonymized JSONL replay bundle
// containing fleet snapshots, PSI observations, job arrivals, and outcome
// latencies. All tenant secrets, credentials, and raw payloads are stripped.
func (c *telemetryReplayService) ExportReplayBundle(ctx context.Context, w io.Writer, filter ReplayExportFilter) (ReplayExportSummary, error) {
	s := c.svc
	salt, err := validateReplayExportFilter(filter)
	if err != nil {
		return ReplayExportSummary{}, err
	}

	snap, snapTs, err := s.buildAnonymizedSnapshot(ctx, salt)
	if err != nil {
		return ReplayExportSummary{}, err
	}
	if snapTs == 0 {
		snapTs = s.deps.Clock.Now().UTC().UnixMilli()
	}

	records := make([]replayschema.ReplayRecord, 0, 64)
	var summary ReplayExportSummary
	if len(snap.Pools) > 0 || len(snap.Systems) > 0 {
		records = append(records, replayschema.ReplayRecord{
			SchemaVersion: replayschema.ReplaySchemaVersion,
			Kind:          replayschema.ReplayKindSnapshot,
			Sequence:      0,
			TimestampMs:   snapTs,
			Snapshot:      &snap,
		})
		summary.Snapshots = 1
	}

	jobRecs, err := s.collectReplayJobArrivals(ctx, salt, filter)
	if err != nil {
		return ReplayExportSummary{}, err
	}
	summary.JobArrivals = len(jobRecs)
	records = append(records, jobRecs...)

	attemptRecs, err := s.collectReplayAttemptOutcomes(ctx, salt, filter)
	if err != nil {
		return ReplayExportSummary{}, err
	}
	summary.Outcomes = len(attemptRecs)
	records = append(records, attemptRecs...)

	psiRecs, err := s.collectReplayPSIEvents(ctx, salt, filter)
	if err != nil {
		return ReplayExportSummary{}, err
	}
	summary.PSIRecords = len(psiRecs)
	records = append(records, psiRecs...)

	slices.SortStableFunc(records, func(a, b replayschema.ReplayRecord) int {
		return cmp.Or(
			cmp.Compare(a.TimestampMs, b.TimestampMs),
			cmp.Compare(a.Sequence, b.Sequence),
			cmp.Compare(a.Kind, b.Kind),
		)
	})
	if filter.MaxEvents > 0 && len(records) > filter.MaxEvents {
		records = records[:filter.MaxEvents]
	}

	if err := encodeReplayRecords(w, records); err != nil {
		return ReplayExportSummary{}, err
	}
	summary.Total = len(records)
	return summary, nil
}

func (c *telemetryReplayService) buildAnonymizedSnapshot(ctx context.Context, salt string) (replayschema.ReplaySnapshot, int64, error) {
	s := c.svc
	poolRaws, err := s.scanAllKind(ctx, domain.KindPool)
	if err != nil {
		return replayschema.ReplaySnapshot{}, 0, err
	}
	sysRaws, err := s.scanAllKind(ctx, domain.KindSystem)
	if err != nil {
		return replayschema.ReplaySnapshot{}, 0, err
	}
	var snap replayschema.ReplaySnapshot
	var minTs int64
	for _, raw := range poolRaws {
		var p domain.Pool
		if err := convert(raw, &p); err != nil {
			return replayschema.ReplaySnapshot{}, 0, err
		}
		tiers := make([]ilb.PoolTier, len(p.Tiers))
		for i, t := range p.Tiers {
			tiers[i] = ilb.PoolTier{Tier: int(t.Tier), Placement: string(t.Placement)}
		}
		snap.Pools = append(snap.Pools, replayschema.ReplayPool{
			ID:    anonymizeID("pool", salt, p.ID),
			Tiers: tiers,
		})
		minTs = earliestTimestamp(minTs, p.CreatedAt.UnixMilli())
	}
	for _, raw := range sysRaws {
		var sys domain.System
		if err := convert(raw, &sys); err != nil {
			return replayschema.ReplaySnapshot{}, 0, err
		}
		snap.Systems = append(snap.Systems, anonymizeSystem(sys, salt))
		minTs = earliestTimestamp(minTs, sys.CreatedAt.UnixMilli())
	}
	slices.SortFunc(snap.Pools, func(a, b replayschema.ReplayPool) int { return cmp.Compare(a.ID, b.ID) })
	slices.SortFunc(snap.Systems, func(a, b replayschema.ReplaySystem) int { return cmp.Compare(a.ID, b.ID) })
	return snap, minTs, nil
}

func anonymizeSystem(sys domain.System, salt string) replayschema.ReplaySystem {
	res := ilb.Resources{CPUMillis: sys.Resources.CPUMillis, MemoryBytes: sys.Resources.MemoryBytes}
	if sys.Resources.DiskBytes != nil {
		res.DiskBytes = *sys.Resources.DiskBytes
	}
	modes := make([]string, len(sys.HandoffModes))
	for i, m := range sys.HandoffModes {
		modes[i] = string(m)
	}
	slices.Sort(modes)
	iso := slices.Clone(sys.SupportedIsolation)
	slices.Sort(iso)
	caps := slices.Clone(sys.Capabilities)
	slices.Sort(caps)
	tcs := make([]ilb.ToolchainCapabilityInput, 0, len(sys.ToolchainCapabilities))
	for _, tc := range sys.ToolchainCapabilities {
		comps := make([]string, 0, len(tc.ComponentProbes))
		for _, cp := range tc.ComponentProbes {
			comps = append(comps, cp.Component)
		}
		slices.Sort(comps)
		tcs = append(tcs, ilb.ToolchainCapabilityInput{
			Toolchain:  tc.Toolchain,
			Version:    tc.Version,
			Components: comps,
		})
	}
	var budRef string
	if sys.BudgetRef != nil {
		budRef = anonymizeID("bud", salt, *sys.BudgetRef)
	}
	var maxBurst int64
	if sys.MaxBurstStartsPerMinute != nil {
		maxBurst = *sys.MaxBurstStartsPerMinute
	}
	return replayschema.ReplaySystem{
		ID:                      anonymizeID("sys", salt, sys.ID),
		PoolID:                  anonymizeID("pool", salt, sys.PoolID),
		Tier:                    int(sys.Tier),
		Status:                  string(sys.Status),
		Resources:               res,
		MaxConcurrency:          sys.MaxConcurrency,
		SupportedIsolation:      iso,
		HandoffModes:            modes,
		Capabilities:            caps,
		ToolchainCapabilities:   tcs,
		BudgetRef:               budRef,
		MaxBurstStartsPerMinute: maxBurst,
		PSI:                     ilb.PSI{AsOfMs: sys.UpdatedAt.UnixMilli()},
	}
}

func (c *telemetryReplayService) collectReplayJobArrivals(ctx context.Context, salt string, filter ReplayExportFilter) ([]replayschema.ReplayRecord, error) {
	s := c.svc
	raws, err := s.scanAllKind(ctx, domain.KindJob)
	if err != nil {
		return nil, err
	}
	var out []replayschema.ReplayRecord
	for _, raw := range raws {
		var job domain.Job
		if err := convert(raw, &job); err != nil {
			return nil, err
		}
		ts := job.CreatedAt.UnixMilli()
		if !inTimeWindow(ts, filter.SinceMs, filter.UntilMs) {
			continue
		}
		res := ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}
		if job.ResourcesOverride != nil {
			res.CPUMillis = max(job.ResourcesOverride.CPUMillis, 1)
			res.MemoryBytes = max(job.ResourcesOverride.MemoryBytes, 1)
			if job.ResourcesOverride.DiskBytes != nil {
				res.DiskBytes = *job.ResourcesOverride.DiskBytes
			}
		}
		var budRef string
		if job.BudgetID != nil {
			budRef = anonymizeID("bud", salt, *job.BudgetID)
		}
		reqTC := make([]ilb.ToolchainRequirementInput, 0)
		if job.Impact != nil {
			for _, tc := range job.Impact.ToolchainRequirements {
				comps := slices.Clone(tc.Components)
				slices.Sort(comps)
				reqTC = append(reqTC, ilb.ToolchainRequirementInput{
					Toolchain:   tc.Toolchain,
					VersionSpec: tc.VersionSpec,
					Components:  comps,
				})
			}
		}
		out = append(out, replayschema.ReplayRecord{
			SchemaVersion: replayschema.ReplaySchemaVersion,
			Kind:          replayschema.ReplayKindJobArrival,
			TimestampMs:   ts,
			JobArrival: &replayschema.ReplayJobArrival{
				Job: ilb.JobInput{
					ID:                 anonymizeID("job", salt, job.ID),
					PoolID:             anonymizeID("pool", salt, job.PoolID),
					SourceClass:        "webhook",
					HandoffMode:        string(job.HandoffMode),
					RequiredIsolation:  "container",
					RequiredToolchains: reqTC,
					Resources:          res,
					BudgetRef:          budRef,
					EstimatedUnits:     max(job.EstimatedUnits, 1),
				},
				Rule: ilb.RuleInput{AllowedIsolation: []string{"container", "vm"}},
			},
		})
	}
	return out, nil
}

func (c *telemetryReplayService) collectReplayAttemptOutcomes(ctx context.Context, salt string, filter ReplayExportFilter) ([]replayschema.ReplayRecord, error) {
	s := c.svc
	raws, err := s.scanAllKind(ctx, domain.KindAttempt)
	if err != nil {
		return nil, err
	}
	var out []replayschema.ReplayRecord
	for _, raw := range raws {
		var att domain.Attempt
		if err := convert(raw, &att); err != nil {
			return nil, err
		}
		if !isTerminalAttemptState(att.State) {
			continue
		}
		ts := att.UpdatedAt.UnixMilli()
		if !inTimeWindow(ts, filter.SinceMs, filter.UntilMs) {
			continue
		}
		latMs := max(att.UpdatedAt.Sub(att.CreatedAt).Milliseconds(), 1)
		cost := max(att.EstimatedUnits, 1) * 10_000
		out = append(out, replayschema.ReplayRecord{
			SchemaVersion: replayschema.ReplaySchemaVersion,
			Kind:          replayschema.ReplayKindOutcome,
			TimestampMs:   ts,
			Outcome: &replayschema.ReplayOutcome{
				JobID:     anonymizeID("job", salt, att.JobID),
				SystemID:  anonymizeID("sys", salt, att.SystemID),
				LatencyMs: latMs,
				Cost:      cost,
				Failed:    att.State != domain.AttemptSucceeded,
			},
		})
	}
	return out, nil
}

func (c *telemetryReplayService) collectReplayPSIEvents(ctx context.Context, salt string, filter ReplayExportFilter) ([]replayschema.ReplayRecord, error) {
	s := c.svc
	raws, err := s.scanAllKind(ctx, domain.KindEvent)
	if err != nil {
		return nil, err
	}
	var out []replayschema.ReplayRecord
	for _, raw := range raws {
		var ev telemetryhttp.Event
		if err := convert(raw, &ev); err != nil {
			return nil, err
		}
		if ev.Data == nil {
			continue
		}
		cpu, okCPU := jsonInt64(ev.Data["cpu_avg10"])
		mem, okMem := jsonInt64(ev.Data["memory_avg10"])
		ioVal, okIO := jsonInt64(ev.Data["io_avg10"])
		if !okCPU && !okMem && !okIO {
			continue
		}
		sysID, _ := ev.Data["system_id"].(string)
		if sysID == "" {
			continue
		}
		ts := ev.CreatedAt.UnixMilli()
		if !inTimeWindow(ts, filter.SinceMs, filter.UntilMs) {
			continue
		}
		status, _ := ev.Data["status"].(string)
		out = append(out, replayschema.ReplayRecord{
			SchemaVersion: replayschema.ReplaySchemaVersion,
			Kind:          replayschema.ReplayKindPSI,
			TimestampMs:   ts,
			PSI: &replayschema.ReplayPSIObservation{
				SystemID:    anonymizeID("sys", salt, sysID),
				Status:      status,
				CPUAvg10:    cpu,
				MemoryAvg10: mem,
				IOAvg10:     ioVal,
				AsOfMs:      ts,
			},
		})
	}
	return out, nil
}

func isTerminalAttemptState(state domain.AttemptState) bool {
	return state == domain.AttemptSucceeded || state == domain.AttemptFailed ||
		state == domain.AttemptCancelled
}

func inTimeWindow(ts, sinceMs, untilMs int64) bool {
	return (sinceMs <= 0 || ts >= sinceMs) && (untilMs <= 0 || ts <= untilMs)
}

func earliestTimestamp(cur, candidate int64) int64 {
	if candidate <= 0 {
		return cur
	}
	if cur == 0 || candidate < cur {
		return candidate
	}
	return cur
}

func jsonInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case int64:
		return n, true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}

func (tr *transport) handleExportReplayBundle(w http.ResponseWriter, r *http.Request) {
	var filter ReplayExportFilter
	q := r.URL.Query()
	if raw := strings.TrimSpace(q.Get("since_ms")); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			writeProblem(w, badRequestDetail("since_ms must be a non-negative integer"))
			return
		}
		filter.SinceMs = v
	}
	if raw := strings.TrimSpace(q.Get("until_ms")); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			writeProblem(w, badRequestDetail("until_ms must be a non-negative integer"))
			return
		}
		filter.UntilMs = v
	}
	if raw := strings.TrimSpace(q.Get("max_events")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 0 {
			writeProblem(w, badRequestDetail("max_events must be a non-negative integer"))
			return
		}
		filter.MaxEvents = v
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	if _, err := tr.svc.ExportReplayBundle(r.Context(), w, filter); err != nil {
		writeProblem(w, err)
	}
}
