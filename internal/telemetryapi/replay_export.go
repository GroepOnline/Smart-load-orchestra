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
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilbsim"
)

const defaultReplayMaxEvents = 2000

// ReplayExportOptions configures deterministic anonymized JSONL replay export.
type ReplayExportOptions struct {
	Filter    EventFilter
	MaxEvents int
	Salt      string
}

// ReplayExportSummary reports the counts and SHA-256 digest of an exported bundle.
type ReplayExportSummary struct {
	Records         int    `json:"records"`
	Pools           int    `json:"pools"`
	Systems         int    `json:"systems"`
	PSIObservations int    `json:"psi_observations"`
	JobArrivals     int    `json:"job_arrivals"`
	Outcomes        int    `json:"outcomes"`
	Digest          string `json:"digest"`
}

type replayAnonymizer struct {
	salt string
}

func (a replayAnonymizer) id(prefix, raw string) string {
	if raw == "" {
		return ""
	}
	h := sha256.New()
	_, _ = h.Write([]byte(a.salt))
	_, _ = h.Write([]byte{':'})
	_, _ = h.Write([]byte(prefix))
	_, _ = h.Write([]byte{':'})
	_, _ = h.Write([]byte(raw))
	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return prefix + "_" + hex.EncodeToString(sum[:6])
}

func scanAllEntities[T any](ctx context.Context, s *Service, kind domain.EntityKind, maxItems int) ([]T, error) {
	limit := max(s.cfg.PageLimit, 64)
	var out []T
	cursor := ""
	for {
		raws, next, err := s.deps.Entities.Scan(ctx, kind, cursor, limit)
		if err != nil {
			return nil, translateError(err)
		}
		for _, raw := range raws {
			var item T
			if err := convert(raw, &item); err != nil {
				return nil, err
			}
			out = append(out, item)
			if maxItems > 0 && len(out) >= maxItems {
				return out, nil
			}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	return out, nil
}

func scanFilteredReplayEvents(ctx context.Context, s *Service, filter EventFilter, maxEvents int) ([]telemetryhttp.Event, error) {
	if maxEvents <= 0 {
		maxEvents = defaultReplayMaxEvents
	}
	var out []telemetryhttp.Event
	var cursor *string
	for len(out) < maxEvents {
		page, err := s.ListEvents(ctx, cursor, filter)
		if err != nil {
			return nil, err
		}
		for _, ev := range page.Items {
			out = append(out, ev)
			if len(out) >= maxEvents {
				break
			}
		}
		if page.Next == nil || *page.Next == "" {
			break
		}
		cursor = page.Next
	}
	return out, nil
}

func anonymizePools(anon replayAnonymizer, pools []domain.Pool) []ilb.PoolInput {
	sorted := make([]domain.Pool, len(pools))
	copy(sorted, pools)
	slices.SortFunc(sorted, func(a, b domain.Pool) int { return cmp.Compare(a.ID, b.ID) })
	out := make([]ilb.PoolInput, 0, len(sorted))
	for _, p := range sorted {
		tiers := make([]ilb.PoolTier, 0, len(p.Tiers))
		for _, t := range p.Tiers {
			tiers = append(tiers, ilb.PoolTier{Tier: int(t.Tier), Placement: string(t.Placement)})
		}
		out = append(out, ilb.PoolInput{
			ID:    anon.id("polp", p.ID),
			Tiers: tiers,
		})
	}
	return out
}

func anonymizeSystems(anon replayAnonymizer, systems []domain.System, baseTsMs int64) []ilb.SystemInput {
	sorted := make([]domain.System, len(systems))
	copy(sorted, systems)
	slices.SortFunc(sorted, func(a, b domain.System) int { return cmp.Compare(a.ID, b.ID) })
	out := make([]ilb.SystemInput, 0, len(sorted))
	for _, sys := range sorted {
		var disk int64
		if sys.Resources.DiskBytes != nil {
			disk = *sys.Resources.DiskBytes
		}
		handoffs := make([]string, 0, len(sys.HandoffModes))
		for _, h := range sys.HandoffModes {
			handoffs = append(handoffs, string(h))
		}
		slices.Sort(handoffs)
		iso := slices.Clone(sys.SupportedIsolation)
		slices.Sort(iso)
		caps := slices.Clone(sys.Capabilities)
		slices.Sort(caps)
		var tc []ilb.ToolchainCapabilityInput
		for _, cap := range sys.ToolchainCapabilities {
			comps := make([]string, 0, len(cap.ComponentProbes))
			for _, cp := range cap.ComponentProbes {
				comps = append(comps, cp.Component)
			}
			slices.Sort(comps)
			tc = append(tc, ilb.ToolchainCapabilityInput{
				Toolchain:  cap.Toolchain,
				Version:    cap.Version,
				Components: comps,
			})
		}
		var budgetRef string
		if sys.BudgetRef != nil {
			budgetRef = anon.id("bud", *sys.BudgetRef)
		}
		// Deliberately omit SecretRef, TrustPolicy, Labels, and RateCardRef to
		// guarantee zero tenant credentials or raw metadata enter replay bundles.
		out = append(out, ilb.SystemInput{
			ID:                    anon.id("sys", sys.ID),
			PoolID:                anon.id("polp", sys.PoolID),
			Tier:                  int(sys.Tier),
			Status:                string(sys.Status),
			Resources:             ilb.Resources{CPUMillis: sys.Resources.CPUMillis, MemoryBytes: sys.Resources.MemoryBytes, DiskBytes: disk},
			MaxConcurrency:        sys.MaxConcurrency,
			SupportedIsolation:    iso,
			HandoffModes:          handoffs,
			Capabilities:          caps,
			ToolchainCapabilities: tc,
			BudgetRef:             budgetRef,
			PSI:                   ilb.PSI{AsOfMs: baseTsMs},
		})
	}
	return out
}

func extractInt64Field(m map[string]any, key string) (int64, bool) {
	if m == nil {
		return 0, false
	}
	v, ok := m[key]
	if !ok || v == nil {
		return 0, false
	}
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}

func buildPSIRecordsFromEvents(anon replayAnonymizer, events []telemetryhttp.Event) []ilbsim.ReplayRecord {
	var out []ilbsim.ReplayRecord
	for _, ev := range events {
		if ev.Data == nil {
			continue
		}
		sysID, _ := ev.Data["system_id"].(string)
		if sysID == "" && ev.FromSystemId != nil {
			sysID = *ev.FromSystemId
		}
		if sysID == "" {
			continue
		}
		cpu, hasCPU := extractInt64Field(ev.Data, "psi_cpu_avg10")
		mem, hasMem := extractInt64Field(ev.Data, "psi_memory_avg10")
		ioVal, hasIO := extractInt64Field(ev.Data, "psi_io_avg10")
		if !hasCPU && !hasMem && !hasIO {
			continue
		}
		status, _ := ev.Data["status"].(string)
		tsMs := ev.CreatedAt.UTC().UnixMilli()
		out = append(out, ilbsim.ReplayRecord{
			SchemaVersion: ilbsim.ReplaySchemaVersion,
			Type:          ilbsim.ReplayTypePSIObservation,
			TimestampMs:   tsMs,
			PSI: &ilbsim.ReplayPSIObservation{
				SystemID: anon.id("sys", sysID),
				Status:   status,
				PSI:      ilb.PSI{CPUAvg10: cpu, MemoryAvg10: mem, IOAvg10: ioVal, AsOfMs: tsMs},
			},
		})
	}
	return out
}

func buildJobAndOutcomeRecords(
	anon replayAnonymizer,
	jobs []domain.Job,
	attempts []domain.Attempt,
	profiles map[string]domain.ExecutionProfile,
) ([]ilbsim.ReplayRecord, []ilbsim.ReplayRecord) {
	sortedJobs := make([]domain.Job, len(jobs))
	copy(sortedJobs, jobs)
	slices.SortFunc(sortedJobs, func(a, b domain.Job) int {
		return cmp.Or(
			cmp.Compare(a.CreatedAt.UnixMilli(), b.CreatedAt.UnixMilli()),
			cmp.Compare(a.ID, b.ID),
		)
	})
	jobRecs := make([]ilbsim.ReplayRecord, 0, len(sortedJobs))
	for _, job := range sortedJobs {
		res := ilb.Resources{CPUMillis: 1000, MemoryBytes: 1 << 30}
		iso := "container"
		allowedIso := []string{"container"}
		if prf, ok := profiles[job.ProfileID]; ok {
			res.CPUMillis = max(prf.DefaultResources.CPUMillis, 1)
			res.MemoryBytes = max(prf.DefaultResources.MemoryBytes, 1)
			if prf.DefaultResources.DiskBytes != nil {
				res.DiskBytes = *prf.DefaultResources.DiskBytes
			}
			if len(prf.PreferredIsolationOrder) > 0 {
				iso = prf.PreferredIsolationOrder[0]
				allowedIso = slices.Clone(prf.PreferredIsolationOrder)
			}
		}
		if job.ResourcesOverride != nil {
			res.CPUMillis = max(job.ResourcesOverride.CPUMillis, 1)
			res.MemoryBytes = max(job.ResourcesOverride.MemoryBytes, 1)
			if job.ResourcesOverride.DiskBytes != nil {
				res.DiskBytes = *job.ResourcesOverride.DiskBytes
			}
		}
		var budgetRef string
		if job.BudgetID != nil {
			budgetRef = anon.id("bud", *job.BudgetID)
		}
		// Strip TenantID, SourceID, IdempotencyKey, and raw Impact payloads.
		jobRecs = append(jobRecs, ilbsim.ReplayRecord{
			SchemaVersion: ilbsim.ReplaySchemaVersion,
			Type:          ilbsim.ReplayTypeJobArrival,
			TimestampMs:   job.CreatedAt.UTC().UnixMilli(),
			Job: &ilbsim.ReplayJobArrival{
				Job: ilb.JobInput{
					ID:                anon.id("job", job.ID),
					PoolID:            anon.id("polp", job.PoolID),
					SourceClass:       "workload",
					HandoffMode:       string(job.HandoffMode),
					RequiredIsolation: iso,
					Resources:         res,
					BudgetRef:         budgetRef,
					EstimatedUnits:    max(job.EstimatedUnits, 1),
				},
				Rule: ilb.RuleInput{AllowedIsolation: allowedIso},
			},
		})
	}

	sortedAttempts := make([]domain.Attempt, len(attempts))
	copy(sortedAttempts, attempts)
	slices.SortFunc(sortedAttempts, func(a, b domain.Attempt) int {
		return cmp.Or(
			cmp.Compare(a.UpdatedAt.UnixMilli(), b.UpdatedAt.UnixMilli()),
			cmp.Compare(a.ID, b.ID),
		)
	})
	outcomeRecs := make([]ilbsim.ReplayRecord, 0, len(sortedAttempts))
	for _, att := range sortedAttempts {
		var latMs int64 = 50
		if att.MeasuredDurationMS != nil && *att.MeasuredDurationMS > 0 {
			latMs = *att.MeasuredDurationMS
		}
		costMicro := max(att.EstimatedUnits, 1) * 10_000
		if att.MeasuredUsage != nil && *att.MeasuredUsage > 0 {
			costMicro = *att.MeasuredUsage * 10_000
		}
		failed := att.State == domain.AttemptFailed
		outcomeRecs = append(outcomeRecs, ilbsim.ReplayRecord{
			SchemaVersion: ilbsim.ReplaySchemaVersion,
			Type:          ilbsim.ReplayTypeOutcome,
			TimestampMs:   att.UpdatedAt.UTC().UnixMilli(),
			Outcome: &ilbsim.ReplayOutcome{
				JobID:     anon.id("job", att.JobID),
				SystemID:  anon.id("sys", att.SystemID),
				LatencyMs: latMs,
				CostMicro: costMicro,
				Failed:    failed,
			},
		})
	}
	return jobRecs, outcomeRecs
}

func recordOrderRank(recType string) int {
	switch recType {
	case ilbsim.ReplayTypeFleetSnapshot:
		return 0
	case ilbsim.ReplayTypePSIObservation:
		return 1
	case ilbsim.ReplayTypeJobArrival:
		return 2
	case ilbsim.ReplayTypeOutcome:
		return 3
	default:
		return 4
	}
}

// ExportReplayBundle exports a deterministic, anonymized JSONL replay bundle
// containing fleet snapshots, PSI observations, job arrivals, and outcome
// latencies with tenant secrets, credentials, and raw payloads stripped.
func (s *Service) ExportReplayBundle(ctx context.Context, w io.Writer, opts ReplayExportOptions) (ReplayExportSummary, error) {
	if w == nil {
		return ReplayExportSummary{}, badRequestDetail("replay export writer is required")
	}
	maxItems := opts.MaxEvents
	if maxItems <= 0 {
		maxItems = defaultReplayMaxEvents
	}
	pools, err := scanAllEntities[domain.Pool](ctx, s, domain.KindPool, maxItems)
	if err != nil {
		return ReplayExportSummary{}, err
	}
	systems, err := scanAllEntities[domain.System](ctx, s, domain.KindSystem, maxItems)
	if err != nil {
		return ReplayExportSummary{}, err
	}
	profilesList, err := scanAllEntities[domain.ExecutionProfile](ctx, s, domain.KindExecutionProfile, maxItems)
	if err != nil {
		return ReplayExportSummary{}, err
	}
	profiles := make(map[string]domain.ExecutionProfile, len(profilesList))
	for _, prf := range profilesList {
		profiles[prf.ID] = prf
	}
	jobs, err := scanAllEntities[domain.Job](ctx, s, domain.KindJob, maxItems)
	if err != nil {
		return ReplayExportSummary{}, err
	}
	attempts, err := scanAllEntities[domain.Attempt](ctx, s, domain.KindAttempt, maxItems)
	if err != nil {
		return ReplayExportSummary{}, err
	}
	events, err := scanFilteredReplayEvents(ctx, s, opts.Filter, maxItems)
	if err != nil {
		return ReplayExportSummary{}, err
	}

	anon := replayAnonymizer{salt: opts.Salt}
	psiRecs := buildPSIRecordsFromEvents(anon, events)
	jobRecs, outcomeRecs := buildJobAndOutcomeRecords(anon, jobs, attempts, profiles)

	baseTsMs := s.deps.Clock.Now().UTC().UnixMilli()
	for _, r := range jobRecs {
		if r.TimestampMs > 0 && (baseTsMs == 0 || r.TimestampMs < baseTsMs) {
			baseTsMs = r.TimestampMs
		}
	}
	anonPools := anonymizePools(anon, pools)
	anonSystems := anonymizeSystems(anon, systems, baseTsMs)

	var timeline []ilbsim.ReplayRecord
	timeline = append(timeline, psiRecs...)
	timeline = append(timeline, jobRecs...)
	timeline = append(timeline, outcomeRecs...)
	slices.SortFunc(timeline, func(a, b ilbsim.ReplayRecord) int {
		return cmp.Or(
			cmp.Compare(a.TimestampMs, b.TimestampMs),
			cmp.Compare(recordOrderRank(a.Type), recordOrderRank(b.Type)),
		)
	})

	all := make([]ilbsim.ReplayRecord, 0, len(timeline)+1)
	if len(anonPools) > 0 && len(anonSystems) > 0 {
		all = append(all, ilbsim.ReplayRecord{
			SchemaVersion: ilbsim.ReplaySchemaVersion,
			Type:          ilbsim.ReplayTypeFleetSnapshot,
			Step:          0,
			TimestampMs:   baseTsMs,
			Fleet: &ilbsim.ReplayFleetSnapshot{
				Pools:   anonPools,
				Systems: anonSystems,
			},
		})
	}
	for i := range timeline {
		timeline[i].Step = int64(i + 1)
		all = append(all, timeline[i])
	}

	hasher := sha256.New()
	mw := io.MultiWriter(w, hasher)
	for _, rec := range all {
		line, mErr := json.Marshal(rec)
		if mErr != nil {
			return ReplayExportSummary{}, fmt.Errorf("telemetryapi: encode replay record: %w", mErr)
		}
		line = append(line, '\n')
		if _, wErr := mw.Write(line); wErr != nil {
			return ReplayExportSummary{}, wErr
		}
	}
	var sum [sha256.Size]byte
	hasher.Sum(sum[:0])
	return ReplayExportSummary{
		Records:         len(all),
		Pools:           len(anonPools),
		Systems:         len(anonSystems),
		PSIObservations: len(psiRecs),
		JobArrivals:     len(jobRecs),
		Outcomes:        len(outcomeRecs),
		Digest:          hex.EncodeToString(sum[:]),
	}, nil
}

func (t *transport) ExportReplayBundle(w http.ResponseWriter, r *http.Request) {
	var opts ReplayExportOptions
	if raw := strings.TrimSpace(r.URL.Query().Get("max_events")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			writeProblem(w, badRequestDetail("max_events must be a positive integer"))
			return
		}
		opts.MaxEvents = n
	}
	if evType := strings.TrimSpace(r.URL.Query().Get("type")); evType != "" {
		opts.Filter.Type = &evType
	}
	var buf strings.Builder
	summary, err := t.svc.ExportReplayBundle(r.Context(), &buf, opts)
	if err != nil {
		writeProblem(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-Replay-Digest", summary.Digest)
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, buf.String())
}
