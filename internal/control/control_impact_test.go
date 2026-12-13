package control

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func testImpactDigest(ch byte) string {
	return "sha256:" + strings.Repeat(string(ch), 64)
}

func testImpactGitSHA(ch byte) string {
	return strings.Repeat(string(ch), 40)
}

func controlTestImpact(scannedAt time.Time) *domain.JobImpact {
	return &domain.JobImpact{
		WorkloadID:       "chefgroep-status:test-build",
		WorkloadVersion:  "1",
		Repo:             "GroepOnline/chefgroep-status",
		HeadSHA:          testImpactGitSHA('a'),
		TreeSHA:          testImpactGitSHA('b'),
		Command:          "npm test",
		LockfileDigest:   testImpactDigest('c'),
		Platform:         "linux/amd64",
		PolicyDigest:     testImpactDigest('d'),
		ScanFreshnessSec: 300,
		ScannedAt:        scannedAt,
		DependencyClosure: []domain.ImpactDependency{
			{Name: "node", Digest: testImpactDigest('e')},
		},
	}
}

func copyJobImpact(in *domain.JobImpact) *domain.JobImpact {
	if in == nil {
		return nil
	}
	out := *in
	out.DependencyClosure = append([]domain.ImpactDependency(nil), in.DependencyClosure...)
	return &out
}

func controlImpactJob(poolID, sourceID, profileID, key string, impact *domain.JobImpact) domain.Job {
	return domain.Job{
		TenantID: "t-impact", PoolID: poolID, SourceID: sourceID, ProfileID: profileID,
		Priority: 1, TrustTier: "trusted", HandoffMode: domain.HandoffJITEphemeral,
		EstimatedUnits: 1, IdempotencyKey: key, Impact: impact,
	}
}

func listImpactTraces(t *testing.T, h *testControlHarness) []domain.DecisionTrace {
	t.Helper()
	page, err := listEntities[domain.DecisionTrace](context.Background(), h.svc, domain.KindDecisionTrace, "", 100)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]domain.DecisionTrace, 0, len(page.Items))
	for _, trace := range page.Items {
		if trace.Impact != nil {
			out = append(out, trace)
		}
	}
	return out
}

func splitImpactTraces(traces []domain.DecisionTrace) (admission, placement []domain.DecisionTrace) {
	for _, trace := range traces {
		if len(trace.Candidates) == 0 && trace.ToSystemID == nil {
			admission = append(admission, trace)
		} else {
			placement = append(placement, trace)
		}
	}
	return admission, placement
}

func TestImpactAdmissionTracePreservesEmptyDependencyClosure(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeDropIfQueued)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	impact := controlTestImpact(h.clock.Now().UTC())
	impact.DependencyClosure = []domain.ImpactDependency{}
	job := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-empty-closure", impact)
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-impact-empty-closure", TenantID: "t-impact"}, job); err != nil {
		t.Fatalf("empty dependency closure admission: %v", err)
	}
	traces := listImpactTraces(t, h)
	admissionTraces, _ := splitImpactTraces(traces)
	if len(admissionTraces) != 1 || admissionTraces[0].Impact == nil {
		t.Fatalf("admission traces=%+v want one impact explanation", admissionTraces)
	}
	if admissionTraces[0].Impact.Inputs.DependencyClosure == nil {
		t.Fatalf("trace inputs lost empty dependency closure array: %+v", admissionTraces[0].Impact.Inputs.DependencyClosure)
	}
}

func TestJobIdempotencyIgnoresImpactObservationEvidence(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeDropIfQueued)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	impact := controlTestImpact(h.clock.Now().UTC())
	impact.FreshnessRef = "refs/heads/main"
	impact.SourceEvent = &domain.ImpactSourceEvent{
		EventType:                "push",
		Ref:                      "refs/heads/main",
		WorkflowPath:             ".github/workflows/ci.yml",
		WorkflowJobID:            "test",
		WorkflowBlobSHA:          testImpactGitSHA('c'),
		TriggerEvents:            []string{"push"},
		ExecutionSemantics:       "EXACT_SOURCE_EVENT",
		SelectorState:            "STATIC",
		Selectors:                []domain.ImpactWorkflowSelector{{Labels: []string{"chefgroep-ci-oci"}}},
		TargetUntrustedEphemeral: true,
		Capabilities: &domain.ImpactWorkflowCapabilities{
			WritePermissions:     []string{},
			PermissionResolution: "JOB_EXPLICIT",
			SecretReferences:     []string{},
		},
		FindingCodes:                []string{},
		ClassificationMode:          domain.ImpactWorkflowClassificationMode,
		ClassificationSchemaVersion: domain.ImpactWorkflowClassificationSchemaVersion,
		ClassificationObservedAt:    h.clock.Now().UTC(),
	}
	first := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-idem", impact)
	created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-impact-idem", TenantID: "t-impact"}, first)
	if err != nil {
		t.Fatal(err)
	}

	observedAgain := copyJobImpact(impact)
	sourceAgain := *impact.SourceEvent
	sourceAgain.ClassificationObservedAt = sourceAgain.ClassificationObservedAt.Add(time.Minute)
	observedAgain.SourceEvent = &sourceAgain
	observedAgain.ScannedAt = observedAgain.ScannedAt.Add(time.Minute)
	observedAgain.CurrentHeadSHA = testImpactGitSHA('9')
	observedAgain.FreshnessRef = "refs/heads/other"
	replayed := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-idem", observedAgain)
	got, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-impact-idem", TenantID: "t-impact"}, replayed)
	if err != nil {
		t.Fatalf("observation-only idempotency replay rejected: %v", err)
	}
	if got.ID != created.ID {
		t.Fatalf("observation-only replay job=%s want %s", got.ID, created.ID)
	}

	conflictImpact := copyJobImpact(impact)
	conflictSource := *impact.SourceEvent
	conflictImpact.SourceEvent = &conflictSource
	conflictImpact.Command = "npm run build"
	conflict := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-idem", conflictImpact)
	if _, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-impact-idem", TenantID: "t-impact"}, conflict); err == nil {
		t.Fatal("changed workload identity replayed under the same idempotency key")
	}
}

func TestImpactDedupeDropWritesReuseTrace(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeDropIfQueued)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	impact := controlTestImpact(h.clock.Now().UTC())
	first := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-first", impact)
	created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-impact-1", TenantID: "t-impact"}, first)
	if err != nil {
		t.Fatal(err)
	}

	duplicate := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-second", copyJobImpact(impact))
	initialTraces := listImpactTraces(t, h)
	initialAdmission, initialPlacement := splitImpactTraces(initialTraces)
	if len(initialAdmission) != 1 || initialAdmission[0].Impact == nil || initialAdmission[0].Impact.Reason != "no_queued_match" {
		t.Fatalf("initial admission traces=%+v want one full-impact explanation", initialAdmission)
	}
	if len(initialPlacement) != 1 {
		t.Fatalf("initial placement traces=%+v want one shadow placement explanation", initialPlacement)
	}
	dryRun, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-impact-dry", TenantID: "t-impact", DryRun: true}, duplicate)
	if err != nil || dryRun.ID != created.ID {
		t.Fatalf("dry-run dedupe=%+v want existing %s err=%v", dryRun, created.ID, err)
	}
	if traces := listImpactTraces(t, h); len(traces) != len(initialTraces) {
		t.Fatalf("dry-run wrote decision traces: before=%d after=%d", len(initialTraces), len(traces))
	}

	deduped, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-impact-2", TenantID: "t-impact"}, duplicate)
	if err != nil || deduped.ID != created.ID {
		t.Fatalf("dedupe=%+v want existing %s err=%v", deduped, created.ID, err)
	}
	traces := listImpactTraces(t, h)
	admissionTraces, placementTraces := splitImpactTraces(traces)
	if len(placementTraces) != len(initialPlacement) {
		t.Fatalf("dedupe wrote placement traces: before=%d after=%d", len(initialPlacement), len(placementTraces))
	}
	if len(admissionTraces) != len(initialAdmission)+1 {
		t.Fatalf("dedupe admission traces=%d want exactly one additional admission trace", len(admissionTraces))
	}
	var trace *domain.DecisionTrace
	for i := range admissionTraces {
		if admissionTraces[i].Impact != nil && admissionTraces[i].Impact.ReuseDecision == domain.ImpactReuseDropQueued {
			trace = &admissionTraces[i]
		}
	}
	if trace == nil {
		t.Fatalf("no drop reuse trace in %+v", traces)
	}
	if trace.Impact == nil {
		t.Fatal("dedupe trace misses impact explanation")
	}
	if trace.JobID != created.ID {
		t.Fatalf("trace job=%s want reusable existing job %s", trace.JobID, created.ID)
	}
	if trace.Impact.ReuseDecision != domain.ImpactReuseDropQueued || trace.Impact.ReusedJobID == nil || *trace.Impact.ReusedJobID != created.ID {
		t.Fatalf("impact reuse=%+v want drop into %s", trace.Impact, created.ID)
	}
	if trace.Impact.IdentitySHA256 != created.ImpactIdentitySHA256() || !trace.Impact.ScanFresh {
		t.Fatalf("unexpected identity/freshness in %+v", trace.Impact)
	}
	if len(trace.Impact.Inputs.DependencyClosure) != 1 || trace.Impact.Inputs.DependencyClosure[0].Name != "node" {
		t.Fatalf("dependency closure not explained: %+v", trace.Impact.Inputs.DependencyClosure)
	}
}

func TestImpactIdentityInputsPreventQueuedReuse(t *testing.T) {
	cases := map[string]func(*domain.Job){
		"head_sha":           func(j *domain.Job) { j.Impact.HeadSHA = testImpactGitSHA('1') },
		"tree_sha":           func(j *domain.Job) { j.Impact.TreeSHA = testImpactGitSHA('2') },
		"command":            func(j *domain.Job) { j.Impact.Command = "npm run build" },
		"lockfile":           func(j *domain.Job) { j.Impact.LockfileDigest = testImpactDigest('3') },
		"platform":           func(j *domain.Job) { j.Impact.Platform = "linux/arm64" },
		"trust":              func(j *domain.Job) { j.TrustTier = "untrusted" },
		"policy":             func(j *domain.Job) { j.Impact.PolicyDigest = testImpactDigest('4') },
		"scan freshness":     func(j *domain.Job) { j.Impact.ScanFreshnessSec++ },
		"dependency closure": func(j *domain.Job) { j.Impact.DependencyClosure[0].Digest = testImpactDigest('5') },
		"unknown changes":    func(j *domain.Job) { j.Impact.UnknownChanges = true },
		"stale scan":         func(j *domain.Job) { j.Impact.ScannedAt = j.Impact.ScannedAt.Add(-time.Hour) },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			h := newTestControlHarness(t)
			ctx := context.Background()
			seedPolicy(t, h, domain.DispatchShadow, domain.DedupeDropIfQueued)
			pool, _, prf, src, _ := seedBasicInfra(t, h)
			impact := controlTestImpact(h.clock.Now().UTC())
			first := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-first", impact)
			created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-first", TenantID: "t-impact"}, first)
			if err != nil {
				t.Fatal(err)
			}
			second := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-second", copyJobImpact(impact))
			mutate(&second)
			got, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-second", TenantID: "t-impact"}, second)
			if err != nil {
				t.Fatal(err)
			}
			if got.ID == created.ID {
				t.Fatalf("changed impact input %s reused queued job", name)
			}
		})
	}
}

func TestLiveDispatchTraceExplainsFullImpactSelection(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeDropIfQueued)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	job := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-live", controlTestImpact(h.clock.Now().UTC()))
	created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-live", TenantID: "t-impact"}, job)
	if err != nil {
		t.Fatal(err)
	}
	trace, _, err := getEntity[domain.DecisionTrace](ctx, h.svc, domain.KindDecisionTrace, dispatchTraceID(created.ID))
	if err != nil {
		t.Fatal(err)
	}
	if trace.Impact == nil {
		t.Fatal("live dispatch trace misses impact explanation")
	}
	if trace.Impact.ReuseDecision != domain.ImpactReuseNone || trace.Impact.Reason != "no_queued_match" {
		t.Fatalf("impact decision=%s/%s want none/no_queued_match", trace.Impact.ReuseDecision, trace.Impact.Reason)
	}
	if trace.Impact.IdentitySHA256 != created.ImpactIdentitySHA256() || len(trace.Impact.Inputs.DependencyClosure) != 1 {
		t.Fatalf("unexpected impact trace inputs: %+v", trace.Impact)
	}
}

func TestImpactSupersedeIsExplainedInDispatchTrace(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchLive, domain.DedupeSupersedeQueue)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	impact := controlTestImpact(h.clock.Now().UTC())
	first := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-first", impact)
	createdFirst, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-first", TenantID: "t-impact"}, first)
	if err != nil {
		t.Fatal(err)
	}
	second := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-second", copyJobImpact(impact))
	createdSecond, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-second", TenantID: "t-impact"}, second)
	if err != nil {
		t.Fatal(err)
	}
	if createdSecond.ID == createdFirst.ID {
		t.Fatal("supersede unexpectedly reused first job")
	}
	trace, _, err := getEntity[domain.DecisionTrace](ctx, h.svc, domain.KindDecisionTrace, dispatchTraceID(createdSecond.ID))
	if err != nil {
		t.Fatal(err)
	}
	if trace.Impact == nil || trace.Impact.ReuseDecision != domain.ImpactReuseSupersede {
		t.Fatalf("impact=%+v want supersede", trace.Impact)
	}
	if len(trace.Impact.SupersededJobIDs) != 1 || trace.Impact.SupersededJobIDs[0] != createdFirst.ID {
		t.Fatalf("superseded ids=%v want %s", trace.Impact.SupersededJobIDs, createdFirst.ID)
	}
}

func TestShadowSupersedeWritesImpactAdmissionTrace(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeSupersedeQueue)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	impact := controlTestImpact(h.clock.Now().UTC())
	first := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-first", impact)
	createdFirst, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-shadow-first", TenantID: "t-impact"}, first)
	if err != nil {
		t.Fatal(err)
	}
	second := controlImpactJob(pool.ID, src.ID, prf.ID, "logical-second", copyJobImpact(impact))
	createdSecond, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-shadow-second", TenantID: "t-impact"}, second)
	if err != nil {
		t.Fatal(err)
	}
	old, _, err := h.svc.GetJob(ctx, createdFirst.ID)
	if err != nil || old.State != domain.JobCancelled {
		t.Fatalf("superseded first=%+v err=%v", old, err)
	}
	traces := listImpactTraces(t, h)
	admissionTraces, placementTraces := splitImpactTraces(traces)
	var trace *domain.DecisionTrace
	for i := range admissionTraces {
		item := admissionTraces[i]
		if item.JobID == createdSecond.ID && item.Impact != nil && item.Impact.ReuseDecision == domain.ImpactReuseSupersede {
			trace = &admissionTraces[i]
		}
	}
	if trace == nil {
		t.Fatal("shadow supersede has no impact admission trace")
	}
	var placement *domain.DecisionTrace
	for i := range placementTraces {
		item := placementTraces[i]
		if item.JobID == createdSecond.ID && item.Impact != nil && item.Impact.ReuseDecision == domain.ImpactReuseSupersede {
			placement = &placementTraces[i]
		}
	}
	if placement == nil || placement.ToSystemID == nil || len(placement.Candidates) == 0 {
		t.Fatalf("shadow supersede misses separate placement trace: admission=%+v placement=%+v", trace, placement)
	}
	if len(trace.Impact.SupersededJobIDs) != 1 || trace.Impact.SupersededJobIDs[0] != createdFirst.ID {
		t.Fatalf("unexpected shadow supersede trace %+v", trace)
	}
}

func TestCDAdmissionBlocksStaleOrUnknownDeploymentHead(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeDropIfQueued)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	fresh := controlTestImpact(h.clock.Now().UTC())
	fresh.CurrentHeadSHA = fresh.HeadSHA
	job := controlImpactJob(pool.ID, src.ID, prf.ID, "cd-fresh", fresh)
	job.HandoffMode = domain.HandoffCD
	created, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-cd-fresh", TenantID: "t-impact"}, job)
	if err != nil {
		t.Fatalf("fresh cd admission: %v", err)
	}
	if created.Impact == nil || created.Impact.CurrentHeadSHA != created.Impact.HeadSHA {
		t.Fatalf("fresh cd impact not preserved: %+v", created.Impact)
	}

	changedCurrent := copyJobImpact(fresh)
	changedCurrent.CurrentHeadSHA = testImpactGitSHA('f')
	if controlImpactJob(pool.ID, src.ID, prf.ID, "identity", fresh).ImpactIdentitySHA256() != controlImpactJob(pool.ID, src.ID, prf.ID, "identity", changedCurrent).ImpactIdentitySHA256() {
		t.Fatal("current_head_sha must be freshness evidence, not workload identity")
	}

	for _, tt := range []struct {
		name   string
		impact *domain.JobImpact
		want   string
	}{
		{name: "stale", impact: changedCurrent, want: "stale commit"},
		{name: "missing current head", impact: controlTestImpact(h.clock.Now().UTC()), want: "current_head_sha"},
		{name: "missing impact", impact: nil, want: "impact freshness evidence"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			candidate := controlImpactJob(pool.ID, src.ID, prf.ID, "cd-"+tt.name, tt.impact)
			candidate.HandoffMode = domain.HandoffCD
			_, _, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-" + tt.name, TenantID: "t-impact"}, candidate)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err=%v, want substring %q", err, tt.want)
			}
		})
	}
}

func TestCDAdmissionCannotBypassFreshnessThroughPut(t *testing.T) {
	h := newTestControlHarness(t)
	ctx := context.Background()
	seedPolicy(t, h, domain.DispatchShadow, domain.DedupeDropIfQueued)
	pool, _, prf, src, _ := seedBasicInfra(t, h)

	job := controlImpactJob(pool.ID, src.ID, prf.ID, "cd-put-bypass", controlTestImpact(h.clock.Now().UTC()))
	created, revision, err := h.svc.CreateJob(ctx, MutateOptions{IdempotencyKey: "http-cd-put-create", TenantID: "t-impact"}, job)
	if err != nil {
		t.Fatal(err)
	}
	created.HandoffMode = domain.HandoffCD
	created.Impact.CurrentHeadSHA = testImpactGitSHA('f')
	_, _, err = h.svc.PutJob(ctx, created.ID, MutateOptions{
		IdempotencyKey: "http-cd-put-update",
		TenantID:       "t-impact",
		Precondition:   Precondition{IfMatch: ptrStr(`"rev-` + strconv.FormatInt(revision, 10) + `"`)},
	}, created)
	if err == nil || !strings.Contains(err.Error(), "stale commit") {
		t.Fatalf("stale cd put err=%v, want stale commit rejection", err)
	}
}

func TestJobConcurrencyImmutable(t *testing.T) {
	withConcurrency := func(repo string, repositoryID int64, group string, cancel bool) *domain.JobImpact {
		return &domain.JobImpact{
			Repo:         repo,
			RepositoryID: repositoryID,
			SourceEvent: &domain.ImpactSourceEvent{Concurrency: &domain.ImpactWorkflowConcurrency{
				Group: group, CancelInProgress: cancel,
			}},
		}
	}
	jobWith := func(impact *domain.JobImpact) domain.Job { return domain.Job{Impact: impact} }
	base := jobWith(withConcurrency("GroepOnline/cloudflare", 1001, "Deployment verifier CI-19", true))
	if err := validateJobConcurrencyImmutable(base, jobWith(withConcurrency("GroepOnline/cloudflare", 1001, "Deployment verifier CI-19", true))); err != nil {
		t.Fatalf("unchanged concurrency: %v", err)
	}
	if err := validateJobConcurrencyImmutable(base, jobWith(withConcurrency("GroepOnline/renamed-cloudflare", 1001, "Deployment verifier CI-19", true))); err != nil {
		t.Fatalf("same exact repository id rename rejected: %v", err)
	}
	for name, next := range map[string]domain.Job{
		"group casing":  jobWith(withConcurrency("GroepOnline/cloudflare", 1001, "deployment verifier ci-19", true)),
		"cancel":        jobWith(withConcurrency("GroepOnline/cloudflare", 1001, "Deployment verifier CI-19", false)),
		"repository id": jobWith(withConcurrency("GroepOnline/cloudflare", 2002, "Deployment verifier CI-19", true)),
		"removed":       {},
		"added from empty": {
			Impact: withConcurrency("GroepOnline/cloudflare", 1001, "Deployment verifier CI-19", true),
		},
	} {
		prev := base
		if name == "added from empty" {
			prev = domain.Job{}
		}
		if err := validateJobConcurrencyImmutable(prev, next); err == nil || !strings.Contains(err.Error(), "immutable") {
			t.Fatalf("%s err=%v, want immutable rejection", name, err)
		}
	}
}
