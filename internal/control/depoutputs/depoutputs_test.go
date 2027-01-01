package depoutputs

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

func TestResolveSuccessAndRedaction(t *testing.T) {
	upstream := &domain.Job{
		ID:        "job_up",
		TenantID:  "tenant-a",
		TrustTier: "tier-1",
		Outputs: map[string]string{
			"url":       "https://preview.example.com",
			"api_token": "raw-secret",
			"note":      "Bearer " + "ghp_" + strings.Repeat("1", 36),
		},
	}
	job := domain.Job{
		ID:        "job_down",
		TenantID:  "tenant-a",
		TrustTier: "tier-1",
		DependsOn: []domain.JobDependency{
			{JobID: "job_noop"},
			{
				JobID: "job_up",
				OutputInputs: []domain.OutputInput{
					{Key: "url", Env: "PREVIEW_URL", NeedsJobID: "build", Required: true},
					{Key: "api_token", Required: true},
					{Key: "note", Env: "NOTE"},
					{Key: "optional_missing", Required: false},
				},
			},
		},
	}
	if !HasInputs(job.DependsOn) {
		t.Fatal("expected HasInputs=true")
	}
	resolved, fail := Resolve(job, map[string]*domain.Job{"job_up": upstream})
	if fail != nil {
		t.Fatalf("unexpected failure: %+v", fail)
	}
	if resolved == nil || resolved.Env["PREVIEW_URL"] != "https://preview.example.com" {
		t.Fatalf("unexpected resolved: %#v", resolved)
	}
	if resolved.Env["api_token"] != redact.RedactedValue {
		t.Fatalf("expected redacted api_token, got %q", resolved.Env["api_token"])
	}
	if strings.Contains(resolved.Env["NOTE"], "ghp_1111") {
		t.Fatalf("expected secret scrubbed, got %q", resolved.Env["NOTE"])
	}
	if resolved.Needs["build.url"] != "https://preview.example.com" {
		t.Fatalf("unexpected needs: %#v", resolved.Needs)
	}
}

func TestResolveFailureCases(t *testing.T) {
	baseJob := domain.Job{
		ID:        "job_down",
		TenantID:  "tenant-a",
		TrustTier: "tier-1",
		DependsOn: []domain.JobDependency{{
			JobID:        "job_up",
			OutputInputs: []domain.OutputInput{{Key: "url", Required: true}},
		}},
	}
	if _, fail := Resolve(domain.Job{ID: "plain"}, nil); fail != nil {
		t.Fatalf("expected nil failure for job without inputs, got %+v", fail)
	}
	if _, fail := Resolve(baseJob, map[string]*domain.Job{}); fail == nil || fail.Reason != "missing_output:url" {
		t.Fatalf("expected missing_output failure for nil upstream, got %+v", fail)
	}
	optJob := baseJob
	optJob.DependsOn = []domain.JobDependency{{
		JobID:        "job_up",
		OutputInputs: []domain.OutputInput{{Key: "url", Required: false}},
	}}
	if res, fail := Resolve(optJob, map[string]*domain.Job{}); res != nil || fail != nil {
		t.Fatalf("expected nil result for optional missing upstream, got (%#v, %+v)", res, fail)
	}
	wrongTenant := &domain.Job{ID: "job_up", TenantID: "tenant-b", TrustTier: "tier-1", Outputs: map[string]string{"url": "x"}}
	if _, fail := Resolve(baseJob, map[string]*domain.Job{"job_up": wrongTenant}); fail == nil || fail.Reason != "isolation_violation" {
		t.Fatalf("expected isolation_violation, got %+v", fail)
	}
	missingKey := &domain.Job{ID: "job_up", TenantID: "tenant-a", TrustTier: "tier-1", Outputs: map[string]string{}}
	if _, fail := Resolve(baseJob, map[string]*domain.Job{"job_up": missingKey}); fail == nil || fail.Reason != "missing_output:url" {
		t.Fatalf("expected missing_output, got %+v", fail)
	}
	badEnvJob := baseJob
	badEnvJob.DependsOn = []domain.JobDependency{{
		JobID:        "job_up",
		OutputInputs: []domain.OutputInput{{Key: "url", Env: "PATH", Required: true}},
	}}
	validUp := &domain.Job{ID: "job_up", TenantID: "tenant-a", TrustTier: "tier-1", Outputs: map[string]string{"url": "https://ok"}}
	if _, fail := Resolve(badEnvJob, map[string]*domain.Job{"job_up": validUp}); fail == nil || fail.Reason != "output_budget_exceeded" {
		t.Fatalf("expected output_budget_exceeded for forbidden env, got %+v", fail)
	}
}

func TestEqual(t *testing.T) {
	a := &domain.ResolvedJobOutputs{Env: map[string]string{"A": "1"}, Needs: map[string]string{"j.k": "v"}}
	b := &domain.ResolvedJobOutputs{Env: map[string]string{"A": "1"}, Needs: map[string]string{"j.k": "v"}}
	if !Equal(nil, nil) || Equal(a, nil) || Equal(nil, b) || !Equal(a, b) {
		t.Fatal("unexpected Equal result")
	}
	b.Env["A"] = "2"
	if Equal(a, b) {
		t.Fatal("expected Equal=false after mutation")
	}
}

func TestResolveAndAttachSuccessAndRetry(t *testing.T) {
	ctx := context.Background()
	upstream := domain.Job{ID: "up", TenantID: "t1", TrustTier: "tier-1", Outputs: map[string]string{"v": "42"}}
	job := domain.Job{
		ID:        "down",
		TenantID:  "t1",
		TrustTier: "tier-1",
		State:     domain.JobQueued,
		DependsOn: []domain.JobDependency{
			{JobID: "other"},
			{JobID: "up", OutputInputs: []domain.OutputInput{{Key: "v", Env: "VAL", Required: true}}},
		},
	}
	errRetry := errors.New("conflict")
	puts := 0
	updated, cancelled, err := ResolveAndAttach(ctx, job, nil, AttachOps{
		Preload: func(_ context.Context, ids []string, cache map[string]*domain.Job) error {
			if len(ids) != 2 {
				t.Fatalf("expected 2 preload ids, got %v", ids)
			}
			u := upstream
			cache["up"] = &u
			return nil
		},
		LoadJob: func(_ context.Context, id string) (domain.Job, error) {
			if id == "down" {
				return job, nil
			}
			return upstream, nil
		},
		IsNotFound:  func(error) bool { return false },
		IsRetryable: func(err error) bool { return errors.Is(err, errRetry) },
		PutJob: func(_ context.Context, _, next domain.Job) (domain.Job, error) {
			puts++
			if puts == 1 {
				return domain.Job{}, errRetry
			}
			return next, nil
		},
		Exhausted: func(string) error { return errors.New("exhausted") },
	})
	if err != nil || cancelled || puts != 2 || updated.ResolvedOutputs == nil || updated.ResolvedOutputs.Env["VAL"] != "42" {
		t.Fatalf("unexpected attach result: updated=%#v cancelled=%v puts=%d err=%v", updated, cancelled, puts, err)
	}
	// Already attached is a no-op.
	same, cancelled, err := ResolveAndAttach(ctx, updated, map[string]*domain.Job{"up": &upstream}, AttachOps{})
	if err != nil || cancelled || !Equal(same.ResolvedOutputs, updated.ResolvedOutputs) {
		t.Fatalf("expected idempotent no-op, got cancelled=%v err=%v", cancelled, err)
	}
}

func TestResolveAndAttachErrorsAndCancel(t *testing.T) {
	ctx := context.Background()
	if _, cancelled, err := ResolveAndAttach(ctx, domain.Job{ID: "plain"}, nil, AttachOps{}); err != nil || cancelled {
		t.Fatalf("plain job should no-op: cancelled=%v err=%v", cancelled, err)
	}
	job := domain.Job{
		ID:        "down",
		TenantID:  "t1",
		TrustTier: "tier-1",
		State:     domain.JobQueued,
		DependsOn: []domain.JobDependency{{JobID: "up", OutputInputs: []domain.OutputInput{{Key: "v", Required: true}}}},
	}
	errNotFound := errors.New("not found")
	cancelCalled := false
	_, cancelled, err := ResolveAndAttach(ctx, job, nil, AttachOps{
		LoadJob:    func(_ context.Context, _ string) (domain.Job, error) { return domain.Job{}, errNotFound },
		IsNotFound: func(err error) bool { return errors.Is(err, errNotFound) },
		CancelJob: func(_ context.Context, j domain.Job, fail Failure) (domain.Job, error) {
			cancelCalled = true
			if fail.Reason != "missing_output:v" {
				t.Fatalf("unexpected fail: %+v", fail)
			}
			j.State = domain.JobCancelled
			return j, nil
		},
	})
	if err != nil || !cancelled || !cancelCalled {
		t.Fatalf("expected fail-closed cancel, got cancelled=%v cancelCalled=%v err=%v", cancelled, cancelCalled, err)
	}
	errBoom := errors.New("boom")
	if _, _, err := ResolveAndAttach(ctx, job, nil, AttachOps{
		Preload: func(_ context.Context, _ []string, _ map[string]*domain.Job) error { return errBoom },
	}); !errors.Is(err, errBoom) {
		t.Fatalf("expected preload error, got %v", err)
	}
	if _, _, err := ResolveAndAttach(ctx, job, nil, AttachOps{
		LoadJob:    func(_ context.Context, _ string) (domain.Job, error) { return domain.Job{}, errBoom },
		IsNotFound: func(error) bool { return false },
	}); !errors.Is(err, errBoom) {
		t.Fatalf("expected load error, got %v", err)
	}
	// Non-queued job skips PutJob.
	runningJob := job
	runningJob.State = domain.JobRunning
	upstream := domain.Job{ID: "up", TenantID: "t1", TrustTier: "tier-1", Outputs: map[string]string{"v": "1"}}
	if got, cancelled, err := ResolveAndAttach(ctx, runningJob, map[string]*domain.Job{"up": &upstream}, AttachOps{}); err != nil || cancelled || got.State != domain.JobRunning {
		t.Fatalf("expected running job skip, got state=%q cancelled=%v err=%v", got.State, cancelled, err)
	}
}
