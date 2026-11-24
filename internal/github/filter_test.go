package github

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
)

func strPtr(s string) *string { return &s }
func i64Ptr(v int64) *int64   { return &v }

func makeWorkflowJob(t *testing.T, action string, id int64, labels []string, conclusion *string, runnerID *int64) []byte {
	t.Helper()
	var p workflowJobPayload
	p.Action = action
	p.Repository.FullName = "acme/widgets"
	p.WorkflowJob.ID = id
	p.WorkflowJob.Labels = labels
	p.WorkflowJob.Conclusion = conclusion
	p.WorkflowJob.RunnerID = runnerID
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func newTestFilter(t *testing.T, cfg JobFilterConfig) *JobFilter {
	t.Helper()
	if cfg.MaxTrackedJobs == 0 {
		cfg.MaxTrackedJobs = 10
	}
	f, err := NewJobFilter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestNewJobFilterValidation(t *testing.T) {
	if _, err := NewJobFilter(JobFilterConfig{MaxTrackedJobs: 1, AcceptedActions: []string{""}}); err == nil {
		t.Error("empty accepted action accepted")
	}
	if _, err := NewJobFilter(JobFilterConfig{MaxTrackedJobs: 1, LabelSelectors: [][]string{{}}}); err == nil {
		t.Error("empty selector group accepted")
	}
}

func TestJobFilterEventAndActionGates(t *testing.T) {
	f := newTestFilter(t, JobFilterConfig{LabelSelectors: [][]string{{"self-hosted"}}})

	d, err := f.Evaluate("push", []byte(`{}`))
	if err != nil || d.Keep {
		t.Fatalf("non-workflow_job event = %+v, %v; want drop", d, err)
	}
	if !strings.Contains(d.Reason, "not a workflow_job") {
		t.Errorf("reason = %q", d.Reason)
	}

	d, err = f.Evaluate(EventWorkflowJob, []byte(`{not json`))
	if err == nil || d.Keep {
		t.Fatalf("malformed payload = %+v, %v; want error", d, err)
	}

	payload := makeWorkflowJob(t, "in_progress", 1, []string{"self-hosted"}, nil, nil)
	d, err = f.Evaluate(EventWorkflowJob, payload)
	if err != nil || d.Keep {
		t.Fatalf("unaccepted action = %+v, %v; want drop", d, err)
	}
	if !strings.Contains(d.Reason, "action not accepted") {
		t.Errorf("reason = %q", d.Reason)
	}
}

func TestJobFilterLabelSelectors(t *testing.T) {
	f := newTestFilter(t, JobFilterConfig{
		LabelSelectors: [][]string{{"self-hosted", "linux"}, {"gpu"}},
	})

	cases := []struct {
		name   string
		labels []string
		want   bool
	}{
		{"all labels of first group", []string{"Self-Hosted", "Linux", "x64"}, true},
		{"second group alone", []string{"gpu"}, true},
		{"partial first group", []string{"self-hosted"}, false},
		{"no labels", nil, false},
		{"empty labels", []string{}, false},
	}
	for i, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			payload := makeWorkflowJob(t, ActionQueued, int64(i+1), tt.labels, nil, nil)
			d, err := f.Evaluate(EventWorkflowJob, payload)
			if err != nil {
				t.Fatal(err)
			}
			if d.Keep != tt.want {
				t.Fatalf("labels %v: Keep = %v (reason %q); want %v", tt.labels, d.Keep, d.Reason, tt.want)
			}
		})
	}
}

func TestJobFilterEmptySelectorsFailClosed(t *testing.T) {
	f := newTestFilter(t, JobFilterConfig{})
	payload := makeWorkflowJob(t, ActionQueued, 1, []string{"self-hosted"}, nil, nil)
	d, err := f.Evaluate(EventWorkflowJob, payload)
	if err != nil || d.Keep {
		t.Fatalf("empty selectors = %+v, %v; want drop", d, err)
	}
}

func TestJobFilterQueuedCompletedLifecycle(t *testing.T) {
	f := newTestFilter(t, JobFilterConfig{LabelSelectors: [][]string{{"self-hosted"}}})

	queued := makeWorkflowJob(t, ActionQueued, 42, []string{"self-hosted"}, nil, nil)
	d, err := f.Evaluate(EventWorkflowJob, queued)
	if err != nil || !d.Keep {
		t.Fatalf("queued = %+v, %v; want keep", d, err)
	}

	completed := makeWorkflowJob(t, ActionCompleted, 42, []string{"self-hosted"}, strPtr(CheckRunConclusionSuccess), i64Ptr(7))
	d, err = f.Evaluate(EventWorkflowJob, completed)
	if err != nil || !d.Keep {
		t.Fatalf("completed after queued = %+v, %v; want keep", d, err)
	}

	// The pending entry was consumed: a second completion is orphaned.
	d, err = f.Evaluate(EventWorkflowJob, completed)
	if err != nil || d.Keep {
		t.Fatalf("repeated completed = %+v, %v; want drop", d, err)
	}
	if !strings.Contains(d.Reason, "completed without queued") {
		t.Errorf("reason = %q", d.Reason)
	}
}

func TestJobFilterCompletedWithoutQueued(t *testing.T) {
	f := newTestFilter(t, JobFilterConfig{LabelSelectors: [][]string{{"self-hosted"}}})
	payload := makeWorkflowJob(t, ActionCompleted, 99, []string{"self-hosted"}, strPtr(CheckRunConclusionFailure), i64Ptr(3))
	d, err := f.Evaluate(EventWorkflowJob, payload)
	if err != nil || d.Keep {
		t.Fatalf("orphaned completed = %+v, %v; want drop", d, err)
	}
}

func TestJobFilterARC2118Noise(t *testing.T) {
	f := newTestFilter(t, JobFilterConfig{LabelSelectors: [][]string{{"self-hosted"}}})

	// Even with a tracked queued job, GitHub's check-run completions are
	// dropped: skipped conclusions and success without a runner assignment.
	queued := makeWorkflowJob(t, ActionQueued, 5, []string{"self-hosted"}, nil, nil)
	if d, err := f.Evaluate(EventWorkflowJob, queued); err != nil || !d.Keep {
		t.Fatalf("queued = %+v, %v; want keep", d, err)
	}

	skipped := makeWorkflowJob(t, ActionCompleted, 5, []string{"self-hosted"}, strPtr(CheckRunConclusionSkipped), nil)
	d, err := f.Evaluate(EventWorkflowJob, skipped)
	if err != nil || d.Keep {
		t.Fatalf("skipped completion = %+v, %v; want drop", d, err)
	}

	noRunner := makeWorkflowJob(t, ActionCompleted, 5, []string{"self-hosted"}, strPtr(CheckRunConclusionSuccess), nil)
	d, err = f.Evaluate(EventWorkflowJob, noRunner)
	if err != nil || d.Keep {
		t.Fatalf("success without runner = %+v, %v; want drop", d, err)
	}
	if !strings.Contains(d.Reason, "check-run completion without runner") {
		t.Errorf("reason = %q", d.Reason)
	}
}

func TestJobFilterSuccessfulCompletionRequiresPositiveRunnerID(t *testing.T) {
	// A zero runner ID does not identify a runner.
	f := newTestFilter(t, JobFilterConfig{LabelSelectors: [][]string{{"self-hosted"}}})

	queued := makeWorkflowJob(t, ActionQueued, 8, []string{"self-hosted"}, nil, nil)
	if d, err := f.Evaluate(EventWorkflowJob, queued); err != nil || !d.Keep {
		t.Fatalf("queued = %+v, %v; want keep", d, err)
	}
	completed := makeWorkflowJob(t, ActionCompleted, 8, []string{"self-hosted"}, strPtr(CheckRunConclusionSuccess), i64Ptr(0))
	d, err := f.Evaluate(EventWorkflowJob, completed)
	if err != nil || d.Keep {
		t.Fatalf("runner_id=0 completion = %+v, %v; want drop", d, err)
	}
}

func TestJobFilterAcceptedActionsAndPendingBound(t *testing.T) {
	f := newTestFilter(t, JobFilterConfig{
		LabelSelectors:  [][]string{{"self-hosted"}},
		AcceptedActions: []string{ActionQueued},
	})
	completed := makeWorkflowJob(t, ActionCompleted, 1, []string{"self-hosted"}, strPtr(CheckRunConclusionSuccess), i64Ptr(1))
	d, err := f.Evaluate(EventWorkflowJob, completed)
	if err != nil || d.Keep {
		t.Fatalf("completed not in accepted actions = %+v, %v; want drop", d, err)
	}

	// MaxTrackedJobs=1: queuing job B evicts job A's pending entry, so A's
	// completion is orphaned while B's still passes.
	bounded := newTestFilter(t, JobFilterConfig{
		LabelSelectors: [][]string{{"self-hosted"}},
		MaxTrackedJobs: 1,
	})
	for _, id := range []int64{1, 2} {
		payload := makeWorkflowJob(t, ActionQueued, id, []string{"self-hosted"}, nil, nil)
		if d, err := bounded.Evaluate(EventWorkflowJob, payload); err != nil || !d.Keep {
			t.Fatalf("queued %d = %+v, %v; want keep", id, d, err)
		}
	}
	orphan := makeWorkflowJob(t, ActionCompleted, 1, []string{"self-hosted"}, strPtr(CheckRunConclusionFailure), i64Ptr(1))
	if d, err := bounded.Evaluate(EventWorkflowJob, orphan); err != nil || d.Keep {
		t.Fatalf("evicted pending completion = %+v, %v; want drop", d, err)
	}
	kept := makeWorkflowJob(t, ActionCompleted, 2, []string{"self-hosted"}, strPtr(CheckRunConclusionFailure), i64Ptr(1))
	if d, err := bounded.Evaluate(EventWorkflowJob, kept); err != nil || !d.Keep {
		t.Fatalf("tracked completion = %+v, %v; want keep", d, err)
	}
}

func TestJobFilterDuplicatePreservesFIFO(t *testing.T) {
	f := newTestFilter(t, JobFilterConfig{MaxTrackedJobs: 2, LabelSelectors: [][]string{{"linux"}}})
	evaluate := func(action string, id int64) Decision {
		t.Helper()
		d, err := f.Evaluate(EventWorkflowJob, makeWorkflowJob(t, action, id, []string{"linux"}, strPtr("cancelled"), nil))
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	if !evaluate(ActionQueued, 1).Keep || !evaluate(ActionQueued, 2).Keep || evaluate(ActionQueued, 2).Keep {
		t.Fatal("duplicate queued event must be dropped")
	}
	if len(f.pending) != 2 || !evaluate(ActionQueued, 3).Keep || evaluate(ActionCompleted, 1).Keep || !evaluate(ActionCompleted, 2).Keep || !evaluate(ActionCompleted, 3).Keep {
		t.Fatal("expected FIFO eviction and cancellation of both remaining jobs")
	}
	if _, err := f.Evaluate(EventWorkflowJob, makeWorkflowJob(t, ActionQueued, 0, []string{"linux"}, nil, nil)); err == nil {
		t.Fatal("missing ID accepted")
	}
}

// TestJobFilterConcurrent drives Evaluate from many goroutines against one
// filter; under -race this catches unsynchronized access to the pending
// ledger and the FIFO list.
func TestJobFilterConcurrent(t *testing.T) {
	f := newTestFilter(t, JobFilterConfig{
		LabelSelectors: [][]string{{"self-hosted"}},
		MaxTrackedJobs: 64,
	})
	const workers = 32
	var wg sync.WaitGroup
	var mu sync.Mutex
	kept, dropped := 0, 0
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			queued := makeWorkflowJob(t, ActionQueued, id, []string{"self-hosted"}, nil, nil)
			d, err := f.Evaluate(EventWorkflowJob, queued)
			if err != nil {
				t.Errorf("queued %d: %v", id, err)
				return
			}
			mu.Lock()
			if d.Keep {
				kept++
			} else {
				dropped++
			}
			mu.Unlock()
			// Repeat the same delivery and complete the job; both paths
			// mutate the shared ledger concurrently.
			if _, err := f.Evaluate(EventWorkflowJob, queued); err != nil {
				t.Errorf("duplicate queued %d: %v", id, err)
			}
			completed := makeWorkflowJob(t, ActionCompleted, id, []string{"self-hosted"}, strPtr(CheckRunConclusionFailure), i64Ptr(1))
			if _, err := f.Evaluate(EventWorkflowJob, completed); err != nil {
				t.Errorf("completed %d: %v", id, err)
			}
		}(int64(w + 1))
	}
	wg.Wait()
	if kept != workers || dropped != 0 {
		t.Fatalf("kept=%d dropped=%d; want %d kept, 0 dropped", kept, dropped, workers)
	}
}
