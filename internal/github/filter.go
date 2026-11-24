package github

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
)

// defaultMaxTrackedJobs bounds the queued-job ledger when
// JobFilterConfig.MaxTrackedJobs is not set.
var defaultMaxTrackedJobs = 4096

// JobFilterConfig carries the Class-C selector configuration for the
// workflow_job filter. Runner labels are deployment data and must arrive
// here from configuration; they are never constants.
type JobFilterConfig struct {
	// LabelSelectors selects workflow_job deliveries: the job is kept when
	// its labels contain every label of at least one selector group
	// (groups are OR-ed, labels within a group are AND-ed). An empty
	// selector list matches nothing, failing closed.
	LabelSelectors [][]string

	// AcceptedActions lists the workflow_job actions the filter evaluates.
	// Empty defaults to queued and completed.
	AcceptedActions []string

	// MaxTrackedJobs bounds the queued-job ledger used to suppress
	// completed deliveries that have no matching queued delivery. When the
	// ledger is full the oldest-tracked entry is evicted on a best-effort
	// basis. Non-positive values use defaultMaxTrackedJobs.
	MaxTrackedJobs int
}

// Decision is the filter verdict for one webhook delivery.
type Decision struct {
	// Keep reports whether the delivery should be processed downstream.
	Keep bool
	// Reason is a short machine-greppable explanation (empty when Keep).
	Reason string
}

// workflowJobPayload is the subset of the workflow_job webhook delivery
// the filter needs.
type workflowJobPayload struct {
	Action     string `json:"action"`
	Repository struct {
		FullName string `json:"full_name"`
	} `json:"repository"`
	WorkflowJob struct {
		ID         int64    `json:"id"`
		Labels     []string `json:"labels"`
		Conclusion *string  `json:"conclusion"`
		RunnerID   *int64   `json:"runner_id"`
	} `json:"workflow_job"`
}

func (p workflowJobPayload) jobKey() string {
	return p.Repository.FullName + "#" + strconv.FormatInt(p.WorkflowJob.ID, 10)
}

// JobFilter applies the ARC #2118 workflow_job rules: only configured
// actions on jobs whose labels match the configured selectors pass, and a
// completed delivery is kept only when a matching queued delivery was seen
// (mirroring ARC's capacity-reservation semantics). Check-run noise is
// suppressed deterministically: skipped conclusions and successful
// completions without a runner assignment are dropped.
type JobFilter struct {
	mu         sync.Mutex
	selectors  [][]string
	actions    map[string]struct{}
	pending    map[string]struct{}
	maxPending int
}

// NewJobFilter validates cfg and returns a ready filter.
func NewJobFilter(cfg JobFilterConfig) (*JobFilter, error) {
	actions := cfg.AcceptedActions
	if len(actions) == 0 {
		actions = []string{ActionQueued, ActionCompleted}
	}
	actionSet := make(map[string]struct{}, len(actions))
	for _, action := range actions {
		if action == "" {
			return nil, errors.New("accepted action must not be empty")
		}
		actionSet[action] = struct{}{}
	}
	selectors := make([][]string, 0, len(cfg.LabelSelectors))
	for _, group := range cfg.LabelSelectors {
		if len(group) == 0 {
			return nil, errors.New("label selector group must not be empty")
		}
		selectors = append(selectors, append([]string(nil), group...))
	}
	maxPending := cfg.MaxTrackedJobs
	if maxPending <= 0 {
		maxPending = defaultMaxTrackedJobs
	}
	return &JobFilter{
		selectors:  selectors,
		actions:    actionSet,
		pending:    make(map[string]struct{}),
		maxPending: maxPending,
	}, nil
}

// Evaluate applies the filter to one verified delivery. eventType is the
// X-GitHub-Event value; payload is the raw request body. Non-workflow_job
// events are dropped with an explanatory reason; malformed payloads return
// an error so the caller can answer 400.
func (f *JobFilter) Evaluate(eventType string, payload []byte) (Decision, error) {
	if eventType != EventWorkflowJob {
		return Decision{Reason: "not a workflow_job event"}, nil
	}
	var ev workflowJobPayload
	if err := json.Unmarshal(payload, &ev); err != nil {
		return Decision{}, fmt.Errorf("decode %s payload: %w", EventWorkflowJob, err)
	}
	if _, ok := f.actions[ev.Action]; !ok {
		return Decision{Reason: "action not accepted: " + ev.Action}, nil
	}
	if !matchAnySelector(f.selectors, ev.WorkflowJob.Labels) {
		return Decision{Reason: "runner labels do not match selectors"}, nil
	}
	switch ev.Action {
	case ActionQueued:
		f.trackQueued(ev)
		return Decision{Keep: true}, nil
	case ActionCompleted:
		return f.evaluateCompleted(ev), nil
	default:
		return Decision{Keep: true}, nil
	}
}

// evaluateCompleted ports the ARC #2118/#2119 rules: skipped conclusions
// and successful completions without a runner assignment are check-run
// noise; every other completion requires a tracked queued delivery.
func (f *JobFilter) evaluateCompleted(ev workflowJobPayload) Decision {
	conclusion := ""
	if ev.WorkflowJob.Conclusion != nil {
		conclusion = *ev.WorkflowJob.Conclusion
	}
	if conclusion == CheckRunConclusionSkipped {
		return Decision{Reason: "conclusion skipped"}
	}
	if conclusion == CheckRunConclusionSuccess && ev.WorkflowJob.RunnerID == nil {
		return Decision{Reason: "check-run completion without runner"}
	}
	key := ev.jobKey()
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.pending[key]; !ok {
		return Decision{Reason: "completed without queued"}
	}
	delete(f.pending, key)
	return Decision{Keep: true}
}

func (f *JobFilter) trackQueued(ev workflowJobPayload) {
	key := ev.jobKey()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.pending) >= f.maxPending && f.maxPending > 0 {
		for id := range f.pending {
			delete(f.pending, id)
			break
		}
	}
	f.pending[key] = struct{}{}
}

// matchAnySelector reports whether labels satisfy at least one selector
// group; every label in a group must be present.
func matchAnySelector(selectors [][]string, labels []string) bool {
	if len(selectors) == 0 {
		return false
	}
	set := make(map[string]struct{}, len(labels))
	for _, label := range labels {
		set[label] = struct{}{}
	}
	for _, group := range selectors {
		match := true
		for _, want := range group {
			if _, ok := set[want]; !ok {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}
