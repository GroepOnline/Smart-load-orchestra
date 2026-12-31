package insight

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Plan actions emitted by [PlanAll].
const (
	ActionCreate  = "create"
	ActionComment = "comment"
	ActionSkip    = "skip"
)

// ExistingIssue is the subset of a tracker issue needed for deduplication.
type ExistingIssue struct {
	Number     int    `json:"number"`
	ExternalID string `json:"external_id,omitempty"`
	Title      string `json:"title"`
	Body       string `json:"body"`
}

// Plan is one deterministic tracker decision for an aggregated insight.
type Plan struct {
	Action      string   `json:"action"`
	Fingerprint string   `json:"fingerprint"`
	Title       string   `json:"title"`
	IssueNumber int      `json:"issue_number,omitempty"`
	ExternalID  string   `json:"external_id,omitempty"`
	NewEvidence []string `json:"new_evidence,omitempty"`
	Labels      []string `json:"labels,omitempty"`
}

// PlanAll computes create/comment/skip decisions without touching the tracker.
// Existing issues are indexed by the fingerprint marker in their body.
func PlanAll(insights []Insight, existing []ExistingIssue) []Plan {
	index := map[string]ExistingIssue{}
	for _, issue := range existing {
		fingerprint := ParseFingerprint(issue.Body)
		if fingerprint == "" {
			fingerprint = ParseFingerprint(issue.Title)
		}
		if fingerprint == "" {
			continue
		}
		if current, ok := index[fingerprint]; !ok || issue.Number < current.Number {
			index[fingerprint] = issue
		}
	}
	plans := make([]Plan, 0, len(insights))
	for _, insight := range insights {
		plan := Plan{
			Fingerprint: insight.Fingerprint,
			Title:       insight.Title(),
			Labels:      insight.Labels(nil),
			NewEvidence: append([]string(nil), insight.Evidence...),
			Action:      ActionCreate,
		}
		if issue, ok := index[insight.Fingerprint]; ok {
			known := evidenceSet(issue.Body)
			for _, id := range insight.Evidence {
				if known[id] {
					plan.NewEvidence = removeString(plan.NewEvidence, id)
				}
			}
			plan.IssueNumber = issue.Number
			plan.ExternalID = issue.ExternalID
			plan.Action = ActionComment
			if len(plan.NewEvidence) == 0 {
				plan.Action = ActionSkip
			}
		}
		plans = append(plans, plan)
	}
	return plans
}

// IssueTracker is the task-creation surface used by [Sync].
type IssueTracker interface {
	ListOpen(ctx context.Context, label string) ([]ExistingIssue, error)
	ListComments(ctx context.Context, number int) ([]string, error)
	CreateIssue(ctx context.Context, title, body string, labels []string) (int, error)
	CreateComment(ctx context.Context, number int, body string) (int64, error)
}

// SyncOptions configures a tracker sync.
type SyncOptions struct {
	Label       string
	ExtraLabels []string
	Render      RenderContext
}

// externalIDResolver is optionally implemented by non-numeric issue trackers
// (such as Linear or Composio) to surface provider-native identifiers in sync results.
type externalIDResolver interface {
	ExternalID(number int) string
}

// SyncItem reports one decision that Sync executed.
type SyncItem struct {
	Action      string `json:"action"`
	Fingerprint string `json:"fingerprint"`
	IssueNumber int    `json:"issue_number,omitempty"`
	ExternalID  string `json:"external_id,omitempty"`
	Evidence    int    `json:"evidence,omitempty"`
}

// SyncResult summarises a tracker sync.
type SyncResult struct {
	Created   int        `json:"created"`
	Commented int        `json:"commented"`
	Skipped   int        `json:"skipped"`
	Items     []SyncItem `json:"items,omitempty"`
}

// Sync creates or comments on GitHub issues. It fails closed when the open
// issue list cannot be read: creating issues without dedup would produce
// duplicates, so the caller must retry instead.
func Sync(ctx context.Context, tracker IssueTracker, insights []Insight, opts SyncOptions) (SyncResult, error) {
	var result SyncResult
	if tracker == nil {
		return result, errors.New("issue tracker is required")
	}
	label := strings.TrimSpace(opts.Label)
	if label == "" {
		label = "insight:auto"
	}
	existing, err := tracker.ListOpen(ctx, label)
	if err != nil {
		return result, fmt.Errorf("list open insights (refusing to create duplicates): %w", err)
	}
	index := map[string]ExistingIssue{}
	for _, issue := range existing {
		fingerprint := ParseFingerprint(issue.Body)
		if fingerprint == "" || index[fingerprint].Number != 0 {
			continue
		}
		index[fingerprint] = issue
	}
	resolver, _ := tracker.(externalIDResolver)
	known := map[int]map[string]bool{}
	for _, insight := range insights {
		if issue, ok := index[insight.Fingerprint]; ok {
			item, err := syncExistingInsight(ctx, tracker, resolver, issue, insight, opts.Render, known)
			if err != nil {
				return result, err
			}
			if item.Action == ActionSkip {
				result.Skipped++
			} else {
				result.Commented++
			}
			result.Items = append(result.Items, item)
			continue
		}
		item, err := createInsightItem(ctx, tracker, resolver, label, insight, opts)
		if err != nil {
			return result, err
		}
		result.Created++
		result.Items = append(result.Items, item)
		index[insight.Fingerprint] = ExistingIssue{Number: item.IssueNumber, ExternalID: item.ExternalID, Title: insight.Title()}
		known[item.IssueNumber] = evidenceSetFrom(insight.Evidence)
	}
	return result, nil
}

func syncExistingInsight(ctx context.Context, tracker IssueTracker, resolver externalIDResolver, issue ExistingIssue, insight Insight, render RenderContext, known map[int]map[string]bool) (SyncItem, error) {
	item := SyncItem{
		Fingerprint: insight.Fingerprint,
		IssueNumber: issue.Number,
		ExternalID:  resolveExternalID(resolver, issue.Number, issue.ExternalID),
	}
	fresh, err := freshEvidence(ctx, tracker, issue, insight, known)
	if err != nil {
		return item, err
	}
	if len(fresh) == 0 {
		item.Action = ActionSkip
		return item, nil
	}
	if _, err := tracker.CreateComment(ctx, issue.Number, insight.Comment(fresh, render)); err != nil {
		return item, fmt.Errorf("comment on issue #%d: %w", issue.Number, err)
	}
	for _, id := range fresh {
		known[issue.Number][id] = true
	}
	item.Action = ActionComment
	item.Evidence = len(fresh)
	return item, nil
}

func createInsightItem(ctx context.Context, tracker IssueTracker, resolver externalIDResolver, label string, insight Insight, opts SyncOptions) (SyncItem, error) {
	item := SyncItem{Fingerprint: insight.Fingerprint}
	number, err := tracker.CreateIssue(ctx, insight.Title(), insight.Body(opts.Render), insight.Labels(append([]string{label}, opts.ExtraLabels...)))
	if err != nil {
		return item, fmt.Errorf("create insight issue: %w", err)
	}
	item.Action = ActionCreate
	item.IssueNumber = number
	item.ExternalID = resolveExternalID(resolver, number, "")
	item.Evidence = len(insight.Evidence)
	return item, nil
}

func resolveExternalID(resolver externalIDResolver, number int, existing string) string {
	if existing != "" || resolver == nil {
		return existing
	}
	return resolver.ExternalID(number)
}

func freshEvidence(ctx context.Context, tracker IssueTracker, issue ExistingIssue, insight Insight, cache map[int]map[string]bool) ([]string, error) {
	known, ok := cache[issue.Number]
	if !ok {
		known = evidenceSet(issue.Body)
		comments, err := tracker.ListComments(ctx, issue.Number)
		if err != nil {
			return nil, fmt.Errorf("list comments on issue #%d: %w", issue.Number, err)
		}
		for _, comment := range comments {
			for _, id := range EvidenceIDs(comment) {
				known[id] = true
			}
		}
		cache[issue.Number] = known
	}
	fresh := make([]string, 0, len(insight.Evidence))
	for _, id := range insight.Evidence {
		if !known[id] {
			fresh = append(fresh, id)
		}
	}
	return fresh, nil
}

func evidenceSet(text string) map[string]bool {
	return evidenceSetFrom(EvidenceIDs(text))
}

func evidenceSetFrom(ids []string) map[string]bool {
	set := make(map[string]bool, len(ids))
	for _, id := range ids {
		set[id] = true
	}
	return set
}

func removeString(values []string, target string) []string {
	for index, value := range values {
		if value == target {
			return append(values[:index], values[index+1:]...)
		}
	}
	return values
}

// SortedFingerprints returns the fingerprints of a plan set, for stable
// summaries in logs and tests.
func SortedFingerprints(plans []Plan) []string {
	fingerprints := make([]string, 0, len(plans))
	for _, plan := range plans {
		fingerprints = append(fingerprints, plan.Fingerprint)
	}
	slices.Sort(fingerprints)
	return fingerprints
}
