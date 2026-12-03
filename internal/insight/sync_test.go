package insight

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
)

type createdIssue struct {
	title  string
	body   string
	labels []string
}

type postedComment struct {
	number int
	body   string
}

type fakeTracker struct {
	issues       []ExistingIssue
	comments     map[int][]string
	created      []createdIssue
	posted       []postedComment
	nextNumber   int
	listErr      error
	commentsErr  error
	createErr    error
	commentErr   error
	listCalls    int
	commentCalls int
}

func (f *fakeTracker) ListOpen(_ context.Context, _ string) ([]ExistingIssue, error) {
	f.listCalls++
	return f.issues, f.listErr
}

func (f *fakeTracker) ListComments(_ context.Context, number int) ([]string, error) {
	if f.commentsErr != nil {
		return nil, f.commentsErr
	}
	return f.comments[number], nil
}

func (f *fakeTracker) CreateIssue(_ context.Context, title, body string, labels []string) (int, error) {
	if f.createErr != nil {
		return 0, f.createErr
	}
	f.nextNumber++
	f.created = append(f.created, createdIssue{title: title, body: body, labels: labels})
	return f.nextNumber, nil
}

func (f *fakeTracker) CreateComment(_ context.Context, number int, body string) (int64, error) {
	if f.commentErr != nil {
		return 0, f.commentErr
	}
	f.commentCalls++
	f.posted = append(f.posted, postedComment{number: number, body: body})
	return int64(f.commentCalls), nil
}

func TestPlanAll(t *testing.T) {
	t.Parallel()
	insight := sampleInsight()
	existing := []ExistingIssue{
		{Number: 7, Body: "<!-- insight:fingerprint " + insight.Fingerprint + " -->\n<!-- insight:evidence " + insight.Evidence[0] + " -->"},
		{Number: 8, Title: "[auto-insight " + insight.Fingerprint + "] ci: x"},
		{Number: 9, Body: "<!-- insight:fingerprint nope -->"},
	}
	plans := PlanAll([]Insight{insight}, existing)
	if len(plans) != 1 {
		t.Fatalf("got %d plans", len(plans))
	}
	if plans[0].Action != ActionComment || plans[0].IssueNumber != 7 {
		t.Fatalf("plan = %+v, want comment on #7", plans[0])
	}
	if !slices.Equal(plans[0].NewEvidence, []string{insight.Evidence[1]}) {
		t.Fatalf("new evidence = %v", plans[0].NewEvidence)
	}
}

func TestPlanAllSkipsFullyKnownEvidence(t *testing.T) {
	t.Parallel()
	insight := sampleInsight()
	body := "<!-- insight:fingerprint " + insight.Fingerprint + " -->\n" +
		"<!-- insight:evidence " + insight.Evidence[0] + " -->\n" +
		"<!-- insight:evidence " + insight.Evidence[1] + " -->"
	plans := PlanAll([]Insight{insight}, []ExistingIssue{{Number: 3, Body: body}})
	if plans[0].Action != ActionSkip {
		t.Fatalf("plan = %+v, want skip", plans[0])
	}
}

func TestPlanAllDoesNotMutateInsightEvidence(t *testing.T) {
	t.Parallel()
	insight := sampleInsight()
	original := append([]string(nil), insight.Evidence...)
	body := "<!-- insight:fingerprint " + insight.Fingerprint + " -->\n" +
		"<!-- insight:evidence " + insight.Evidence[0] + " -->"
	plans := PlanAll([]Insight{insight}, []ExistingIssue{{Number: 3, Body: body}})
	if !slices.Equal(insight.Evidence, original) {
		t.Fatalf("input evidence mutated: got %v want %v", insight.Evidence, original)
	}
	if !slices.Equal(plans[0].NewEvidence, []string{insight.Evidence[1]}) {
		t.Fatalf("new evidence = %v", plans[0].NewEvidence)
	}
}

func TestSyncCreateIncludesConfiguredDedupeLabel(t *testing.T) {
	t.Parallel()
	tracker := &fakeTracker{}
	result, err := Sync(context.Background(), tracker, []Insight{sampleInsight()}, SyncOptions{Label: "insight:custom"})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if result.Created != 1 || len(tracker.created) != 1 {
		t.Fatalf("result=%+v created=%+v", result, tracker.created)
	}
	if !slices.Contains(tracker.created[0].labels, "insight:custom") {
		t.Fatalf("created labels missing configured dedupe label: %v", tracker.created[0].labels)
	}
}

func TestPlanAllPrefersLowestIssueNumber(t *testing.T) {
	t.Parallel()
	insight := sampleInsight()
	body := "<!-- insight:fingerprint " + insight.Fingerprint + " -->"
	plans := PlanAll([]Insight{insight}, []ExistingIssue{{Number: 12, Body: body}, {Number: 4, Body: body}})
	if plans[0].IssueNumber != 4 {
		t.Fatalf("issue number = %d, want 4", plans[0].IssueNumber)
	}
}

func TestPlanAllCreatesWhenNoMatch(t *testing.T) {
	t.Parallel()
	plans := PlanAll([]Insight{sampleInsight()}, nil)
	if plans[0].Action != ActionCreate || plans[0].Title == "" || len(plans[0].Labels) == 0 {
		t.Fatalf("plan = %+v", plans[0])
	}
}

func TestSyncCreatesIssue(t *testing.T) {
	t.Parallel()
	tracker := &fakeTracker{}
	insight := sampleInsight()
	result, err := Sync(context.Background(), tracker, []Insight{insight}, SyncOptions{
		Label:       "insight:auto",
		ExtraLabels: []string{"custom"},
		Render:      RenderContext{RepoURL: "https://github.com/o/r"},
	})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if result.Created != 1 || result.Commented != 0 || result.Skipped != 0 {
		t.Fatalf("result = %+v", result)
	}
	if len(tracker.created) != 1 {
		t.Fatalf("created = %+v", tracker.created)
	}
	created := tracker.created[0]
	if ParseFingerprint(created.body) != insight.Fingerprint {
		t.Fatal("created body lost the fingerprint marker")
	}
	if !slices.Equal(created.labels, []string{"insight:auto", "type:bug", "priority:p1", "area:ci", "custom"}) {
		t.Fatalf("labels = %v", created.labels)
	}
	if !slices.Equal(EvidenceIDs(created.body), insight.Evidence) {
		t.Fatalf("created evidence = %v", EvidenceIDs(created.body))
	}
}

func TestSyncCommentsOnExistingIssue(t *testing.T) {
	t.Parallel()
	insight := sampleInsight()
	tracker := &fakeTracker{
		issues: []ExistingIssue{{
			Number: 7,
			Body:   "<!-- insight:fingerprint " + insight.Fingerprint + " -->\n<!-- insight:evidence " + insight.Evidence[0] + " -->",
		}},
	}
	result, err := Sync(context.Background(), tracker, []Insight{insight}, SyncOptions{Label: "insight:auto"})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if result.Commented != 1 || len(tracker.posted) != 1 {
		t.Fatalf("result=%+v posted=%+v", result, tracker.posted)
	}
	if tracker.posted[0].number != 7 || !slices.Equal(EvidenceIDs(tracker.posted[0].body), []string{insight.Evidence[1]}) {
		t.Fatalf("comment = %+v", tracker.posted[0])
	}
}

func TestSyncSkipsWhenCommentAlreadyHasEvidence(t *testing.T) {
	t.Parallel()
	insight := sampleInsight()
	tracker := &fakeTracker{
		issues: []ExistingIssue{{Number: 7, Body: "<!-- insight:fingerprint " + insight.Fingerprint + " -->"}},
		comments: map[int][]string{
			7: {"<!-- insight:evidence " + insight.Evidence[0] + " -->\n<!-- insight:evidence " + insight.Evidence[1] + " -->"},
		},
	}
	result, err := Sync(context.Background(), tracker, []Insight{insight}, SyncOptions{})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if result.Skipped != 1 || len(tracker.posted) != 0 {
		t.Fatalf("result=%+v posted=%+v", result, tracker.posted)
	}
}

func TestSyncSecondDuplicateInsightComments(t *testing.T) {
	t.Parallel()
	first := sampleInsight()
	second := sampleInsight()
	second.Evidence = []string{"later-evidence"}
	tracker := &fakeTracker{}
	result, err := Sync(context.Background(), tracker, []Insight{first, second}, SyncOptions{})
	if err != nil {
		t.Fatalf("Sync: %v", err)
	}
	if result.Created != 1 || result.Commented != 1 || len(tracker.posted) != 1 {
		t.Fatalf("result=%+v posted=%+v", result, tracker.posted)
	}
	if !slices.Equal(EvidenceIDs(tracker.posted[0].body), []string{"later-evidence"}) {
		t.Fatalf("comment evidence = %v", EvidenceIDs(tracker.posted[0].body))
	}
}

func TestSyncFailures(t *testing.T) {
	t.Parallel()
	insight := sampleInsight()
	tests := []struct {
		name    string
		tracker *fakeTracker
		want    string
	}{
		{"list", &fakeTracker{listErr: errors.New("boom")}, "refusing to create duplicates"},
		{"comments", &fakeTracker{
			issues:      []ExistingIssue{{Number: 1, Body: "<!-- insight:fingerprint " + insight.Fingerprint + " -->"}},
			commentsErr: errors.New("comments down"),
		}, "list comments"},
		{"create", &fakeTracker{createErr: errors.New("create down")}, "create insight issue"},
		{"comment", &fakeTracker{
			issues:     []ExistingIssue{{Number: 1, Body: "<!-- insight:fingerprint " + insight.Fingerprint + " -->"}},
			commentErr: errors.New("comment down"),
		}, "comment on issue"},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			_, err := Sync(context.Background(), test.tracker, []Insight{insight}, SyncOptions{})
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want %q", err, test.want)
			}
			if test.tracker.listCalls != 1 {
				t.Fatalf("list calls = %d", test.tracker.listCalls)
			}
		})
	}
}

func TestSyncRequiresTracker(t *testing.T) {
	t.Parallel()
	if _, err := Sync(context.Background(), nil, nil, SyncOptions{}); err == nil {
		t.Fatal("nil tracker accepted")
	}
}

func TestSortedFingerprints(t *testing.T) {
	t.Parallel()
	got := SortedFingerprints([]Plan{{Fingerprint: "b"}, {Fingerprint: "a"}})
	if !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("SortedFingerprints = %v", got)
	}
}
