package nodeapi

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redact"
)

func TestCompleteAttemptWithSummaryAndAnnotations(t *testing.T) {
	env := newNodeTestEnv(t)
	ctx := context.Background()
	poolID, sysID := env.createSystem(t, domain.SystemOnline)
	attemptID, jobID := env.id(t, domain.KindAttempt), env.id(t, domain.KindJob)
	seedOutputTestJobAndAttempt(t, env, poolID, sysID, jobID, attemptID, nil)

	offerTestAttempt(t, env.store, poolID, sysID, attemptID, jobID)
	claimed, _, _, err := env.svc.ClaimLease(ctx, sysID, "claim-ev", []byte(`{"attempt_id":"`+attemptID+`"}`), attemptID)
	if err != nil {
		t.Fatal(err)
	}

	// Oversized summary fails closed with 422.
	oversizedSummary := strings.Repeat("x", domain.MaxAttemptSummaryBytes+1)
	if _, _, _, err := env.svc.CompleteAttemptWithEvidence(ctx, sysID, attemptID, claimed.FenceToken, 0, "passed", "", nil, nil, nil, nil, nil, oversizedSummary, nil, "complete-bad-sum", []byte(`{"exit_code":0}`)); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("oversized summary err=%v, want ErrUnprocessable", err)
	}

	// Too many annotations fail closed with 422.
	tooMany := make([]domain.AttemptAnnotation, domain.MaxAttemptAnnotations+1)
	for i := range tooMany {
		tooMany[i] = domain.AttemptAnnotation{Level: domain.AnnotationLevelNotice, Message: "msg"}
	}
	if _, _, _, err := env.svc.CompleteAttemptWithEvidence(ctx, sysID, attemptID, claimed.FenceToken, 0, "passed", "", nil, nil, nil, nil, nil, "", tooMany, "complete-bad-ann", []byte(`{"exit_code":0}`)); !errors.Is(err, ErrUnprocessable) {
		t.Fatalf("too many annotations err=%v, want ErrUnprocessable", err)
	}

	const testRedactionToken = "ghp_" + "1234567890abcdefghijklmnopqrstuvwxyz1234"
	line := 42
	annotations := []domain.AttemptAnnotation{{
		Level:   domain.AnnotationLevelError,
		File:    "pkg/foo.go",
		Line:    &line,
		Title:   "Build check",
		Message: "failed with " + testRedactionToken,
	}}
	summary := "## Build\nToken: " + testRedactionToken + "\n"
	reqBody := []byte(`{"exit_code":0,"summary":"## Build"}`)

	completed, status, body, err := env.svc.CompleteAttemptWithEvidence(ctx, sysID, attemptID, claimed.FenceToken, 0, "passed", "", nil, nil, nil, nil, nil, summary, annotations, "complete-ev-ok", reqBody)
	if err != nil || status != 200 {
		t.Fatalf("CompleteAttemptWithEvidence status=%d err=%v", status, err)
	}
	if strings.Contains(completed.Summary, "ghp_") || !strings.Contains(completed.Summary, redact.RedactedValue) {
		t.Fatalf("summary was not redacted: %q", completed.Summary)
	}
	if len(completed.Annotations) != 1 || strings.Contains(completed.Annotations[0].Message, "ghp_") || !strings.Contains(completed.Annotations[0].Message, redact.RedactedValue) {
		t.Fatalf("annotations were not redacted: %+v", completed.Annotations)
	}

	// Identical idempotent replay succeeds with identical payload.
	_, replayStatus, replayBody, err := env.svc.CompleteAttemptWithEvidence(ctx, sysID, attemptID, claimed.FenceToken, 0, "passed", "", nil, nil, nil, nil, nil, summary, annotations, "complete-ev-ok", reqBody)
	if err != nil || replayStatus != 200 || string(replayBody) != string(body) {
		t.Fatalf("replay status=%d err=%v", replayStatus, err)
	}

	// Conflicting summary on a new idempotency key fails closed with 409.
	if _, _, _, err := env.svc.CompleteAttemptWithEvidence(ctx, sysID, attemptID, claimed.FenceToken, 0, "passed", "", nil, nil, nil, nil, nil, "## Different", annotations, "complete-ev-conflict", []byte(`{"exit_code":0,"summary":"## Different"}`)); !errors.Is(err, ErrConflict) {
		t.Fatalf("conflicting replay err=%v, want ErrConflict", err)
	}

	// Reconciliation projects summary and annotations onto the canonical domain.Attempt.
	if err := env.svc.reconcileTerminalAttempt(ctx, completed); err != nil {
		t.Fatalf("reconcileTerminalAttempt: %v", err)
	}
	rawAtt, _, err := env.entities.Load(ctx, domain.KindAttempt, attemptID)
	if err != nil {
		t.Fatalf("load attempt: %v", err)
	}
	var persisted domain.Attempt
	if err := json.Unmarshal(rawAtt, &persisted); err != nil {
		t.Fatalf("unmarshal attempt: %v", err)
	}
	if persisted.Summary != completed.Summary {
		t.Fatalf("persisted.Summary = %q, want %q", persisted.Summary, completed.Summary)
	}
	if len(persisted.Annotations) != 1 || persisted.Annotations[0].File != "pkg/foo.go" || persisted.Annotations[0].Line == nil || *persisted.Annotations[0].Line != 42 {
		t.Fatalf("persisted.Annotations = %+v", persisted.Annotations)
	}
}
