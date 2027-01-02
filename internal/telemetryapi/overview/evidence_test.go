package overview

import (
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	telemetryhttp "github.com/GroepOnline/Smart-load-orchestra/internal/httpapi/telemetry"
)

func TestRuntimeAttemptFromDomainAndEvidence(t *testing.T) {
	t.Parallel()

	usage := int64(1)
	dur := int64(250)
	logComplete := true
	digest := "sha256:abc"
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	att := domain.Attempt{
		ID:                 "att_1",
		Revision:           3,
		CreatedAt:          now,
		UpdatedAt:          now,
		JobID:              "job_1",
		SystemID:           "sys_1",
		FenceToken:         7,
		HandoffMode:        "DIRECT",
		IsolationClass:     "standard",
		EstimatedUnits:     2,
		State:              domain.AttemptSucceeded,
		MeasuredUsage:      &usage,
		MeasuredDurationMS: &dur,
		LogComplete:        &logComplete,
		ExecutorDigest:     &digest,
		LeaseExpiresAtMs:   123456,
		CacheTelemetry: &domain.AttemptCacheTelemetry{
			Hits:                4,
			Misses:              1,
			RemoteHits:          2,
			RemoteMisses:        1,
			RemoteDownloadBytes: 100,
			RemoteUploadBytes:   50,
			RemoteLatencyMS:     12,
		},
		Outputs: map[string]string{"artifact": "ok"},
		Summary: "# Report\nPassed",
		Annotations: []domain.AttemptAnnotation{
			{
				Level:     domain.AnnotationLevelWarning,
				File:      "main.go",
				Line:      new(5),
				EndLine:   new(6),
				Col:       new(1),
				EndColumn: new(4),
				Title:     "Lint",
				Message:   "unused var",
			},
		},
	}

	got := RuntimeAttemptFromDomain(att)
	if got.Id != "att_1" || got.LeaseExpiresAtMs == nil || *got.LeaseExpiresAtMs != 123456 {
		t.Fatalf("unexpected base fields: %+v", got)
	}
	if got.CacheTelemetry == nil || *got.CacheTelemetry.Hits != 4 {
		t.Fatalf("unexpected cache telemetry: %+v", got.CacheTelemetry)
	}
	if got.Outputs == nil || (*got.Outputs)["artifact"] != "ok" {
		t.Fatalf("unexpected outputs: %+v", got.Outputs)
	}
	if got.Summary == nil || *got.Summary != "# Report\nPassed" {
		t.Fatalf("unexpected summary: %+v", got.Summary)
	}
	if got.Annotations == nil || len(*got.Annotations) != 1 || *(*got.Annotations)[0].File != "main.go" {
		t.Fatalf("unexpected annotations: %+v", got.Annotations)
	}
	if ConvertAnnotations(nil) != nil {
		t.Fatal("expected nil for empty ConvertAnnotations")
	}
}

func TestApplyRuntimeAttemptEvidence(t *testing.T) {
	t.Parallel()

	var out telemetryhttp.RuntimeAttempt
	err := ApplyRuntimeAttemptEvidence(map[string]string{
		"summary":          "## Done",
		"annotations_json": `[{"level":"error","file":"x.go","line":3,"message":"fail"}]`,
	}, &out)
	if err != nil {
		t.Fatalf("ApplyRuntimeAttemptEvidence returned error: %v", err)
	}
	if out.Summary == nil || *out.Summary != "## Done" {
		t.Fatalf("unexpected summary: %+v", out.Summary)
	}
	if out.Annotations == nil || len(*out.Annotations) != 1 {
		t.Fatalf("unexpected annotations: %+v", out.Annotations)
	}

	if err := ApplyRuntimeAttemptEvidence(map[string]string{"summary": "bad\x00"}, &out); err == nil {
		t.Fatal("expected error for invalid summary")
	}
	if err := ApplyRuntimeAttemptEvidence(map[string]string{"annotations_json": "{bad"}, &out); err == nil {
		t.Fatal("expected error for malformed annotations_json")
	}
	if err := ApplyRuntimeAttemptEvidence(map[string]string{"annotations_json": `[{"level":"invalid","message":"m"}]`}, &out); err == nil {
		t.Fatal("expected error for invalid annotation level")
	}
}
