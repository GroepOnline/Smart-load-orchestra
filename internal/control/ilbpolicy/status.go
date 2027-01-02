package ilbpolicy

import (
	"regexp"
	"strings"
	"time"
)

const (
	// AutoresearchTriggerScheduled identifies passes run by the background worker.
	AutoresearchTriggerScheduled = "scheduled"
	// AutoresearchTriggerManual identifies passes triggered via the HTTP/CLI/MCP endpoint.
	AutoresearchTriggerManual = "manual"

	// AutoresearchOutcomeStaged indicates a candidate was staged as shadow policy.
	AutoresearchOutcomeStaged = "staged"
	// AutoresearchOutcomeSkipped indicates a pass completed without staging a new candidate.
	AutoresearchOutcomeSkipped = "skipped"
	// AutoresearchOutcomeFailed indicates a pass failed during export, optimization, or staging.
	AutoresearchOutcomeFailed = "failed"
	// AutoresearchOutcomeDryRun indicates a dry-run pass evaluated without persisting state.
	AutoresearchOutcomeDryRun = "dry_run"

	maxAutoresearchErrorLen = 512
)

var authHeaderTokenPattern = regexp.MustCompile(`(?i)\b(authorization\s*:\s*\S+(?:\s+\S+)?|(?:bearer|dpop)\s+[A-Za-z0-9._~+/=-]+)`)

// CloneAutoresearchStatus returns a deep copy of in, or nil when in is nil.
func CloneAutoresearchStatus(in *AutoresearchStatus) *AutoresearchStatus {
	if in == nil {
		return nil
	}
	cp := *in
	if in.LastRunAt != nil {
		ts := *in.LastRunAt
		cp.LastRunAt = &ts
	}
	return &cp
}

// SanitizeAutoresearchError redacts bearer/DPoP/Authorization credentials,
// strips control characters, and caps length for durable storage.
func SanitizeAutoresearchError(err error) string {
	if err == nil {
		return ""
	}
	msg := authHeaderTokenPattern.ReplaceAllString(err.Error(), "[REDACTED]")
	var b strings.Builder
	b.Grow(min(len(msg), maxAutoresearchErrorLen))
	for _, r := range msg {
		switch {
		case r == '\r' || r == '\n' || r == '\t':
			b.WriteByte(' ')
		case r < 0x20 || r == 0x7f:
			continue
		default:
			b.WriteRune(r)
		}
		if b.Len() >= maxAutoresearchErrorLen {
			break
		}
	}
	out := strings.TrimSpace(b.String())
	if len(out) > maxAutoresearchErrorLen {
		out = out[:maxAutoresearchErrorLen]
	}
	return out
}

// BuildAutoresearchStatus constructs a durable AutoresearchStatus record from a pass outcome.
func BuildAutoresearchStatus(now time.Time, triggerSource string, res AutoresearchPassResult, passErr error, dryRun bool) AutoresearchStatus {
	ts := now.UTC()
	st := AutoresearchStatus{
		LastRunAt:       &ts,
		TriggerSource:   triggerSource,
		ExportedRecords: res.ExportedRecords,
		IterationsRun:   res.IterationsRun,
		BaselineScore:   res.BaselineScore,
		BestScore:       res.BestScore,
		ShadowDigest:    res.ShadowDigest,
		SkippedReason:   res.SkippedReason,
	}
	switch {
	case passErr != nil:
		st.Outcome = AutoresearchOutcomeFailed
		st.Error = SanitizeAutoresearchError(passErr)
	case dryRun:
		st.Outcome = AutoresearchOutcomeDryRun
	case res.Staged:
		st.Outcome = AutoresearchOutcomeStaged
	default:
		st.Outcome = AutoresearchOutcomeSkipped
	}
	return st
}

// BuildRunAutoresearchResponse builds the API response payload from a completed pass.
func BuildRunAutoresearchResponse(completedAt time.Time, status AutoresearchStatus, res AutoresearchPassResult, dryRun bool, latestRev int64) RunAutoresearchResponse {
	return RunAutoresearchResponse{
		DryRun:          dryRun,
		TriggerSource:   status.TriggerSource,
		Outcome:         status.Outcome,
		ExportedRecords: res.ExportedRecords,
		IterationsRun:   res.IterationsRun,
		KeptCount:       res.KeptCount,
		BaselineScore:   res.BaselineScore,
		BestScore:       res.BestScore,
		ScoreDelta:      res.BestScore - res.BaselineScore,
		Staged:          res.Staged,
		ShadowDigest:    res.ShadowDigest,
		CandidateDigest: res.CandidateDigest,
		SkippedReason:   res.SkippedReason,
		Error:           status.Error,
		CompletedAt:     completedAt,
		PolicyRevision:  latestRev,
	}
}
