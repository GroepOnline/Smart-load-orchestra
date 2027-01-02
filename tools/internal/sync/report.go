package sync

import (
	"fmt"
	"io"
	"strconv"
	"strings"
)

// ReportConfig configures the always-run sync outcome reporter.
type ReportConfig struct {
	MetaOutcome        string
	MetaConclusion     string
	LinearOutcome      string
	LinearConclusion   string
	LinearPosted       string
	LinearSkipped      string
	LinearTransitioned string
	LinearFailed       string
	NotionOutcome      string
	NotionConclusion   string
	NotionSkipped      string
	RunAttempt         string
	StepSummary        string
}

func formatStepStatus(outcome, conclusion string) string {
	if conclusion == "skipped" || conclusion == "" {
		return "overgeslagen"
	}
	if outcome == "cancelled" {
		return "geannuleerd"
	}
	switch outcome {
	case "", "success":
		return "gelukt"
	case "failure":
		return "gefaald"
	default:
		return outcome
	}
}

func splitNonEmpty(csv string) []string {
	parts := strings.Split(csv, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func joinOrDash(items []string) string {
	if len(items) == 0 {
		return "—"
	}
	return strings.Join(items, ", ")
}

func formatLinearLine(cfg ReportConfig) string {
	if cfg.LinearConclusion == "skipped" || cfg.LinearConclusion == "" {
		return "- Linear: overgeslagen (geen 1GR-ids of geen LINEAR_API_KEY)"
	}
	posted := splitNonEmpty(cfg.LinearPosted)
	skipped := splitNonEmpty(cfg.LinearSkipped)
	transitioned := splitNonEmpty(cfg.LinearTransitioned)
	failed := splitNonEmpty(cfg.LinearFailed)
	linearStatus := formatStepStatus(cfg.LinearOutcome, cfg.LinearConclusion)
	if (len(posted) > 0 || len(skipped) > 0 || len(transitioned) > 0) && len(failed) > 0 && cfg.LinearOutcome != "cancelled" {
		linearStatus = "gedeeltelijk gelukt"
	}
	parts := []string{
		fmt.Sprintf("geplaatst: %s", joinOrDash(posted)),
		fmt.Sprintf("gefaald: %s", joinOrDash(failed)),
	}
	if len(skipped) > 0 {
		parts = append(parts, fmt.Sprintf("idempotent overgeslagen: %s", joinOrDash(skipped)))
	}
	if len(transitioned) > 0 {
		parts = append(parts, fmt.Sprintf("status bijgewerkt: %s", joinOrDash(transitioned)))
	}
	return fmt.Sprintf("- Linear: %s; %s", linearStatus, strings.Join(parts, "; "))
}

func formatNotionLine(cfg ReportConfig) string {
	if cfg.NotionConclusion == "skipped" || cfg.NotionConclusion == "" {
		return "- Notion: overgeslagen (geen merge/push of geen NOTION_TOKEN)"
	}
	status := formatStepStatus(cfg.NotionOutcome, cfg.NotionConclusion)
	if cfg.NotionSkipped == "1" || cfg.NotionSkipped == "true" {
		return fmt.Sprintf("- Notion: %s (idempotent overgeslagen)", status)
	}
	return fmt.Sprintf("- Notion: %s", status)
}

// RunReport writes the Dutch sync summary to GITHUB_STEP_SUMMARY and fails only
// when an active sync step fails or is cancelled.
func RunReport(cfg ReportConfig, stderr io.Writer) int {
	attempt := 1
	if n, err := strconv.Atoi(cfg.RunAttempt); err == nil {
		attempt = n
	}
	rerun := attempt > 1

	lines := []string{
		"### Sync-resultaat",
		"",
		fmt.Sprintf("- Meta: %s", formatStepStatus(cfg.MetaOutcome, cfg.MetaConclusion)),
	}
	if rerun {
		lines = append(lines, fmt.Sprintf("- Modus: idempotente rerun (run_attempt=%d)", attempt))
	}
	lines = append(lines, formatLinearLine(cfg), formatNotionLine(cfg))
	lines = append(lines,
		"",
		"Bij een time-out of fout is dit overzicht gedeeltelijk;",
		"per-issue Linear-resultaten bovenin zijn dan leidend.",
	)

	if err := appendLine(cfg.StepSummary, strings.Join(lines, "\n")); err != nil {
		_, _ = fmt.Fprintf(stderr, "sync-report: write summary: %v\n", err)
		return 1
	}

	for _, outcome := range []string{cfg.MetaOutcome, cfg.LinearOutcome, cfg.NotionOutcome} {
		if outcome == "failure" || outcome == "cancelled" {
			return 1
		}
	}
	return 0
}
