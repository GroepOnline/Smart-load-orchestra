package sync

import (
	"fmt"
	"io"
	"strconv"
	"strings"
)

// ReportConfig configures the always-run sync outcome reporter.
type ReportConfig struct {
	MetaOutcome      string
	MetaConclusion   string
	LinearOutcome    string
	LinearConclusion string
	LinearPosted     string
	LinearFailed     string
	NotionOutcome    string
	NotionConclusion string
	RunAttempt       string
	StepSummary      string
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

func formatLinearLine(cfg ReportConfig, rerun bool) string {
	if cfg.LinearConclusion == "skipped" || cfg.LinearConclusion == "" {
		reden := "geen 1GR-ids of geen LINEAR_API_KEY"
		if rerun {
			reden = "rerun: mutatie niet herhaald"
		}
		return fmt.Sprintf("- Linear: overgeslagen (%s)", reden)
	}
	posted := splitNonEmpty(cfg.LinearPosted)
	failed := splitNonEmpty(cfg.LinearFailed)
	linearStatus := formatStepStatus(cfg.LinearOutcome, cfg.LinearConclusion)
	if len(posted) > 0 && len(failed) > 0 && cfg.LinearOutcome != "cancelled" {
		linearStatus = "gedeeltelijk gelukt"
	}
	return fmt.Sprintf("- Linear: %s; geplaatst: %s; gefaald: %s", linearStatus, joinOrDash(posted), joinOrDash(failed))
}

func formatNotionLine(cfg ReportConfig, rerun bool) string {
	if cfg.NotionConclusion == "skipped" || cfg.NotionConclusion == "" {
		reden := "geen merge/push of geen NOTION_TOKEN"
		if rerun {
			reden = "rerun: mutatie niet herhaald"
		}
		return fmt.Sprintf("- Notion: overgeslagen (%s)", reden)
	}
	return fmt.Sprintf("- Notion: %s", formatStepStatus(cfg.NotionOutcome, cfg.NotionConclusion))
}

// RunReport writes the Dutch sync summary to GITHUB_STEP_SUMMARY and fails closed
// on reruns (run_attempt > 1) or any failed/cancelled step outcome.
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
		lines = append(lines, fmt.Sprintf("- Modus: handmatige rerun (run_attempt=%d); mutatiestappen bewust overgeslagen", attempt))
	}
	lines = append(lines, formatLinearLine(cfg, rerun), formatNotionLine(cfg, rerun))
	lines = append(lines,
		"",
		"Bij een time-out of fout is dit overzicht gedeeltelijk;",
		"per-issue Linear-resultaten bovenin zijn dan leidend.",
	)

	if rerun {
		lines = append(lines,
			"",
			fmt.Sprintf(
				"**Reconciliatie handmatig nodig:** dit is een rerun (run_attempt=%d); de niet-idempotente mutaties (Linear commentCreate, Notion changelog-append) zijn bewust overgeslagen. Een rerun herhaalt het event maar herstelt géén ontbrekende of gedeeltelijk geplaatste writes uit de oorspronkelijke run; controleer handmatig of de Linear-comments en de Notion-changelog consistent zijn.",
				attempt,
			),
		)
	}

	if err := appendLine(cfg.StepSummary, strings.Join(lines, "\n")); err != nil {
		_, _ = fmt.Fprintf(stderr, "sync-report: write summary: %v\n", err)
		return 1
	}

	if rerun {
		return 1
	}
	for _, outcome := range []string{cfg.MetaOutcome, cfg.LinearOutcome, cfg.NotionOutcome} {
		if outcome == "failure" || outcome == "cancelled" {
			return 1
		}
	}
	return 0
}
