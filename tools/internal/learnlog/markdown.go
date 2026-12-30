package learnlog

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const (
	// FormatMarker identifies learn-log v1 files.
	FormatMarker = "<!-- format: learn-log v1 -->"
	// ActiveCap is the maximum number of active learnings before prune is required.
	ActiveCap = 15
)

var (
	weakEvidence = map[string]struct{}{
		"": {}, "none": {}, "n/a": {}, "na": {}, "todo": {}, "-": {}, "tbd": {},
	}
	entryRe = regexp.MustCompile(`^## \[(\d{4}-\d{2}-\d{2})\] (.+)$`)
	learnRe = regexp.MustCompile(`(?s)^- \[(\d{4}-\d{2}-\d{2})\] \((high|medium|low)\) (.+) — source: (.+)$`)
)

// ChangelogSkeleton returns the empty v1 CHANGELOG template for layer.
func ChangelogSkeleton(layer string) string {
	return fmt.Sprintf("# Changelog — %s\n\n%s\n", layer, FormatMarker)
}

// LearnedSkeleton returns the empty v1 LEARNED template for layer.
func LearnedSkeleton(layer string) string {
	return fmt.Sprintf(
		"# Learned — %s\n\n%s\n\n## Active\n\n## History\n\n<details><summary>superseded / pruned entries</summary>\n\n</details>\n",
		layer, FormatMarker,
	)
}

func loadOrInit(path, skeleton string) (string, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // internal tool reads workspace file path
	if err != nil {
		if os.IsNotExist(err) {
			return skeleton, nil
		}
		return "", err
	}
	return string(raw), nil
}

func isWeakEvidence(ev string) bool {
	trimmed := strings.TrimSpace(ev)
	if len(trimmed) < 6 {
		return true
	}
	_, weak := weakEvidence[strings.ToLower(trimmed)]
	return weak
}

// splitPrefixedBlocks splits text into blocks whenever a line begins with prefix.
func splitPrefixedBlocks(text, prefix string) []string {
	lines := strings.Split(text, "\n")
	blocks := make([]string, 0)
	var cur []string
	for _, line := range lines {
		if strings.HasPrefix(line, prefix) {
			if len(cur) > 0 {
				blocks = append(blocks, strings.Join(cur, "\n"))
			}
			cur = []string{line}
		} else if len(cur) > 0 {
			cur = append(cur, line)
		}
	}
	if len(cur) > 0 {
		blocks = append(blocks, strings.Join(cur, "\n"))
	}
	return blocks
}

// SplitLearned splits a LEARNED.md file into (pre, activeEntries, historyBody, historyEnd).
func SplitLearned(text string) (string, []string, string, string) {
	pre, rest, _ := strings.Cut(text, "## Active\n")
	active, hist, _ := strings.Cut(rest, "## History\n")
	hbody, hend, _ := strings.Cut(hist, "</details>")
	rawBlocks := splitPrefixedBlocks(active, "- [")
	entries := make([]string, 0, len(rawBlocks))
	for _, b := range rawBlocks {
		trimmed := strings.TrimRight(b, " \t\r\n")
		if strings.HasPrefix(strings.TrimSpace(trimmed), "- [") {
			entries = append(entries, trimmed)
		}
	}
	return pre, entries, hbody, hend
}

// LearnedFormatError validates the structural markers of LEARNED.md.
func LearnedFormatError(text string) string {
	for _, heading := range []string{"## Active", "## History"} {
		if strings.Count(text, heading+"\n") != 1 || !strings.Contains(text, "\n"+heading+"\n") {
			return "expected exactly one " + heading + " section"
		}
	}
	if !strings.Contains(text, FormatMarker) {
		return "missing learn-log v1 marker"
	}
	_, afterActive, _ := strings.Cut(text, "## Active\n")
	active, history, hasHist := strings.Cut(afterActive, "## History\n")
	if !hasHist || !strings.Contains(history, "</details>") {
		return "invalid history section"
	}
	trimmedActive := strings.TrimSpace(active)
	if trimmedActive != "" && !strings.HasPrefix(trimmedActive, "- [") {
		return "unrecognised notes in Active"
	}
	return ""
}

// RunAddChange appends a dated change entry with evidence to CHANGELOG.md.
func RunAddChange(layer, summary, why, evidence string, stdout, stderr io.Writer) int {
	if strings.TrimSpace(summary) == "" {
		_, _ = fmt.Fprintln(stderr, "cloud-agent-learn: --summary must not be empty")
		return 1
	}
	if strings.TrimSpace(why) == "" {
		_, _ = fmt.Fprintln(stderr, "cloud-agent-learn: --why must not be empty")
		return 1
	}
	ev := strings.TrimSpace(evidence)
	if isWeakEvidence(ev) {
		_, _ = fmt.Fprintln(stderr, "cloud-agent-learn: refused, --evidence must be concrete (command output, PR, SHA, transcript id)")
		return 1
	}
	if err := CheckSecrets(summary, why, ev); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	md, err := LayerMDDir(layer)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	err = WithLockedDir(md, func() error {
		p := filepath.Join(md, "CHANGELOG.md")
		text, lErr := loadOrInit(p, ChangelogSkeleton(layer))
		if lErr != nil {
			return lErr
		}
		entry := fmt.Sprintf("\n## [%s] %s\nWhy: %s\nEvidence: %s\n", todayISO(), strings.TrimSpace(summary), strings.TrimSpace(why), ev)
		if strings.Contains(text, entry) {
			_, _ = fmt.Fprintf(stdout, "change already recorded in %s\n", p)
			return nil
		}
		if head, tail, ok := strings.Cut(text, FormatMarker); ok {
			text = head + FormatMarker + entry + tail
		} else {
			text = ChangelogSkeleton(layer) + entry + text
		}
		if wErr := AtomicWrite(p, text); wErr != nil {
			return wErr
		}
		_, _ = fmt.Fprintf(stdout, "added change entry to %s\n", p)
		return nil
	})
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

// RunAddLearning prepends a dated learning entry to Active in LEARNED.md.
func RunAddLearning(layer, insight, confidence, source string, stdout, stderr io.Writer) int {
	if strings.TrimSpace(insight) == "" {
		_, _ = fmt.Fprintln(stderr, "cloud-agent-learn: --insight must not be empty")
		return 1
	}
	if confidence != "high" && confidence != "medium" && confidence != "low" {
		_, _ = fmt.Fprintf(stderr, "cloud-agent-learn: invalid --confidence %q (must be high, medium, or low)\n", confidence)
		return 1
	}
	src := strings.TrimSpace(source)
	if isWeakEvidence(src) {
		_, _ = fmt.Fprintln(stderr, "cloud-agent-learn: refused, --source must point at real evidence (transcript id, PR, incident, commit)")
		return 1
	}
	if err := CheckSecrets(insight, src); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	md, err := LayerMDDir(layer)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	err = WithLockedDir(md, func() error {
		p := filepath.Join(md, "LEARNED.md")
		text, lErr := loadOrInit(p, LearnedSkeleton(layer))
		if lErr != nil {
			return lErr
		}
		if ferr := LearnedFormatError(text); ferr != "" {
			return fmt.Errorf("cloud-agent-learn: refusing to rewrite %s: %s", filepath.Base(p), ferr)
		}
		entry := fmt.Sprintf("- [%s] (%s) %s — source: %s\n", todayISO(), confidence, strings.TrimSpace(insight), src)
		if strings.Contains(text, "\n"+entry) {
			_, _ = fmt.Fprintf(stdout, "learning already recorded in %s\n", p)
			return nil
		}
		head, tail, _ := strings.Cut(text, "## Active\n")
		rest := strings.TrimLeft(tail, "\n")
		spacer := ""
		if !strings.HasPrefix(rest, "- [") {
			spacer = "\n"
		}
		if wErr := AtomicWrite(p, head+"## Active\n\n"+entry+spacer+rest); wErr != nil {
			return wErr
		}
		_, _ = fmt.Fprintf(stdout, "added learning to %s\n", p)
		return nil
	})
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

// RunPrune moves [superseded] and overflow learnings from Active into History.
func RunPrune(layer string, stdout, stderr io.Writer) int {
	md, err := LayerMDDir(layer)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	err = WithLockedDir(md, func() error {
		p := filepath.Join(md, "LEARNED.md")
		raw, rErr := os.ReadFile(p) //nolint:gosec // internal tool reads workspace file path
		if rErr != nil {
			if os.IsNotExist(rErr) {
				_, _ = fmt.Fprintf(stdout, "nothing to prune, %s does not exist\n", p)
				return nil
			}
			return rErr
		}
		text := string(raw)
		if ferr := LearnedFormatError(text); ferr != "" {
			return fmt.Errorf("cloud-agent-learn: refusing to rewrite %s: %s", filepath.Base(p), ferr)
		}
		pre, entries, hbody, hend := SplitLearned(text)
		keep := make([]string, 0, len(entries))
		moved := make([]string, 0)
		for _, e := range entries {
			if strings.Contains(e, "[superseded]") {
				moved = append(moved, e)
			} else {
				keep = append(keep, e)
			}
		}
		if len(keep) > ActiveCap {
			moved = append(moved, keep[ActiveCap:]...)
			keep = keep[:ActiveCap]
		}
		var b strings.Builder
		b.WriteString(pre)
		b.WriteString("## Active\n\n")
		for _, e := range keep {
			b.WriteString(e)
			b.WriteByte('\n')
		}
		b.WriteString("\n## History\n")
		b.WriteString(strings.TrimRight(hbody, " \t\r\n"))
		b.WriteByte('\n')
		for _, e := range moved {
			b.WriteString(e)
			b.WriteByte('\n')
		}
		b.WriteString("\n</details>")
		b.WriteString(hend)
		if wErr := AtomicWrite(p, b.String()); wErr != nil {
			return wErr
		}
		noun := "entries"
		if len(moved) == 1 {
			noun = "entry"
		}
		_, _ = fmt.Fprintf(stdout, "pruned %s: %d %s moved to History, %d active\n", p, len(moved), noun, len(keep))
		return nil
	})
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

// LintLayer checks CHANGELOG.md and LEARNED.md for secrets, grammar, and caps.
func LintLayer(layer string) ([]string, error) {
	md, err := LayerMDDir(layer)
	if err != nil {
		return nil, err
	}
	errs := make([]string, 0)
	if raw, rErr := os.ReadFile(filepath.Join(md, "CHANGELOG.md")); rErr == nil { //nolint:gosec // internal tool reads workspace file path
		errs = append(errs, lintChangelog(layer, string(raw))...)
	}
	if raw, rErr := os.ReadFile(filepath.Join(md, "LEARNED.md")); rErr == nil { //nolint:gosec // internal tool reads workspace file path
		errs = append(errs, lintLearned(layer, string(raw))...)
	}
	return errs, nil
}

func lintChangelog(layer, text string) []string {
	errs := make([]string, 0)
	if len(ScanSecrets(text)) > 0 {
		errs = append(errs, layer+" CHANGELOG.md: secret-like content (details omitted)")
	}
	for _, block := range splitPrefixedBlocks(text, "## [") {
		trimmed := strings.TrimSpace(block)
		lines := strings.Split(trimmed, "\n")
		m := entryRe.FindStringSubmatch(lines[0])
		if m == nil {
			errs = append(errs, layer+" CHANGELOG.md: malformed entry header (details omitted)")
			continue
		}
		if len(lines) < 3 || !strings.HasPrefix(lines[1], "Why: ") || !strings.HasPrefix(lines[2], "Evidence: ") {
			errs = append(errs, fmt.Sprintf("%s CHANGELOG.md: entry [%s] missing Why:/Evidence: lines", layer, m[1]))
			continue
		}
		ev := strings.TrimPrefix(lines[2], "Evidence: ")
		if isWeakEvidence(ev) {
			errs = append(errs, fmt.Sprintf("%s CHANGELOG.md: entry [%s] has weak evidence", layer, m[1]))
		}
	}
	return errs
}

func lintLearned(layer, text string) []string {
	errs := make([]string, 0)
	if len(ScanSecrets(text)) > 0 {
		errs = append(errs, layer+" LEARNED.md: secret-like content (details omitted)")
	}
	if ferr := LearnedFormatError(text); ferr != "" {
		errs = append(errs, layer+" LEARNED.md: "+ferr)
	}
	_, entries, _, _ := SplitLearned(text)
	if len(entries) > ActiveCap {
		errs = append(errs, fmt.Sprintf("%s LEARNED.md: %d active entries exceed the cap of %d — run prune", layer, len(entries), ActiveCap))
	}
	for _, e := range entries {
		parts := strings.Split(e, "\n")
		for i := range parts {
			parts[i] = strings.TrimSpace(parts[i])
		}
		if !learnRe.MatchString(strings.Join(parts, " ")) {
			errs = append(errs, layer+" LEARNED.md: malformed active entry (details omitted)")
		}
		if strings.Contains(e, "[superseded]") {
			errs = append(errs, layer+" LEARNED.md: [superseded] entry still in Active — run prune")
		}
	}
	return errs
}

// RunLint runs LintLayer on one or all layers (exit 0 clean, exit 2 lint failures).
func RunLint(layer string, stdout, stderr io.Writer) int {
	layers := resolveLayers(layer)
	allErrs := make([]string, 0)
	for _, l := range layers {
		errs, err := LintLayer(l)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, err)
			return 1
		}
		allErrs = append(allErrs, errs...)
	}
	if len(allErrs) > 0 {
		for _, e := range allErrs {
			_, _ = fmt.Fprintf(stdout, "LINT %s\n", e)
		}
		return 2
	}
	_, _ = fmt.Fprintf(stdout, "lint %s: clean\n", strings.Join(layers, ","))
	return 0
}
