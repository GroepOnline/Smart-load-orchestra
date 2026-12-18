package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const (
	formatMarker = "<!-- format: learn-log v1 -->"
	activeCap    = 15
)

var (
	entryHeaderRE = regexp.MustCompile(`^## \[(\d{4}-\d{2}-\d{2})\] (.+)$`)
	learnEntryRE  = regexp.MustCompile(`(?s)^- \[(\d{4}-\d{2}-\d{2})\] \((high|medium|low)\) (.+) — source: (.+)$`)
)

func todayDate() string {
	return time.Now().Format("2006-01-02")
}

func changelogSkeleton(layer string) string {
	return fmt.Sprintf("# Changelog — %s\n\n%s\n", layer, formatMarker)
}

func learnedSkeleton(layer string) string {
	return fmt.Sprintf("# Learned — %s\n\n%s\n\n## Active\n\n## History\n\n<details><summary>superseded / pruned entries</summary>\n\n</details>\n", layer, formatMarker)
}

func loadOrInit(path, skeleton string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return skeleton, nil
		}
		return "", err
	}
	return string(raw), nil
}

func splitLearned(text string) (string, []string, string, string) {
	pre, rest, _ := strings.Cut(text, "## Active\n")
	active, hist, _ := strings.Cut(rest, "## History\n")
	hbody, hend, _ := strings.Cut(hist, "</details>")
	entries := splitBulletEntries(active)
	return pre, entries, hbody, hend
}

func splitBulletEntries(active string) []string {
	var entries []string
	var cur []string
	for _, line := range strings.Split(active, "\n") {
		if strings.HasPrefix(line, "- [") {
			if len(cur) > 0 {
				entries = append(entries, strings.TrimRight(strings.Join(cur, "\n"), " \t\r\n"))
			}
			cur = []string{line}
		} else if len(cur) > 0 {
			cur = append(cur, line)
		}
	}
	if len(cur) > 0 {
		entries = append(entries, strings.TrimRight(strings.Join(cur, "\n"), " \t\r\n"))
	}
	return entries
}

func learnedFormatError(text string) string {
	for _, heading := range []string{"## Active", "## History"} {
		if strings.Count(text, heading+"\n") != 1 || !strings.Contains(text, "\n"+heading+"\n") {
			return fmt.Sprintf("expected exactly one %s section", heading)
		}
	}
	if !strings.Contains(text, formatMarker) {
		return "missing learn-log v1 marker"
	}
	_, afterActive, _ := strings.Cut(text, "## Active\n")
	active, history, found := strings.Cut(afterActive, "## History\n")
	if !found || !strings.Contains(history, "</details>") {
		return "invalid history section"
	}
	trimmed := strings.TrimSpace(active)
	if trimmed != "" && !strings.HasPrefix(trimmed, "- [") {
		return "unrecognised notes in Active"
	}
	return ""
}

func cmdInit(layer string, stdout, stderr io.Writer) int {
	md, err := layerMDDir(layer)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	tracked := ""
	if layer == "org" {
		tracked = trackedOrgDir()
	}
	files := []struct {
		name string
		skel string
	}{
		{"CHANGELOG.md", changelogSkeleton(layer)},
		{"LEARNED.md", learnedSkeleton(layer)},
	}
	for _, f := range files {
		p := filepath.Join(md, f.name)
		if !isFile(p) {
			content := f.skel
			if tracked != "" {
				if src, err := os.ReadFile(filepath.Join(tracked, f.name)); err == nil {
					content = string(src)
				}
			}
			if err := atomicWrite(p, content); err != nil {
				_, _ = fmt.Fprintf(stderr, "cloud-agent-learn: %v\n", err)
				return 1
			}
		}
	}
	op, _ := opsPath(layer)
	_ = os.MkdirAll(filepath.Dir(op), 0o755)
	_, _ = fmt.Fprintf(stdout, "init %s: md=%s ops=%s\n", layer, md, op)
	return 0
}

func cmdPaths(asJSON bool, stdout io.Writer) int {
	layers := make(map[string]map[string]string, len(validLayers))
	for _, l := range validLayers {
		md, _ := layerMDDir(l)
		op, _ := opsPath(l)
		layers[l] = map[string]string{
			"md":            md,
			"changelog":     filepath.Join(md, "CHANGELOG.md"),
			"learned":       filepath.Join(md, "LEARNED.md"),
			"operationsLog": op,
		}
	}
	payload := map[string]any{
		"repoRoot":    repoRoot(),
		"runtimeRoot": runtimeRoot(),
		"trackedOrg":  trackedOrgDir(),
		"layers":      layers,
	}
	if asJSON {
		b, _ := json.MarshalIndent(payload, "", "  ")
		_, _ = fmt.Fprintln(stdout, string(b))
		return 0
	}
	tracked := trackedOrgDir()
	if tracked == "" {
		tracked = "(none)"
	}
	_, _ = fmt.Fprintf(stdout, "repoRoot=%s\nruntimeRoot=%s\ntrackedOrg=%s\n", repoRoot(), runtimeRoot(), tracked)
	for _, l := range validLayers {
		_, _ = fmt.Fprintf(stdout, "%s: md=%s ops=%s\n", l, layers[l]["md"], layers[l]["operationsLog"])
	}
	return 0
}

func cmdAddChange(layer, summary, why, evidence string, stdout, stderr io.Writer) int {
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
	if err := checkSecrets(summary, why, ev); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	md, err := layerMDDir(layer)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	p := filepath.Join(md, "CHANGELOG.md")
	text, err := loadOrInit(p, changelogSkeleton(layer))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cloud-agent-learn: %v\n", err)
		return 1
	}
	entry := fmt.Sprintf("\n## [%s] %s\nWhy: %s\nEvidence: %s\n", todayDate(), strings.TrimSpace(summary), strings.TrimSpace(why), ev)
	if strings.Contains(text, entry) {
		_, _ = fmt.Fprintf(stdout, "change already recorded in %s\n", p)
		return 0
	}
	if head, tail, ok := strings.Cut(text, formatMarker); ok {
		text = head + formatMarker + entry + tail
	} else {
		text = changelogSkeleton(layer) + entry + text
	}
	if err := atomicWrite(p, text); err != nil {
		_, _ = fmt.Fprintf(stderr, "cloud-agent-learn: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "added change entry to %s\n", p)
	return 0
}

func cmdAddLearning(layer, insight, confidence, source string, stdout, stderr io.Writer) int {
	if strings.TrimSpace(insight) == "" {
		_, _ = fmt.Fprintln(stderr, "cloud-agent-learn: --insight must not be empty")
		return 1
	}
	src := strings.TrimSpace(source)
	if isWeakEvidence(src) {
		_, _ = fmt.Fprintln(stderr, "cloud-agent-learn: refused, --source must point at real evidence (transcript id, PR, incident, commit)")
		return 1
	}
	if err := checkSecrets(insight, src); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	md, err := layerMDDir(layer)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	p := filepath.Join(md, "LEARNED.md")
	text, err := loadOrInit(p, learnedSkeleton(layer))
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "cloud-agent-learn: %v\n", err)
		return 1
	}
	if msg := learnedFormatError(text); msg != "" {
		_, _ = fmt.Fprintf(stderr, "cloud-agent-learn: refusing to rewrite %s: %s\n", filepath.Base(p), msg)
		return 1
	}
	entry := fmt.Sprintf("- [%s] (%s) %s — source: %s\n", todayDate(), confidence, strings.TrimSpace(insight), src)
	if strings.Contains(text, "\n"+entry) {
		_, _ = fmt.Fprintf(stdout, "learning already recorded in %s\n", p)
		return 0
	}
	head, tail, _ := strings.Cut(text, "## Active\n")
	rest := strings.TrimLeft(tail, "\n")
	spacer := ""
	if !strings.HasPrefix(rest, "- [") {
		spacer = "\n"
	}
	if err := atomicWrite(p, fmt.Sprintf("%s## Active\n\n%s%s%s", head, entry, spacer, rest)); err != nil {
		_, _ = fmt.Fprintf(stderr, "cloud-agent-learn: %v\n", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "added learning to %s\n", p)
	return 0
}

func cmdPrune(layer string, stdout, stderr io.Writer) int {
	md, err := layerMDDir(layer)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	p := filepath.Join(md, "LEARNED.md")
	raw, err := os.ReadFile(p)
	if err != nil {
		if os.IsNotExist(err) {
			_, _ = fmt.Fprintf(stdout, "nothing to prune, %s does not exist\n", p)
			return 0
		}
		_, _ = fmt.Fprintf(stderr, "cloud-agent-learn: %v\n", err)
		return 1
	}
	text := string(raw)
	if msg := learnedFormatError(text); msg != "" {
		_, _ = fmt.Fprintf(stderr, "cloud-agent-learn: refusing to rewrite %s: %s\n", filepath.Base(p), msg)
		return 1
	}
	pre, entries, hbody, hend := splitLearned(text)
	var keep, moved []string
	for _, e := range entries {
		if strings.Contains(e, "[superseded]") {
			moved = append(moved, e)
		} else {
			keep = append(keep, e)
		}
	}
	if len(keep) > activeCap {
		moved = append(moved, keep[activeCap:]...)
		keep = keep[:activeCap]
	}
	var kb, mb strings.Builder
	for _, e := range keep {
		kb.WriteString(e + "\n")
	}
	for _, e := range moved {
		mb.WriteString(e + "\n")
	}
	hlines := strings.TrimRight(hbody, " \t\r\n") + "\n" + mb.String()
	out := pre + "## Active\n\n" + kb.String() + "\n## History\n" + hlines + "\n</details>" + hend
	if err := atomicWrite(p, out); err != nil {
		_, _ = fmt.Fprintf(stderr, "cloud-agent-learn: %v\n", err)
		return 1
	}
	word := "entries"
	if len(moved) == 1 {
		word = "entry"
	}
	_, _ = fmt.Fprintf(stdout, "pruned %s: %d %s moved to History, %d active\n", p, len(moved), word, len(keep))
	return 0
}

func lintChangelog(layer, text string) []string {
	var errs []string
	if len(scanSecrets(text)) > 0 {
		errs = append(errs, fmt.Sprintf("%s CHANGELOG.md: secret-like content (details omitted)", layer))
	}
	var blocks [][]string
	var cur []string
	for _, line := range strings.Split(text, "\n") {
		if strings.HasPrefix(line, "## [") {
			if len(cur) > 0 {
				blocks = append(blocks, cur)
			}
			cur = []string{line}
		} else if len(cur) > 0 {
			cur = append(cur, line)
		}
	}
	if len(cur) > 0 {
		blocks = append(blocks, cur)
	}
	for _, lines := range blocks {
		m := entryHeaderRE.FindStringSubmatch(strings.TrimSpace(lines[0]))
		if m == nil {
			errs = append(errs, fmt.Sprintf("%s CHANGELOG.md: malformed entry header (details omitted)", layer))
			continue
		}
		if len(lines) < 3 || !strings.HasPrefix(lines[1], "Why: ") || !strings.HasPrefix(lines[2], "Evidence: ") {
			errs = append(errs, fmt.Sprintf("%s CHANGELOG.md: entry [%s] missing Why:/Evidence: lines", layer, m[1]))
			continue
		}
		ev := strings.TrimSpace(strings.TrimPrefix(lines[2], "Evidence: "))
		if isWeakEvidence(ev) {
			errs = append(errs, fmt.Sprintf("%s CHANGELOG.md: entry [%s] has weak evidence", layer, m[1]))
		}
	}
	return errs
}

func lintLearned(layer, text string) []string {
	var errs []string
	if len(scanSecrets(text)) > 0 {
		errs = append(errs, fmt.Sprintf("%s LEARNED.md: secret-like content (details omitted)", layer))
	}
	if msg := learnedFormatError(text); msg != "" {
		errs = append(errs, fmt.Sprintf("%s LEARNED.md: %s", layer, msg))
	}
	_, entries, _, _ := splitLearned(text)
	if len(entries) > activeCap {
		errs = append(errs, fmt.Sprintf("%s LEARNED.md: %d active entries exceed the cap of %d — run prune", layer, len(entries), activeCap))
	}
	for _, e := range entries {
		var parts []string
		for _, l := range strings.Split(e, "\n") {
			parts = append(parts, strings.TrimSpace(l))
		}
		if !learnEntryRE.MatchString(strings.Join(parts, " ")) {
			errs = append(errs, fmt.Sprintf("%s LEARNED.md: malformed active entry (details omitted)", layer))
		}
		if strings.Contains(e, "[superseded]") {
			errs = append(errs, fmt.Sprintf("%s LEARNED.md: [superseded] entry still in Active — run prune", layer))
		}
	}
	return errs
}

func lintLayer(layer string) []string {
	md, err := layerMDDir(layer)
	if err != nil {
		return []string{err.Error()}
	}
	var errs []string
	if raw, err := os.ReadFile(filepath.Join(md, "CHANGELOG.md")); err == nil {
		errs = append(errs, lintChangelog(layer, string(raw))...)
	} else if !os.IsNotExist(err) {
		errs = append(errs, fmt.Sprintf("%s CHANGELOG.md: cannot read: %v", layer, err))
	}
	if raw, err := os.ReadFile(filepath.Join(md, "LEARNED.md")); err == nil {
		errs = append(errs, lintLearned(layer, string(raw))...)
	} else if !os.IsNotExist(err) {
		errs = append(errs, fmt.Sprintf("%s LEARNED.md: cannot read: %v", layer, err))
	}
	return errs
}

func cmdLint(layerArg string, stdout io.Writer) int {
	layers := validLayers
	if layerArg != "all" {
		layers = []string{layerArg}
	}
	var errs []string
	for _, l := range layers {
		errs = append(errs, lintLayer(l)...)
	}
	if len(errs) > 0 {
		for _, e := range errs {
			_, _ = fmt.Fprintf(stdout, "LINT %s\n", e)
		}
		return 2
	}
	_, _ = fmt.Fprintf(stdout, "lint %s: clean\n", strings.Join(layers, ","))
	return 0
}
