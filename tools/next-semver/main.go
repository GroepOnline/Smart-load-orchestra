package main

import (
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"regexp"
	"strconv"
	"strings"
	"unicode"
)

const prereleaseID = `(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)`

var (
	semverRe = regexp.MustCompile(
		`^v?(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)` +
			`(?:-(` + prereleaseID + `(?:\.` + prereleaseID + `)*))?` +
			`(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$`,
	)
	convRe           = regexp.MustCompile(`(?i)^([a-z][a-z0-9-]*)(?:\([^)]+\))?(!)?:\s+`)
	trailerRe        = regexp.MustCompile(`^(?:BREAKING[ -]CHANGE|[A-Za-z0-9-]+)(?::\s+\S|\s+#\S)`)
	breakingFooterRe = regexp.MustCompile(`^BREAKING[ -]CHANGE:\s+\S`)
)

func parseSemver(latestTag string) (int, int, int, string, error) {
	m := semverRe.FindStringSubmatch(strings.TrimSpace(latestTag))
	if m == nil {
		return 0, 0, 0, "", fmt.Errorf("invalid semver tag: %q", latestTag)
	}
	major, err := strconv.Atoi(m[1])
	if err != nil {
		return 0, 0, 0, "", fmt.Errorf("semver major component out of range in %q: %w", latestTag, err)
	}
	minor, err := strconv.Atoi(m[2])
	if err != nil {
		return 0, 0, 0, "", fmt.Errorf("semver minor component out of range in %q: %w", latestTag, err)
	}
	patch, err := strconv.Atoi(m[3])
	if err != nil {
		return 0, 0, 0, "", fmt.Errorf("semver patch component out of range in %q: %w", latestTag, err)
	}
	return major, minor, patch, m[4], nil
}

func splitParagraphs(message string) [][]string {
	normalized := strings.ReplaceAll(strings.ReplaceAll(message, "\r\n", "\n"), "\r", "\n")
	var paragraphs [][]string
	var current []string
	for _, line := range strings.Split(normalized, "\n") {
		if strings.TrimSpace(line) != "" {
			current = append(current, line)
		} else if len(current) > 0 {
			paragraphs = append(paragraphs, current)
			current = nil
		}
	}
	if len(current) > 0 {
		paragraphs = append(paragraphs, current)
	}
	return paragraphs
}

func startsWithSpace(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		return unicode.IsSpace(r)
	}
	return false
}

func isTrailerParagraph(paragraph []string) bool {
	if len(paragraph) == 0 || !trailerRe.MatchString(paragraph[0]) {
		return false
	}
	inBreaking := false
	for _, line := range paragraph {
		if inBreaking {
			continue
		}
		if breakingFooterRe.MatchString(line) {
			inBreaking = true
			continue
		}
		if startsWithSpace(line) || trailerRe.MatchString(line) {
			continue
		}
		return false
	}
	return true
}

func hasBreakingLine(lines []string) bool {
	for _, line := range lines {
		if breakingFooterRe.MatchString(line) {
			return true
		}
	}
	return false
}

func hasBreakingFooter(paragraphs [][]string) bool {
	for i := len(paragraphs) - 1; i >= 1; i-- {
		if !isTrailerParagraph(paragraphs[i]) {
			return false
		}
		if hasBreakingLine(paragraphs[i]) {
			return true
		}
	}
	if len(paragraphs[0]) > 1 {
		firstBody := paragraphs[0][1:]
		if isTrailerParagraph(firstBody) && hasBreakingLine(firstBody) {
			return true
		}
	}
	return false
}

func classifyMessage(message string) string {
	paragraphs := splitParagraphs(message)
	if len(paragraphs) == 0 {
		return "patch"
	}
	if hasBreakingFooter(paragraphs) {
		return "major"
	}
	subject := strings.TrimSpace(paragraphs[0][0])
	m := convRe.FindStringSubmatch(subject)
	if m == nil {
		return "patch"
	}
	ctype := strings.ToLower(m[1])
	bang := m[2]
	if bang != "" {
		return "major"
	}
	if ctype == "feat" {
		return "minor"
	}
	return "patch"
}

func determineBump(messages []string) string {
	bump := "patch"
	for _, msg := range messages {
		level := classifyMessage(msg)
		if level == "major" {
			return "major"
		}
		if level == "minor" {
			bump = "minor"
		}
	}
	return bump
}

func applyBump(major, minor, patch int, bump string) (int, int, int, error) {
	switch bump {
	case "major":
		if major == 0 {
			if minor == math.MaxInt {
				return 0, 0, 0, fmt.Errorf("semver minor component overflow")
			}
			return 0, minor + 1, 0, nil
		}
		if major == math.MaxInt {
			return 0, 0, 0, fmt.Errorf("semver major component overflow")
		}
		return major + 1, 0, 0, nil
	case "minor":
		if minor == math.MaxInt {
			return 0, 0, 0, fmt.Errorf("semver minor component overflow")
		}
		return major, minor + 1, 0, nil
	default:
		if patch == math.MaxInt {
			return 0, 0, 0, fmt.Errorf("semver patch component overflow")
		}
		return major, minor, patch + 1, nil
	}
}

func computeNext(latestTag string, messages []string, prereleaseOverride string) (string, error) {
	major, minor, patch, _, err := parseSemver(latestTag)
	if err != nil {
		return "", err
	}
	var cleaned []string
	for _, msg := range messages {
		if strings.TrimSpace(msg) != "" {
			cleaned = append(cleaned, msg)
		}
	}
	if len(cleaned) == 0 {
		return "", nil
	}
	bump := determineBump(cleaned)
	major, minor, patch, err = applyBump(major, minor, patch, bump)
	if err != nil {
		return "", err
	}
	suffix := ""
	if prereleaseOverride != "" {
		suffix = "-" + prereleaseOverride
	}
	return fmt.Sprintf("v%d.%d.%d%s", major, minor, patch, suffix), nil
}

func run(args []string, in io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("next-semver", flag.ContinueOnError)
	fs.SetOutput(stderr)
	latestTag := fs.String("latest-tag", "", "most recent reachable v* SemVer tag")
	prerelease := fs.String("prerelease", "", "optional explicit prerelease suffix override")
	fullMessages := fs.Bool("full-messages", false, "read NUL-separated full commit messages")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *latestTag == "" {
		_, _ = fmt.Fprintln(stderr, "next-semver: --latest-tag is required")
		return 2
	}
	raw, err := io.ReadAll(in)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "next-semver: %v\n", err)
		return 2
	}
	text := string(raw)
	var messages []string
	if *fullMessages {
		messages = strings.Split(text, "\x00")
	} else {
		messages = strings.Split(strings.ReplaceAll(text, "\r\n", "\n"), "\n")
	}
	nextTag, err := computeNext(*latestTag, messages, *prerelease)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "next-semver: %v\n", err)
		return 2
	}
	if nextTag != "" {
		_, _ = fmt.Fprintln(stdout, nextTag)
	}
	return 0
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}
