// Package semvertool computes SemVer tags from Conventional Commits and compares stable releases.
package semvertool

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	"golang.org/x/mod/semver"
)

const prereleaseID = `(?:0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)`

var (
	semverRe = regexp.MustCompile(
		`^v?(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)` +
			`(?:-(` + prereleaseID + `(?:\.` + prereleaseID + `)*))?` +
			`(?:\+([0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*))?$`,
	)
	stableRe = regexp.MustCompile(
		`^v?(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)` +
			`(?:\+[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$`,
	)
	convRe           = regexp.MustCompile(`(?i)^([a-z][a-z0-9-]*)(?:\([^)]+\))?(!)?:\s+`)
	trailerRe        = regexp.MustCompile(`^(?:BREAKING[ -]CHANGE|[A-Za-z0-9-]+)(?::\s+\S|\s+#\S)`)
	breakingFooterRe = regexp.MustCompile(`^BREAKING[ -]CHANGE:\s+\S`)
)

// InvalidSemVerError is returned when a baseline Git tag is not valid SemVer 2.0.
type InvalidSemVerError struct {
	Tag string
}

func (e *InvalidSemVerError) Error() string {
	return fmt.Sprintf("invalid semver tag: %q", e.Tag)
}

type versionTuple struct {
	major int
	minor int
	patch int
}

type stableVersion struct {
	major string
	minor string
	patch string
}

func compareDecimal(a, b string) int {
	if len(a) != len(b) {
		if len(a) > len(b) {
			return 1
		}
		return -1
	}
	return strings.Compare(a, b)
}

func (v stableVersion) greaterThan(other stableVersion) bool {
	if cmp := compareDecimal(v.major, other.major); cmp != 0 {
		return cmp > 0
	}
	if cmp := compareDecimal(v.minor, other.minor); cmp != 0 {
		return cmp > 0
	}
	return compareDecimal(v.patch, other.patch) > 0
}

func parseSemVer(latestTag string) (versionTuple, string, error) {
	trimmed := strings.TrimSpace(latestTag)
	match := semverRe.FindStringSubmatch(trimmed)
	if match == nil {
		return versionTuple{}, "", &InvalidSemVerError{Tag: latestTag}
	}
	canonical := trimmed
	if !strings.HasPrefix(canonical, "v") {
		canonical = "v" + canonical
	}
	if !semver.IsValid(canonical) {
		return versionTuple{}, "", &InvalidSemVerError{Tag: latestTag}
	}
	major, err := strconv.Atoi(match[1])
	if err != nil {
		return versionTuple{}, "", &InvalidSemVerError{Tag: latestTag}
	}
	minor, err := strconv.Atoi(match[2])
	if err != nil {
		return versionTuple{}, "", &InvalidSemVerError{Tag: latestTag}
	}
	patch, err := strconv.Atoi(match[3])
	if err != nil {
		return versionTuple{}, "", &InvalidSemVerError{Tag: latestTag}
	}
	return versionTuple{major: major, minor: minor, patch: patch}, match[4], nil
}

func splitParagraphs(message string) [][]string {
	normalized := strings.ReplaceAll(message, "\r\n", "\n")
	normalized = strings.ReplaceAll(normalized, "\r", "\n")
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
	firstBody := paragraphs[0][1:]
	if len(firstBody) > 0 && isTrailerParagraph(firstBody) {
		return hasBreakingLine(firstBody)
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
	conv := convRe.FindStringSubmatch(subject)
	if conv == nil {
		return "patch"
	}
	ctype := strings.ToLower(conv[1])
	bang := conv[2]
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
		switch classifyMessage(msg) {
		case "major":
			return "major"
		case "minor":
			bump = "minor"
		}
	}
	return bump
}

func applyBump(v versionTuple, bump string) versionTuple {
	switch bump {
	case "major":
		if v.major == 0 {
			return versionTuple{major: 0, minor: v.minor + 1, patch: 0}
		}
		return versionTuple{major: v.major + 1, minor: 0, patch: 0}
	case "minor":
		return versionTuple{major: v.major, minor: v.minor + 1, patch: 0}
	default:
		return versionTuple{major: v.major, minor: v.minor, patch: v.patch + 1}
	}
}

// ComputeNext computes the next SemVer tag from a baseline tag and commit messages.
// Returns an empty string if no non-empty commit messages are provided.
func ComputeNext(latestTag string, messages []string, prereleaseOverride string) (string, error) {
	base, _, err := parseSemVer(latestTag)
	if err != nil {
		return "", err
	}
	cleaned := make([]string, 0, len(messages))
	for _, msg := range messages {
		if strings.TrimSpace(msg) != "" {
			cleaned = append(cleaned, msg)
		}
	}
	if len(cleaned) == 0 {
		return "", nil
	}
	next := applyBump(base, determineBump(cleaned))
	suffix := ""
	if prereleaseOverride != "" {
		suffix = "-" + prereleaseOverride
	}
	return fmt.Sprintf("v%d.%d.%d%s", next.major, next.minor, next.patch, suffix), nil
}

func parseStableTuple(raw string) (stableVersion, bool) {
	m := stableRe.FindStringSubmatch(strings.TrimSpace(raw))
	if m == nil {
		return stableVersion{}, false
	}
	return stableVersion{major: m[1], minor: m[2], patch: m[3]}, true
}

// IsHighestStable returns true if version is a stable SemVer (no prerelease)
// and is >= every stable SemVer tag in tags.
func IsHighestStable(version string, tags []string) bool {
	cur, ok := parseStableTuple(version)
	if !ok {
		return false
	}
	highest := cur
	for _, tag := range tags {
		if candidate, ok := parseStableTuple(tag); ok && candidate.greaterThan(highest) {
			highest = candidate
		}
	}
	return cur == highest
}
