package workflow

import (
	"path"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

const maxGlobIntersectionPatterns = 32

func hasGlobMeta(s string) bool {
	return strings.ContainsAny(s, "*?[")
}

// intersectWorkflowArtifactPatterns computes glob patterns representing the
// exact overlap between uploadPath and downloadPattern so that a named
// download-artifact step never widens past the named upload's declared paths.
// If the intersection is empty or cannot be represented without widening, it
// returns (nil, false).
func intersectWorkflowArtifactPatterns(uploadPath, downloadPattern string) ([]string, bool) {
	if uploadPath == downloadPattern {
		return []string{uploadPath}, true
	}
	if !hasGlobMeta(uploadPath) {
		if matchWorkflowArtifactPattern(downloadPattern, uploadPath) {
			return []string{uploadPath}, true
		}
		return nil, false
	}
	if !hasGlobMeta(downloadPattern) {
		if matchWorkflowArtifactPattern(uploadPath, downloadPattern) {
			return []string{downloadPattern}, true
		}
		return nil, false
	}
	if uploadPath == "**" {
		return []string{downloadPattern}, true
	}
	if downloadPattern == "**" {
		return []string{uploadPath}, true
	}
	raw, ok := intersectGlobPathSegments(strings.Split(uploadPath, "/"), strings.Split(downloadPattern, "/"))
	if !ok || len(raw) == 0 {
		return nil, false
	}
	out := make([]string, 0, len(raw))
	seen := make(map[string]bool, len(raw))
	for _, p := range raw {
		if domain.ValidateArtifactPathPattern(p) != nil {
			return nil, false
		}
		if !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	return out, len(out) > 0
}

type globPathMemoKey struct{ i, j int }

type globPathMemoVal struct {
	paths []string
	ok    bool
}

type globPathIntersector struct {
	segsA []string
	segsB []string
	memo  map[globPathMemoKey]globPathMemoVal
}

func intersectGlobPathSegments(segsA, segsB []string) ([]string, bool) {
	g := &globPathIntersector{
		segsA: segsA,
		segsB: segsB,
		memo:  make(map[globPathMemoKey]globPathMemoVal),
	}
	return g.solve(0, 0)
}

func (g *globPathIntersector) solve(i, j int) ([]string, bool) {
	key := globPathMemoKey{i: i, j: j}
	if v, exists := g.memo[key]; exists {
		return v.paths, v.ok
	}
	paths, ok := g.solveUncached(i, j)
	g.memo[key] = globPathMemoVal{paths: paths, ok: ok}
	return paths, ok
}

func (g *globPathIntersector) solveUncached(i, j int) ([]string, bool) {
	if i == len(g.segsA) && j == len(g.segsB) {
		return []string{""}, true
	}
	if i == len(g.segsA) {
		if g.segsB[j] == "**" {
			return g.solve(i, j+1)
		}
		return nil, false
	}
	if j == len(g.segsB) {
		if g.segsA[i] == "**" {
			return g.solve(i+1, j)
		}
		return nil, false
	}
	switch {
	case g.segsA[i] == "**" && g.segsB[j] == "**":
		return g.solveBothDoublestar(i, j)
	case g.segsA[i] == "**":
		return g.solveSingleDoublestar(i+1, j, i, j+1, g.segsB[j])
	case g.segsB[j] == "**":
		return g.solveSingleDoublestar(i, j+1, i+1, j, g.segsA[i])
	default:
		return g.solveConcretePair(i, j)
	}
}

func (g *globPathIntersector) solveBothDoublestar(i, j int) ([]string, bool) {
	var acc globPathAccumulator
	if s, ok := g.solve(i+1, j); ok && !acc.addAll("", s) {
		return nil, false
	}
	if s, ok := g.solve(i, j+1); ok && !acc.addAll("", s) {
		return nil, false
	}
	if s, ok := g.solve(i+1, j+1); ok && !acc.addAll("**", s) {
		return nil, false
	}
	return acc.paths, len(acc.paths) > 0
}

func (g *globPathIntersector) solveSingleDoublestar(skipI, skipJ, takeI, takeJ int, takenSeg string) ([]string, bool) {
	var acc globPathAccumulator
	if s, ok := g.solve(skipI, skipJ); ok && !acc.addAll("", s) {
		return nil, false
	}
	if s, ok := g.solve(takeI, takeJ); ok && !acc.addAll(takenSeg, s) {
		return nil, false
	}
	return acc.paths, len(acc.paths) > 0
}

func (g *globPathIntersector) solveConcretePair(i, j int) ([]string, bool) {
	segOverlaps, ok := intersectGlobSingleSegment(g.segsA[i], g.segsB[j])
	if !ok {
		return nil, false
	}
	suffixes, ok := g.solve(i+1, j+1)
	if !ok {
		return nil, false
	}
	var acc globPathAccumulator
	for _, seg := range segOverlaps {
		if !acc.addAll(seg, suffixes) {
			return nil, false
		}
	}
	return acc.paths, len(acc.paths) > 0
}

type globPathAccumulator struct {
	paths []string
	seen  map[string]bool
}

func (a *globPathAccumulator) addAll(prefix string, suffixes []string) bool {
	if a.seen == nil {
		a.seen = make(map[string]bool)
	}
	for _, suf := range suffixes {
		joined := joinGlobSegments(prefix, suf)
		if a.seen[joined] {
			continue
		}
		if len(a.paths) >= maxGlobIntersectionPatterns {
			return false
		}
		a.seen[joined] = true
		a.paths = append(a.paths, joined)
	}
	return true
}

func joinGlobSegments(prefix, suffix string) string {
	switch {
	case prefix == "":
		return suffix
	case suffix == "":
		return prefix
	case prefix == "**" && (suffix == "**" || strings.HasPrefix(suffix, "**/")):
		return suffix
	default:
		return prefix + "/" + suffix
	}
}

func intersectGlobSingleSegment(a, b string) ([]string, bool) {
	if a == b || b == "*" {
		return []string{a}, true
	}
	if a == "*" {
		return []string{b}, true
	}
	if !hasGlobMeta(a) {
		ok, err := path.Match(b, a)
		return []string{a}, err == nil && ok
	}
	if !hasGlobMeta(b) {
		ok, err := path.Match(a, b)
		return []string{b}, err == nil && ok
	}
	return intersectTokenizedGlobSegments(a, b)
}

func intersectTokenizedGlobSegments(a, b string) ([]string, bool) {
	atomsA, okA := tokenizeGlobSegment(a)
	atomsB, okB := tokenizeGlobSegment(b)
	if !okA || !okB {
		return nil, false
	}
	starsA := starIndices(atomsA)
	starsB := starIndices(atomsB)
	switch {
	case len(starsA) == 0 && len(starsB) == 0:
		seg, ok := intersectFixedAtoms(atomsA, atomsB)
		return []string{seg}, ok
	case len(starsA) == 0 && len(starsB) == 1:
		seg, ok := intersectFixedWithSingleStar(atomsA, atomsB, starsB[0])
		return []string{seg}, ok
	case len(starsA) == 1 && len(starsB) == 0:
		seg, ok := intersectFixedWithSingleStar(atomsB, atomsA, starsA[0])
		return []string{seg}, ok
	case len(starsA) == 1 && len(starsB) == 1:
		return intersectTwoSingleStarSegments(atomsA, starsA[0], atomsB, starsB[0])
	default:
		return nil, false
	}
}

func starIndices(atoms []string) []int {
	var idx []int
	for i, a := range atoms {
		if a == "*" {
			idx = append(idx, i)
		}
	}
	return idx
}

func intersectFixedAtoms(a, b []string) (string, bool) {
	if len(a) != len(b) {
		return "", false
	}
	var sb strings.Builder
	for i := range a {
		inter, ok := intersectGlobAtoms(a[i], b[i])
		if !ok {
			return "", false
		}
		sb.WriteString(inter)
	}
	return sb.String(), true
}

func intersectFixedWithSingleStar(fixed, starred []string, starPos int) (string, bool) {
	pre := starred[:starPos]
	suf := starred[starPos+1:]
	if len(fixed) < len(pre)+len(suf) {
		return "", false
	}
	var sb strings.Builder
	for i := range pre {
		inter, ok := intersectGlobAtoms(fixed[i], pre[i])
		if !ok {
			return "", false
		}
		sb.WriteString(inter)
	}
	for i := len(pre); i < len(fixed)-len(suf); i++ {
		sb.WriteString(fixed[i])
	}
	sufOffset := len(fixed) - len(suf)
	for i := range suf {
		inter, ok := intersectGlobAtoms(fixed[sufOffset+i], suf[i])
		if !ok {
			return "", false
		}
		sb.WriteString(inter)
	}
	return sb.String(), true
}

func intersectTwoSingleStarSegments(atomsA []string, starA int, atomsB []string, starB int) ([]string, bool) {
	preA, sufA := atomsA[:starA], atomsA[starA+1:]
	preB, sufB := atomsB[:starB], atomsB[starB+1:]

	pre, ok := intersectAtomPrefixes(preA, preB)
	if !ok {
		return nil, false
	}
	suf, ok := intersectAtomSuffixes(sufA, sufB)
	if !ok {
		return nil, false
	}

	minLen := max(len(preA)+len(sufA), len(preB)+len(sufB))
	var out []string
	seen := make(map[string]bool)
	add := func(s string) {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}

	maxOv := min(len(pre), len(suf))
	for ov := 1; ov <= maxOv; ov++ {
		if len(pre)+len(suf)-ov < minLen {
			continue
		}
		mid, ok := intersectFixedAtoms(pre[len(pre)-ov:], suf[:ov])
		if !ok {
			continue
		}
		add(strings.Join(pre[:len(pre)-ov], "") + mid + strings.Join(suf[ov:], ""))
	}
	add(strings.Join(pre, "") + "*" + strings.Join(suf, ""))
	return out, len(out) > 0
}

func intersectAtomPrefixes(a, b []string) ([]string, bool) {
	common := min(len(a), len(b))
	out := make([]string, 0, max(len(a), len(b)))
	for i := range common {
		inter, ok := intersectGlobAtoms(a[i], b[i])
		if !ok {
			return nil, false
		}
		out = append(out, inter)
	}
	if len(a) > common {
		out = append(out, a[common:]...)
	} else if len(b) > common {
		out = append(out, b[common:]...)
	}
	return out, true
}

func intersectAtomSuffixes(a, b []string) ([]string, bool) {
	common := min(len(a), len(b))
	tail := make([]string, common)
	for i := range common {
		inter, ok := intersectGlobAtoms(a[len(a)-common+i], b[len(b)-common+i])
		if !ok {
			return nil, false
		}
		tail[i] = inter
	}
	var head []string
	if len(a) > common {
		head = a[:len(a)-common]
	} else if len(b) > common {
		head = b[:len(b)-common]
	}
	out := make([]string, 0, len(head)+len(tail))
	out = append(out, head...)
	out = append(out, tail...)
	return out, true
}

func matchWorkflowArtifactPattern(pattern, candidate string) bool {
	if pattern == candidate {
		return true
	}
	if !strings.Contains(pattern, "**") {
		ok, err := path.Match(pattern, candidate)
		return err == nil && ok
	}
	return matchWorkflowDoublestarSegments(strings.Split(pattern, "/"), strings.Split(candidate, "/"))
}

func matchWorkflowDoublestarSegments(patSegs, candSegs []string) bool {
	pLen, cLen := len(patSegs), len(candSegs)
	dp := make([]bool, cLen+1)
	next := make([]bool, cLen+1)
	dp[cLen] = true
	for i := pLen - 1; i >= 0; i-- {
		clear(next)
		if patSegs[i] == "**" {
			next[cLen] = dp[cLen]
			for j := cLen - 1; j >= 0; j-- {
				next[j] = dp[j] || next[j+1]
			}
		} else {
			for j := cLen - 1; j >= 0; j-- {
				if dp[j+1] {
					ok, err := path.Match(patSegs[i], candSegs[j])
					if err == nil && ok {
						next[j] = true
					}
				}
			}
		}
		dp, next = next, dp
	}
	return dp[0]
}
