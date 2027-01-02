package relay

import (
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// destinationIndex is an immutable inverted index built once per destination
// cache refresh so per-message routing avoids O(destinations * patterns) scans
// and per-message wildcard string allocations.
type destinationIndex struct {
	wildcardAll      []int
	byPattern        map[string][]int
	bySourceWildcard map[string][]int
}

func buildDestinationIndex(destinations []domain.WebhookDestination) destinationIndex {
	if len(destinations) == 0 {
		return destinationIndex{}
	}
	idx := destinationIndex{
		byPattern: make(map[string][]int, len(destinations)),
	}
	for i := range destinations {
		patterns := destinations[i].EventTypes
		if slices.Contains(patterns, "*") {
			idx.wildcardAll = append(idx.wildcardAll, i)
			continue
		}
		for _, pattern := range patterns {
			idx.byPattern[pattern] = appendUniqueSorted(idx.byPattern[pattern], i)
			if len(pattern) > 2 && strings.HasSuffix(pattern, ".*") {
				prefix := pattern[:len(pattern)-2]
				if idx.bySourceWildcard == nil {
					idx.bySourceWildcard = make(map[string][]int)
				}
				idx.bySourceWildcard[prefix] = appendUniqueSorted(idx.bySourceWildcard[prefix], i)
			}
		}
	}
	return idx
}

func appendUniqueSorted(dst []int, v int) []int {
	if n := len(dst); n > 0 && dst[n-1] == v {
		return dst
	}
	return append(dst, v)
}

// matchIndicesParts returns matching destination indices in ascending original
// slice order without duplicates. When exactly one bucket matches, it returns
// that immutable index slice directly with zero allocations. Callers must not
// mutate the returned slice.
func (idx *destinationIndex) matchIndicesParts(buf []int, eventType, rawType string) []int {
	canonicalType := strings.TrimSpace(eventType)
	source := ""
	if prefix, _, ok := strings.Cut(canonicalType, "."); ok {
		source = strings.TrimSpace(prefix)
	}
	rawType = strings.TrimSpace(rawType)

	var buckets [4][]int
	n := 0
	if len(idx.wildcardAll) > 0 {
		buckets[n] = idx.wildcardAll
		n++
	}
	if canonicalType != "" {
		if b := idx.byPattern[canonicalType]; len(b) > 0 {
			buckets[n] = b
			n++
		}
	}
	if rawType != "" && rawType != canonicalType {
		if b := idx.byPattern[rawType]; len(b) > 0 {
			buckets[n] = b
			n++
		}
	}
	if source != "" && len(idx.bySourceWildcard) > 0 {
		if b := idx.bySourceWildcard[source]; len(b) > 0 {
			buckets[n] = b
			n++
		}
	}

	switch n {
	case 0:
		return nil
	case 1:
		return buckets[0]
	case 2:
		return mergeTwoSortedUnique(buf[:0], buckets[0], buckets[1])
	default:
		return mergeKSortedUnique(buf[:0], buckets[:n])
	}
}

func mergeTwoSortedUnique(dst, a, b []int) []int {
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		va, vb := a[i], b[j]
		switch {
		case va < vb:
			dst = append(dst, va)
			i++
		case vb < va:
			dst = append(dst, vb)
			j++
		default:
			dst = append(dst, va)
			i++
			j++
		}
	}
	if i < len(a) {
		dst = append(dst, a[i:]...)
	}
	if j < len(b) {
		dst = append(dst, b[j:]...)
	}
	return dst
}

func mergeKSortedUnique(dst []int, buckets [][]int) []int {
	var pos [4]int
	for {
		minVal := -1
		for k, b := range buckets {
			if pos[k] < len(b) {
				v := b[pos[k]]
				if minVal == -1 || v < minVal {
					minVal = v
				}
			}
		}
		if minVal == -1 {
			return dst
		}
		dst = append(dst, minVal)
		for k, b := range buckets {
			if pos[k] < len(b) && b[pos[k]] == minVal {
				pos[k]++
			}
		}
	}
}
