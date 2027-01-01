package dagwalk

import (
	"context"
	"fmt"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// BuildRequests builds initial frontier scan requests for each upstream ID across kinds.
func BuildRequests(frontier []string, limit int, kinds ...redisstore.JobDependencyIndexKind) []redisstore.JobDependencyScanRequest {
	reqs := make([]redisstore.JobDependencyScanRequest, 0, len(frontier)*len(kinds))
	for _, upID := range frontier {
		for _, kind := range kinds {
			reqs = append(reqs, redisstore.JobDependencyScanRequest{
				Kind:          kind,
				UpstreamJobID: upID,
				Limit:         limit,
			})
		}
	}
	return reqs
}

// SortedMapKeys returns the keys of m in sorted ascending order.
func SortedMapKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// JobDependsOnAny reports whether job declares a depends_on edge on any ID in upstreamIDs.
func JobDependsOnAny(job domain.Job, upstreamIDs []string) bool {
	for _, dep := range job.DependsOn {
		if slices.Contains(upstreamIDs, dep.JobID) {
			return true
		}
	}
	return false
}

// BatchListFunc executes a pipelined dependency-index batch scan.
type BatchListFunc func(ctx context.Context, reqs []redisstore.JobDependencyScanRequest) ([]redisstore.JobDependencyScanPage, error)

// ConsumeFunc processes one batch of returned pages and returns any continuation
// requests for unfinished keys, whether scanning stopped early, or an error.
type ConsumeFunc func(reqs []redisstore.JobDependencyScanRequest, pages []redisstore.JobDependencyScanPage) (nextActive []redisstore.JobDependencyScanRequest, stop bool, err error)

// ScanFrontier pipelines dependency-index page scans across active frontier
// requests while enforcing maxPages total pages scanned. It returns hitPageCap
// when scanning could not complete within maxPages.
func ScanFrontier(
	ctx context.Context,
	active []redisstore.JobDependencyScanRequest,
	maxPages int,
	pagesUsed *int,
	listBatch BatchListFunc,
	consume ConsumeFunc,
) (bool, error) {
	for len(active) > 0 {
		remaining := maxPages - *pagesUsed
		if remaining <= 0 {
			return true, nil
		}
		reqs := active[:min(len(active), remaining)]
		*pagesUsed += len(reqs)
		pages, err := listBatch(ctx, reqs)
		if err != nil {
			return false, err
		}
		if len(pages) != len(reqs) {
			return false, fmt.Errorf("control: unexpected dependency index batch count %d for %d requests", len(pages), len(reqs))
		}
		nextActive, stop, err := consume(reqs, pages)
		if err != nil {
			return false, err
		}
		if stop {
			return false, nil
		}
		if (len(nextActive) > 0 || len(reqs) < len(active)) && *pagesUsed >= maxPages {
			return true, nil
		}
		active = nextActive
	}
	return false, nil
}
