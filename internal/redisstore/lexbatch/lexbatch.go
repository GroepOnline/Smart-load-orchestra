package lexbatch

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// IndexKind selects which per-upstream reverse dependency index sorted set to scan.
type IndexKind uint8

const (
	IndexLineage IndexKind = iota + 1
	IndexDownstream
)

// ScanRequest specifies one ZRANGE BYLEX page scan against a same-slot reverse
// dependency index key for UpstreamJobID.
type ScanRequest struct {
	Kind          IndexKind
	UpstreamJobID string
	Cursor        string
	Limit         int
}

// Request specifies one ZRANGE BYLEX page scan against a same-slot sorted set key.
type Request struct {
	Key   string
	Start string
	Limit int
	Batch int64
}

// Page holds the positional members and continuation cursor returned for one Request.
type Page struct {
	Members    []string
	NextCursor string
}

// Prepare validates and resolves ScanRequests into low-level ZRANGE BYLEX Requests.
func Prepare(
	reqs []ScanRequest,
	resolveKey func(IndexKind, string) (string, error),
	checkCursor func(string) error,
	batchCount func(int) (int64, error),
	badInputErr error,
) ([]Request, error) {
	prepared := make([]Request, len(reqs))
	for i, req := range reqs {
		batch, err := batchCount(req.Limit)
		if err != nil {
			return nil, err
		}
		start := "-"
		if req.Cursor != "" {
			if err := checkCursor(req.Cursor); err != nil {
				return nil, fmt.Errorf("%w: %w", badInputErr, err)
			}
			start = "(" + req.Cursor
		}
		idxKey, err := resolveKey(req.Kind, req.UpstreamJobID)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", badInputErr, err)
		}
		prepared[i] = Request{Key: idxKey, Start: start, Limit: req.Limit, Batch: batch}
	}
	return prepared, nil
}

// BuildDependencyKeys validates upstreamJobIDs and appends downstream (and optionally
// lineage) reverse-index keys onto baseKeys. When rejectDuplicates is false,
// duplicate upstream IDs are skipped instead of returning an error.
func BuildDependencyKeys(
	baseKeys []string,
	jobID string,
	upstreamJobIDs []string,
	maxDeps int,
	rejectDuplicates bool,
	includeLineage bool,
	downKeyFn func(string) (string, error),
	lineageKeyFn func(string) (string, error),
	badInputErr error,
) ([]string, error) {
	if len(upstreamJobIDs) > maxDeps {
		return nil, fmt.Errorf("%w: too many upstream dependencies (%d)", badInputErr, len(upstreamJobIDs))
	}
	keys := append([]string(nil), baseKeys...)
	var lineageKeys []string
	if includeLineage {
		lineageKeys = make([]string, 0, len(upstreamJobIDs))
	}
	seen := make(map[string]struct{}, len(upstreamJobIDs))
	for _, upstreamID := range upstreamJobIDs {
		if upstreamID == "" || upstreamID == jobID {
			return nil, fmt.Errorf("%w: invalid upstream dependency %q", badInputErr, upstreamID)
		}
		if _, dup := seen[upstreamID]; dup {
			if rejectDuplicates {
				return nil, fmt.Errorf("%w: duplicate upstream dependency %q", badInputErr, upstreamID)
			}
			continue
		}
		seen[upstreamID] = struct{}{}
		downKey, err := downKeyFn(upstreamID)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", badInputErr, err)
		}
		keys = append(keys, downKey)
		if includeLineage {
			lineageKey, err := lineageKeyFn(upstreamID)
			if err != nil {
				return nil, fmt.Errorf("%w: %w", badInputErr, err)
			}
			lineageKeys = append(lineageKeys, lineageKey)
		}
	}
	return append(keys, lineageKeys...), nil
}

// Scan executes same-slot pipelined ZRANGE BYLEX scans across reqs in bounded
// chunks of chunkSize, returning positional member slices and continuation cursors.
func Scan(ctx context.Context, c redis.Cmdable, reqs []Request, chunkSize int) ([]Page, error) {
	if len(reqs) == 0 {
		return nil, nil
	}
	for _, req := range reqs {
		if req.Limit < 1 {
			return nil, fmt.Errorf("redisstore: scan secondary index %q: limit must be positive", req.Key)
		}
	}
	if chunkSize < 1 {
		chunkSize = len(reqs)
	}
	out := make([]Page, len(reqs))
	for start := 0; start < len(reqs); start += chunkSize {
		end := min(start+chunkSize, len(reqs))
		if err := scanChunk(ctx, c, reqs[start:end], out[start:end]); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func scanChunk(ctx context.Context, c redis.Cmdable, chunk []Request, dst []Page) error {
	pipe := c.Pipeline()
	cmds := make([]*redis.StringSliceCmd, len(chunk))
	for i, req := range chunk {
		cmds[i] = pipe.ZRangeArgs(ctx, redis.ZRangeArgs{
			Key:   req.Key,
			Start: req.Start,
			Stop:  "+",
			ByLex: true,
			Count: req.Batch,
		})
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return fmt.Errorf("redisstore: pipeline job dependency index scans: %w", err)
	}
	for i, req := range chunk {
		members, err := cmds[i].Result()
		if err != nil {
			return fmt.Errorf("redisstore: scan secondary index %q: %w", req.Key, err)
		}
		if len(members) > req.Limit {
			page := members[:req.Limit]
			dst[i] = Page{Members: page, NextCursor: page[len(page)-1]}
			continue
		}
		dst[i] = Page{Members: members}
	}
	return nil
}
