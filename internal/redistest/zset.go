package redistest

import (
	"cmp"
	"path"
	"slices"
	"strconv"
	"strings"
)

func parseScoreBound(s string) (val float64, exclusive bool) {
	if strings.HasPrefix(s, "(") {
		return atof(s[1:]), true
	}
	return atof(s), false
}

func (f *Server) zcount(args []string) any {
	if len(args) != 4 {
		return ErrReply("ERR wrong number of arguments for 'zcount' command")
	}
	minVal, minExcl := parseScoreBound(args[2])
	maxVal, maxExcl := parseScoreBound(args[3])
	var count int64
	for _, s := range f.ZSets[args[1]] {
		fs := float64(s)
		if (minExcl && fs <= minVal) || (!minExcl && fs < minVal) {
			continue
		}
		if (maxExcl && fs >= maxVal) || (!maxExcl && fs > maxVal) {
			continue
		}
		count++
	}
	return count
}

func (f *Server) zrange(args []string) any {
	minVal, minExcl := parseScoreBound(args[2])
	maxVal, maxExcl := parseScoreBound(args[3])
	type pair struct {
		m string
		s int64
	}
	pairs := []pair{}
	for m, s := range f.ZSets[args[1]] {
		fs := float64(s)
		if (minExcl && fs <= minVal) || (!minExcl && fs < minVal) {
			continue
		}
		if (maxExcl && fs >= maxVal) || (!maxExcl && fs > maxVal) {
			continue
		}
		pairs = append(pairs, pair{m, s})
	}
	slices.SortFunc(pairs, func(a, b pair) int {
		return cmp.Or(cmp.Compare(a.s, b.s), cmp.Compare(a.m, b.m))
	})
	out := make([]any, 0, len(pairs))
	for _, p := range pairs {
		out = append(out, p.m)
	}
	return out
}

// zrangeByScore serves ZRANGE key start stop (BYSCORE|BYLEX) [REV] [LIMIT offset count] [WITHSCORES].
func (f *Server) zrangeByScore(args []string) any {
	if len(args) < 5 {
		return ErrReply("ERR fake: ZRANGE requires BYSCORE or BYLEX")
	}
	rev, withScores, rest := parseZRangeModifiers(args[5:])
	rangeArgs := []string{args[0], args[1], args[2], args[3]}
	if rev {
		rangeArgs[2], rangeArgs[3] = args[3], args[2]
	}
	out, rerr := f.evalZRangeMode(args[4], rangeArgs)
	if rerr != nil {
		return rerr
	}
	if rev {
		slices.Reverse(out)
	}
	out = applyZRangeLimit(out, rest)
	if withScores {
		return appendZRangeScores(out, f.ZSets[args[1]])
	}
	return out
}

func parseZRangeModifiers(rest []string) (rev, withScores bool, remaining []string) {
	if len(rest) > 0 && strings.EqualFold(rest[0], "REV") {
		rev = true
		rest = rest[1:]
	}
	if len(rest) > 0 && strings.EqualFold(rest[len(rest)-1], "WITHSCORES") {
		withScores = true
		rest = rest[:len(rest)-1]
	}
	return rev, withScores, rest
}

func (f *Server) evalZRangeMode(mode string, rangeArgs []string) ([]any, *ReplyError) {
	switch {
	case strings.EqualFold(mode, "BYSCORE"):
		return f.zrange(rangeArgs).([]any), nil
	case strings.EqualFold(mode, "BYLEX"):
		return f.zrangeLex(rangeArgs).([]any), nil
	default:
		return nil, ErrReply("ERR fake: only ZRANGE ... BYSCORE/BYLEX is supported")
	}
}

func applyZRangeLimit(out []any, rest []string) []any {
	if len(rest) == 3 && strings.EqualFold(rest[0], "LIMIT") {
		off, count := int(atoi(rest[1])), int(atoi(rest[2]))
		out = out[min(off, len(out)):]
		out = out[:min(count, len(out))]
	}
	return out
}

func appendZRangeScores(out []any, zs map[string]int64) []any {
	scored := make([]any, 0, len(out)*2)
	for _, item := range out {
		member, _ := item.(string)
		scored = append(scored, member, strconv.FormatInt(zs[member], 10))
	}
	return scored
}

func (f *Server) zrangeLex(args []string) any {
	minBound, maxBound := args[2], args[3]
	members := make([]string, 0, len(f.ZSets[args[1]]))
	for m := range f.ZSets[args[1]] {
		if lexMatch(m, minBound, maxBound) {
			members = append(members, m)
		}
	}
	slices.Sort(members)
	out := make([]any, 0, len(members))
	for _, m := range members {
		out = append(out, m)
	}
	if len(args) == 7 && strings.EqualFold(args[4], "LIMIT") {
		off, count := int(atoi(args[5])), int(atoi(args[6]))
		out = out[min(off, len(out)):]
		out = out[:min(count, len(out))]
	}
	return out
}

func lexMatch(m, minB, maxB string) bool {
	return lexMatchMin(m, minB) && lexMatchMax(m, maxB)
}

func lexMatchMin(m, minB string) bool {
	switch {
	case minB == "-":
		return true
	case strings.HasPrefix(minB, "["):
		return m >= minB[1:]
	case strings.HasPrefix(minB, "("):
		return m > minB[1:]
	default:
		return false
	}
}

func lexMatchMax(m, maxB string) bool {
	switch {
	case maxB == "+":
		return true
	case strings.HasPrefix(maxB, "["):
		return m <= maxB[1:]
	case strings.HasPrefix(maxB, "("):
		return m < maxB[1:]
	default:
		return false
	}
}

func (f *Server) zscan(args []string) any {
	cursor, pattern, count, rerr := parseZScanArgs(args)
	if rerr != nil {
		return rerr
	}
	var lastMember string
	hasLast := false
	if cursor != 0 {
		var ok bool
		lastMember, ok = f.zscanCursors[cursor]
		delete(f.zscanCursors, cursor)
		if !ok {
			return []any{"0", []any{}}
		}
		hasLast = true
	}
	zs := f.ZSets[args[1]]
	members, rerr := matchingZScanMembers(zs, pattern, lastMember, hasLast)
	if rerr != nil {
		return rerr
	}
	take := min(count, len(members))
	items := make([]any, 0, take*2)
	for _, m := range members[:take] {
		items = append(items, m, strconv.FormatInt(zs[m], 10))
	}
	if take < len(members) {
		f.nextZScanCursor++
		nextCursor := f.nextZScanCursor
		f.zscanCursors[nextCursor] = members[take-1]
		return []any{strconv.FormatUint(nextCursor, 10), items}
	}
	return []any{"0", items}
}

func parseZScanArgs(args []string) (cursor uint64, pattern string, count int, rerr *ReplyError) {
	if len(args) < 3 {
		return 0, "", 0, ErrReply("ERR wrong number of arguments for 'zscan' command")
	}
	var err error
	cursor, err = strconv.ParseUint(args[2], 10, 64)
	if err != nil {
		return 0, "", 0, ErrReply("ERR invalid cursor")
	}
	pattern = "*"
	count = 10
	for i := 3; i+1 < len(args); i += 2 {
		switch strings.ToUpper(args[i]) {
		case "MATCH":
			pattern = args[i+1]
		case "COUNT":
			parsed, parseErr := strconv.Atoi(args[i+1])
			if parseErr != nil {
				return 0, "", 0, ErrReply("ERR fake: invalid ZSCAN count")
			}
			count = parsed
		default:
			return 0, "", 0, ErrReply("ERR fake: unhandled ZSCAN option")
		}
	}
	if count < 1 {
		return 0, "", 0, ErrReply("ERR fake: invalid ZSCAN count")
	}
	return cursor, pattern, count, nil
}

func matchingZScanMembers(zs map[string]int64, pattern, lastMember string, hasLast bool) ([]string, *ReplyError) {
	members := make([]string, 0, len(zs))
	for m := range zs {
		if hasLast && m <= lastMember {
			continue
		}
		matched, err := path.Match(pattern, m)
		if err != nil {
			return nil, ErrReply("ERR fake: invalid ZSCAN pattern")
		}
		if matched {
			members = append(members, m)
		}
	}
	slices.Sort(members)
	return members, nil
}
