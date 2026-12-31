package nodeapi

import "strings"

func (f *fakeServer) execExtraLocked(args []string) any {
	if strings.EqualFold(args[0], "ZCOUNT") {
		if len(args) != 4 {
			return errReply("ERR wrong number of arguments for 'zcount' command")
		}
		return f.zcount(args)
	}
	return errReply("ERR unknown command '" + args[0] + "'")
}

func (f *fakeServer) zcount(args []string) int64 {
	minVal, minExcl := parseScoreBound(args[2])
	maxVal, maxExcl := parseScoreBound(args[3])
	var count int64
	for _, s := range f.zsets[args[1]] {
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
