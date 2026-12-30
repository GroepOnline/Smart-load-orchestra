package authstore

import (
	"fmt"
	"maps"
	"net"
	"strconv"
	"strings"
	"time"
)

func (f *fakeRevocationValkey) handleXRevRange(conn net.Conn, cmd []string) {
	f.mu.Lock()
	failErr := f.failRead
	f.xrevrangeCount++
	count := parseStreamCount(cmd, len(f.changes))
	var out []fakeStreamEntry
	if failErr == nil && len(f.changes) > 0 && count > 0 {
		for i := len(f.changes) - 1; i >= 0 && len(out) < count; i-- {
			out = append(out, f.changes[i])
		}
	}
	f.mu.Unlock()
	if failErr != nil {
		_, _ = conn.Write([]byte("-ERR " + failErr.Error() + "\r\n"))
		return
	}
	f.writeStreamEntries(conn, out)
}

func (f *fakeRevocationValkey) handleXRange(conn net.Conn, cmd []string) {
	f.mu.Lock()
	failErr := f.failRead
	f.xrangeCount++
	callNum := f.xrangeCount
	hook := f.onXRange
	f.mu.Unlock()

	if failErr == nil && hook != nil {
		failErr = hook(callNum)
	}

	f.mu.Lock()
	startID := "-"
	if len(cmd) >= 3 {
		startID = cmd[2]
	}
	count := parseStreamCount(cmd, len(f.changes))
	var out []fakeStreamEntry
	if failErr == nil && len(f.changes) > 0 && count > 0 {
		for _, entry := range f.changes {
			if startID == "-" || compareStreamID(entry.id, startID) >= 0 {
				out = append(out, entry)
				if len(out) >= count {
					break
				}
			}
		}
	}
	f.mu.Unlock()
	if failErr != nil {
		_, _ = conn.Write([]byte("-ERR " + failErr.Error() + "\r\n"))
		return
	}
	f.writeStreamEntries(conn, out)
}

func (f *fakeRevocationValkey) writeStreamEntries(conn net.Conn, entries []fakeStreamEntry) {
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(entries))
	for _, entry := range entries {
		b.WriteString("*2\r\n")
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(entry.id), entry.id)
		fmt.Fprintf(&b, "*%d\r\n", len(entry.fields))
		for _, field := range entry.fields {
			fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(field), field)
		}
	}
	resp := b.String()
	f.mu.Lock()
	f.bytesSent += int64(len(resp))
	f.mu.Unlock()
	_, _ = conn.Write([]byte(resp))
}

func (f *fakeRevocationValkey) appendChangeLocked(fields []string, maxLen int) {
	f.streamSeq++
	id := fmt.Sprintf("1700000000000-%d", f.streamSeq)
	f.changes = append(f.changes, fakeStreamEntry{id: id, fields: fields})
	if maxLen > 0 && len(f.changes) > maxLen {
		f.changes = append([]fakeStreamEntry(nil), f.changes[len(f.changes)-maxLen:]...)
	}
}

func parseStreamCount(cmd []string, defaultCount int) int {
	for i := 3; i+1 < len(cmd); i++ {
		if strings.EqualFold(cmd[i], "COUNT") {
			if n, err := strconv.Atoi(cmd[i+1]); err == nil && n >= 0 {
				return n
			}
		}
	}
	return defaultCount
}

func compareStreamID(a, b string) int {
	aMs, aSeq := splitStreamID(a)
	bMs, bSeq := splitStreamID(b)
	if aMs < bMs {
		return -1
	}
	if aMs > bMs {
		return 1
	}
	if aSeq < bSeq {
		return -1
	}
	if aSeq > bSeq {
		return 1
	}
	return 0
}

func splitStreamID(id string) (int64, int64) {
	parts := strings.SplitN(id, "-", 2)
	ms, _ := strconv.ParseInt(parts[0], 10, 64)
	var seq int64
	if len(parts) == 2 {
		seq, _ = strconv.ParseInt(parts[1], 10, 64)
	}
	return ms, seq
}

func cloneStringMap(src map[string]string) map[string]string {
	out := make(map[string]string, len(src))
	maps.Copy(out, src)
	return out
}

func diffEvicted(prevSubs, curSubs, prevJTIs, curJTIs map[string]string, now time.Time) (string, string) {
	for k, raw := range prevJTIs {
		if _, still := curJTIs[k]; !still {
			if ms, err := strconv.ParseInt(raw, 10, 64); err == nil && now.Before(time.UnixMilli(ms).UTC()) {
				return k, "jti"
			}
		}
	}
	for k, raw := range prevSubs {
		if _, still := curSubs[k]; !still {
			if entry, ok := parseSubjectEntry(raw); ok && now.Before(entry.ExpiresAt) {
				return k, "sub"
			}
		}
	}
	return "", ""
}

func intArg(args []any, idx, fallback int) int {
	if idx >= len(args) {
		return fallback
	}
	if v, ok := args[idx].(int); ok && v > 0 {
		return v
	}
	return fallback
}
