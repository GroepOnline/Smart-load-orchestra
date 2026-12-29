package redisstore

import (
	"bufio"
	"cmp"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// fakeServer is an in-process RESP2 endpoint. Its script engine mirrors the
// embedded Lua branch-for-branch; the tripwire test in lua_lint_test.go pins
// every script SHA to a mirror so drift fails loudly.
type fakeServer struct {
	t    *testing.T
	ln   net.Listener
	addr string

	mu      sync.Mutex
	db      map[string]map[string]string
	pttl    map[string]int64
	zsets   map[string]map[string]int64
	streams map[string][]map[string]string
	scripts map[string]scriptImpl
	loads   map[string]int
	// test knobs
	commandError  func(args []string) *replyError
	failWaitAOF   bool
	waitAOF       func(numLocal, numReplicas int, timeout int64) []int64
	dropLoads     bool
	onCommand     func(args []string)
	onConnCommand func(connID int, args []string)
	dropOnCommand func(args []string) bool
	nextConnID    int
}

type scriptImpl func(f *fakeServer, keys, args []string) (any, *replyError)

type replyError struct{ msg string }

func (e *replyError) Error() string { return e.msg }

func errReply(msg string) *replyError { return &replyError{msg: msg} }

func newFakeServer(t *testing.T) *fakeServer {
	t.Helper()
	return newFakeServerTB(t)
}

func newFakeServerTB(tb testing.TB) *fakeServer {
	tb.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	f := &fakeServer{
		ln:      ln,
		addr:    ln.Addr().String(),
		db:      map[string]map[string]string{},
		pttl:    map[string]int64{},
		zsets:   map[string]map[string]int64{},
		streams: map[string][]map[string]string{},
		scripts: map[string]scriptImpl{},
		loads:   map[string]int{},
	}
	if t, ok := tb.(*testing.T); ok {
		f.t = t
	}
	for _, s := range Scripts {
		f.scripts[s.SHA] = scriptImpls[s.Name]
	}
	go f.serve()
	tb.Cleanup(func() { _ = f.ln.Close() })
	return f
}

func (f *fakeServer) serve() {
	for {
		conn, err := f.ln.Accept()
		if err != nil {
			return
		}
		go f.handle(conn)
	}
}

func (f *fakeServer) handle(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	f.mu.Lock()
	f.nextConnID++
	connID := f.nextConnID
	f.mu.Unlock()
	r := bufio.NewReader(conn)
	for {
		args, err := readCommand(r)
		if err != nil {
			return
		}
		reply, drop := f.execConn(connID, args)
		if drop {
			return
		}
		if err := writeReply(conn, reply); err != nil {
			return
		}
	}
}

func readCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("fake: inline command %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		head, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		head = strings.TrimRight(head, "\r\n")
		if !strings.HasPrefix(head, "$") {
			return nil, fmt.Errorf("fake: expected bulk head %q", head)
		}
		size, err := strconv.Atoi(head[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:size]))
	}
	return args, nil
}

func writeReply(w io.Writer, v any) error {
	var b strings.Builder
	encode(&b, v)
	_, err := io.WriteString(w, b.String())
	return err
}

func encode(b *strings.Builder, v any) {
	switch v := v.(type) {
	case nil:
		b.WriteString("$-1\r\n")
	case simpleString:
		b.WriteString("+" + string(v) + "\r\n")
	case *replyError:
		b.WriteString("-" + v.msg + "\r\n")
	case int:
		fmt.Fprintf(b, ":%d\r\n", v)
	case int64:
		fmt.Fprintf(b, ":%d\r\n", v)
	case bool:
		if v {
			b.WriteString(":1\r\n")
		} else {
			b.WriteString(":0\r\n")
		}
	case string:
		fmt.Fprintf(b, "$%d\r\n%s\r\n", len(v), v)
	case []any:
		fmt.Fprintf(b, "*%d\r\n", len(v))
		for _, item := range v {
			encode(b, item)
		}
	default:
		b.WriteString("-ERR fake: cannot encode " + fmt.Sprintf("%T", v) + "\r\n")
	}
}

type simpleString string

const okReply = simpleString("OK")

func (f *fakeServer) hash(key string) map[string]string {
	h, ok := f.db[key]
	if !ok {
		h = map[string]string{}
		f.db[key] = h
	}
	return h
}

func (f *fakeServer) zset(key string) map[string]int64 {
	z, ok := f.zsets[key]
	if !ok {
		z = map[string]int64{}
		f.zsets[key] = z
	}
	return z
}

func atoi(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

func atof(s string) float64 {
	n, _ := strconv.ParseFloat(s, 64)
	return n
}

func (f *fakeServer) execConn(connID int, args []string) (any, bool) {
	if len(args) == 0 {
		return errReply("ERR empty command"), false
	}
	name := strings.ToUpper(args[0])
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.onCommand != nil {
		f.onCommand(args)
	}
	if f.onConnCommand != nil {
		f.onConnCommand(connID, args)
	}
	if f.dropOnCommand != nil && f.dropOnCommand(args) {
		return nil, true
	}
	if f.commandError != nil {
		if err := f.commandError(args); err != nil {
			return err, false
		}
	}
	return f.execLocked(name, args), false
}

func (f *fakeServer) execLocked(name string, args []string) any {
	switch name {
	case "HELLO":
		return errReply("ERR unsupported command 'HELLO'")
	case "PING":
		return simpleString("PONG")
	case "CLIENT", "SELECT", "AUTH", "RESET", "ASKING":
		return okReply
	case "COMMAND":
		return []any{}
	case "INFO":
		return "# Server\r\nredis_version:9.1.2\r\nmode:standalone\r\nrole:master\r\n"
	case "ECHO":
		if len(args) != 2 {
			return errReply("ERR wrong number of arguments")
		}
		return args[1]
	case "SET":
		f.hash(args[1])["__str__"] = args[2]
		return okReply
	case "GET":
		if v, ok := f.db[args[1]]["__str__"]; ok {
			return v
		}
		return nil
	case "EXISTS":
		n := int64(0)
		for _, k := range args[1:] {
			if _, ok := f.db[k]; ok {
				n++
				continue
			}
			if _, ok := f.zsets[k]; ok {
				n++
			}
		}
		return n
	case "PEXPIRE":
		if _, ok := f.db[args[1]]; ok {
			return int64(1)
		}
		if _, ok := f.zsets[args[1]]; ok {
			return int64(1)
		}
		return int64(0)
	case "DEL":
		n := 0
		for _, k := range args[1:] {
			if _, ok := f.db[k]; ok {
				delete(f.db, k)
				delete(f.pttl, k)
				n++
			}
			if _, ok := f.zsets[k]; ok {
				delete(f.zsets, k)
				delete(f.pttl, k)
				n++
			}
		}
		return int64(n)
	case "FLUSHDB", "FLUSHALL":
		f.db = map[string]map[string]string{}
		f.pttl = map[string]int64{}
		f.zsets = map[string]map[string]int64{}
		f.streams = map[string][]map[string]string{}
		return okReply
	case "HSET":
		if len(args) < 4 || len(args)%2 != 0 {
			return errReply("ERR wrong number of arguments")
		}
		h := f.hash(args[1])
		n := int64(0)
		for i := 2; i+1 < len(args)+1 && i < len(args); i += 2 {
			if _, exists := h[args[i]]; !exists {
				n++
			}
			h[args[i]] = args[i+1]
		}
		return n
	case "HGET":
		if v, ok := f.db[args[1]][args[2]]; ok {
			return v
		}
		return nil
	case "HMGET":
		out := make([]any, 0, len(args)-2)
		for _, field := range args[2:] {
			if v, ok := f.db[args[1]][field]; ok {
				out = append(out, v)
			} else {
				out = append(out, nil)
			}
		}
		return out
	case "HGETALL":
		out := []any{}
		for k, v := range f.db[args[1]] {
			out = append(out, k, v)
		}
		return out
	case "HDEL":
		n := int64(0)
		for _, field := range args[2:] {
			if _, ok := f.db[args[1]][field]; ok {
				delete(f.db[args[1]], field)
				n++
			}
		}
		return n
	case "HINCRBY":
		h := f.hash(args[1])
		n := atoi(h[args[2]]) + atoi(args[3])
		h[args[2]] = strconv.FormatInt(n, 10)
		return n
	case "ZADD":
		z := f.zset(args[1])
		n := int64(0)
		for i := 2; i+1 < len(args); i += 2 {
			if _, ok := z[args[i+1]]; !ok {
				n++
			}
			z[args[i+1]] = atoi(args[i])
		}
		return n
	case "ZREM":
		z := f.zsets[args[1]]
		n := int64(0)
		for _, m := range args[2:] {
			if _, ok := z[m]; ok {
				delete(z, m)
				n++
			}
		}
		return n
	case "ZCARD":
		return int64(len(f.zsets[args[1]]))
	case "ZSCORE":
		if v, ok := f.zsets[args[1]][args[2]]; ok {
			return strconv.FormatInt(v, 10)
		}
		return nil
	case "ZRANGEBYSCORE":
		return f.zrange(args)
	case "ZRANGEBYLEX":
		return f.zrangeLex(args)
	case "ZRANGE":
		return f.zrangeByScore(args)
	case "SCRIPT":
		return f.script(args[1:])
	case "EVALSHA", "EVAL":
		return f.eval(args)
	case "WAITAOF":
		numLocal, _ := strconv.Atoi(args[1])
		numReplicas, _ := strconv.Atoi(args[2])
		timeout := atoi(args[3])
		if f.failWaitAOF {
			return errReply("ERR WAITAOF failed by test")
		}
		if f.waitAOF != nil {
			out := f.waitAOF(numLocal, numReplicas, timeout)
			return []any{out[0], out[1]}
		}
		return []any{int64(numLocal), int64(numReplicas)}
	case "CLUSTER":
		if len(args) > 1 && strings.EqualFold(args[1], "KEYSLOT") {
			return int64(Slot(args[2]))
		}
		return errReply("ERR fake: unhandled CLUSTER subcommand")
	case "SCAN":
		if len(args) < 2 {
			return errReply("ERR wrong number of arguments")
		}
		cursor := atoi(args[1])
		pattern := "*"
		count := int64(10)
		for i := 2; i+1 < len(args); i += 2 {
			switch strings.ToUpper(args[i]) {
			case "MATCH":
				pattern = args[i+1]
			case "COUNT":
				count = atoi(args[i+1])
			default:
				return errReply("ERR fake: unhandled SCAN option")
			}
		}
		if cursor < 0 || count < 1 {
			return errReply("ERR fake: invalid SCAN cursor or count")
		}
		all := map[string]struct{}{}
		for key := range f.db {
			all[key] = struct{}{}
		}
		for key := range f.zsets {
			all[key] = struct{}{}
		}
		keys := make([]string, 0, len(all))
		for key := range all {
			matched, err := path.Match(pattern, key)
			if err != nil {
				return errReply("ERR fake: invalid SCAN pattern")
			}
			if matched {
				keys = append(keys, key)
			}
		}
		slices.Sort(keys)
		if cursor > int64(len(keys)) {
			return []any{"0", []any{}}
		}
		end := cursor + count
		if end > int64(len(keys)) {
			end = int64(len(keys))
		}
		batch := make([]any, 0, end-cursor)
		for _, key := range keys[cursor:end] {
			batch = append(batch, key)
		}
		next := int64(0)
		if end < int64(len(keys)) {
			next = end
		}
		return []any{strconv.FormatInt(next, 10), batch}
	case "KEYS":
		return []any{}
	}
	return errReply("ERR unknown command '" + args[0] + "'")
}

func parseScoreBound(s string) (val float64, exclusive bool) {
	if strings.HasPrefix(s, "(") {
		return atof(s[1:]), true
	}
	return atof(s), false
}

func (f *fakeServer) zrange(args []string) any {
	minVal, minExcl := parseScoreBound(args[2])
	maxVal, maxExcl := parseScoreBound(args[3])
	type pair struct {
		m string
		s int64
	}
	pairs := []pair{}
	for m, s := range f.zsets[args[1]] {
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
func (f *fakeServer) zrangeByScore(args []string) any {
	if len(args) < 5 {
		return errReply("ERR fake: ZRANGE requires BYSCORE or BYLEX")
	}
	rev := false
	withScores := false
	rest := args[5:]
	if len(rest) > 0 && strings.EqualFold(rest[0], "REV") {
		rev = true
		rest = rest[1:]
	}
	if len(rest) > 0 && strings.EqualFold(rest[len(rest)-1], "WITHSCORES") {
		withScores = true
		rest = rest[:len(rest)-1]
	}
	rangeArgs := []string{args[0], args[1], args[2], args[3]}
	if rev {
		rangeArgs[2], rangeArgs[3] = args[3], args[2]
	}
	var out []any
	switch {
	case strings.EqualFold(args[4], "BYSCORE"):
		out = f.zrange(rangeArgs).([]any)
	case strings.EqualFold(args[4], "BYLEX"):
		out = f.zrangeLex(rangeArgs).([]any)
	default:
		return errReply("ERR fake: only ZRANGE ... BYSCORE/BYLEX is supported")
	}
	if rev {
		for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
			out[i], out[j] = out[j], out[i]
		}
	}
	if len(rest) == 3 && strings.EqualFold(rest[0], "LIMIT") {
		off, count := int(atoi(rest[1])), int(atoi(rest[2]))
		out = out[min(off, len(out)):]
		out = out[:min(count, len(out))]
	}
	if withScores {
		scored := make([]any, 0, len(out)*2)
		zs := f.zsets[args[1]]
		for _, item := range out {
			member, _ := item.(string)
			scored = append(scored, member, strconv.FormatInt(zs[member], 10))
		}
		return scored
	}
	return out
}

func (f *fakeServer) zrangeLex(args []string) any {
	minBound, maxBound := args[2], args[3]
	members := make([]string, 0, len(f.zsets[args[1]]))
	for m := range f.zsets[args[1]] {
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
	switch {
	case minB == "-":
	case strings.HasPrefix(minB, "["):
		if m < minB[1:] {
			return false
		}
	case strings.HasPrefix(minB, "("):
		if m <= minB[1:] {
			return false
		}
	default:
		return false
	}
	switch {
	case maxB == "+":
	case strings.HasPrefix(maxB, "["):
		if m > maxB[1:] {
			return false
		}
	case strings.HasPrefix(maxB, "("):
		if m >= maxB[1:] {
			return false
		}
	default:
		return false
	}
	return true
}

func (f *fakeServer) script(args []string) any {
	sub := strings.ToUpper(args[0])
	switch sub {
	case "LOAD":
		sum := sha1.Sum([]byte(args[1]))
		sha := hex.EncodeToString(sum[:])
		if impl, ok := scriptImpls[shaToName[sha]]; ok && !f.dropLoads {
			f.scripts[sha] = impl
		}
		f.loads[sha]++
		return sha
	case "FLUSH":
		for sha := range f.scripts {
			delete(f.scripts, sha)
		}
		return okReply
	case "EXISTS":
		out := make([]any, 0, len(args)-1)
		for _, sha := range args[1:] {
			_, ok := f.scripts[sha]
			out = append(out, ok)
		}
		return out
	}
	return errReply("ERR fake: unknown SCRIPT subcommand")
}

func (f *fakeServer) eval(args []string) any {
	var sha string
	if strings.EqualFold(args[0], "EVALSHA") {
		sha = strings.ToLower(args[1])
	} else {
		sum := sha1.Sum([]byte(args[1]))
		sha = hex.EncodeToString(sum[:])
	}
	numKeys, err := strconv.Atoi(args[2])
	if err != nil || len(args) < 3+numKeys {
		return errReply("ERR bad script arguments")
	}
	impl, ok := f.scripts[sha]
	if !ok {
		return errReply("NOSCRIPT No matching script. Please use EVAL.")
	}
	keys := args[3 : 3+numKeys]
	for _, key := range keys {
		if !SameSlot(keys[0], key) {
			return errReply("CROSSSLOT keys must share a slot")
		}
	}
	res, rerr := impl(f, keys, args[3+numKeys:])
	if rerr != nil {
		return rerr
	}
	return res
}

// ---- Go mirrors of the embedded Lua, one per script, branch-for-branch ----

var shaToName = map[string]string{}

func init() {
	for _, s := range Scripts {
		shaToName[s.SHA] = s.Name
	}
	for _, s := range Scripts {
		if scriptImpls[s.Name] == nil {
			panic("redisstore: no fake mirror for " + s.Name)
		}
	}
}

func fakeGet(f *fakeServer, key, field string) (string, bool) {
	v, ok := f.db[key][field]
	return v, ok
}

func fakeOnline(f *fakeServer, sysKey string) bool {
	v, _ := fakeGet(f, sysKey, "status")
	return v == "online"
}

var poolBasePattern = regexp.MustCompile(`^\{[^{}]+\}$`)

// poolShapeBase mirrors the scripts' strip_suffix + base pattern check.
func poolShapeBase(key, suffix string) (string, bool) {
	base, ok := strings.CutSuffix(key, suffix)
	if !ok || base == "" || !poolBasePattern.MatchString(base) {
		return "", false
	}
	return base, true
}

func mirrorOffer(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 5 || len(args) < 13 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	now, leaseExp := atoi(args[0]), atoi(args[1])
	sysID, aid, jobID, kind, isolation := args[2], args[3], args[4], args[5], args[6]
	estimated, cpuNeed, memNeed, diskNeed := atoi(args[7]), atoi(args[8]), atoi(args[9]), atoi(args[10])
	capCount := int(atoi(args[11]))
	base, ok := poolShapeBase(keys[0], ":ctr")
	if !ok || sysID == "" || aid == "" || jobID == "" || kind == "" || isolation == "" || estimated < 1 || cpuNeed < 1 || memNeed < 1 || diskNeed < 0 || capCount < 0 || len(args) != 13+capCount || keys[1] != base+":sys:"+sysID || keys[2] != base+":att:"+aid || keys[3] != base+":leases" || keys[4] != base+":sys:"+sysID+":offers" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	att := f.hash(keys[2])
	if state, exists := att["state"]; exists {
		if att["job"] != jobID {
			return nil, errReply("ERR_ATTEMPT_CONFLICT")
		}
		existingLeaseExp := atoi(att["lease_exp"])
		exp := existingLeaseExp
		if raw, ok := att["accept_lease_exp"]; ok {
			exp = atoi(raw)
		}
		if att["sys"] == "" || atoi(att["fence"]) < 1 || exp == 0 {
			return nil, errReply("ERR_ATTEMPT_CONFLICT")
		}
		if state == "offered" && att["sys"] == sysID {
			repairExp := existingLeaseExp
			if repairExp == 0 {
				repairExp = exp
			}
			f.zset(keys[4])[aid] = repairExp
		}
		return []any{att["sys"], atoi(att["fence"]), exp}, nil
	}
	if pendingJob, exists := att["job"]; exists && pendingJob != jobID {
		return nil, errReply("ERR_ATTEMPT_CONFLICT")
	}
	if leaseExp <= now {
		return nil, errReply("ERR_BAD_INPUT")
	}
	sys := f.db[keys[1]]
	if sys["status"] != "online" {
		return nil, errReply("ERR_SYSTEM_NOT_ONLINE")
	}
	if sys["hm:"+kind] != "1" || sys["iso:"+isolation] != "1" {
		return nil, errReply("ERR_SYSTEM_NOT_ELIGIBLE")
	}
	for i := 0; i < capCount; i++ {
		capability := args[12+i]
		if capability == "" || sys["cap:"+capability] != "1" {
			return nil, errReply("ERR_SYSTEM_NOT_ELIGIBLE")
		}
	}
	maxConcurrency := atoi(sys["max_concurrency"])
	ctr := f.hash(keys[0])
	reservedField := "reserved:" + sysID
	reservedSlots := atoi(ctr[reservedField])
	if maxConcurrency < 1 || reservedSlots < 0 || reservedSlots >= maxConcurrency {
		return nil, errReply("ERR_SYSTEM_AT_CAPACITY")
	}
	if slots, ok := sys["available_slots"]; ok && atoi(slots) < 1 {
		return nil, errReply("ERR_SYSTEM_AT_CAPACITY")
	}
	if atoi(sys["capacity_cpu_millis"]) < cpuNeed || atoi(sys["capacity_memory_bytes"]) < memNeed || atoi(sys["capacity_disk_bytes"]) < diskNeed {
		return nil, errReply("ERR_SYSTEM_NOT_ELIGIBLE")
	}
	if (sys["cpu_millis"] != "" && atoi(sys["cpu_millis"]) < cpuNeed) || (sys["memory_bytes"] != "" && atoi(sys["memory_bytes"]) < memNeed) || (sys["disk_bytes"] != "" && atoi(sys["disk_bytes"]) < diskNeed) {
		return nil, errReply("ERR_SYSTEM_AT_CAPACITY")
	}
	fence := atoi(ctr["seq"]) + 1
	ctr["seq"] = strconv.FormatInt(fence, 10)
	att["state"] = "offered"
	att["kind"] = kind
	att["sys"] = sysID
	att["job"] = jobID
	att["budget_id"] = args[12+capCount]
	att["isolation"] = isolation
	att["estimated_units"] = strconv.FormatInt(estimated, 10)
	att["revision"] = "0"
	att["created_ms"] = strconv.FormatInt(now, 10)
	att["updated_ms"] = strconv.FormatInt(now, 10)
	att["fence"] = strconv.FormatInt(fence, 10)
	att["lease_exp"] = strconv.FormatInt(leaseExp, 10)
	att["accept_lease_exp"] = strconv.FormatInt(leaseExp, 10)
	att["capacity_reserved"] = "1"
	f.zset(keys[3])[aid] = leaseExp
	f.zset(keys[4])[aid] = leaseExp
	ctr[reservedField] = strconv.FormatInt(reservedSlots+1, 10)
	return []any{sysID, fence, leaseExp}, nil
}

func mirrorClaim(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 6 || len(args) < 4 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	now, exp := atoi(args[0]), atoi(args[1])
	sysID, aid := args[2], args[3]
	base, ok := poolShapeBase(keys[0], ":ctr")
	if !ok || exp <= now || sysID == "" || aid == "" || keys[1] != base+":sys:"+sysID ||
		keys[2] != base+":att:"+aid || keys[3] != base+":leases" || keys[4] != base+":budget_actions" ||
		keys[5] != base+":sys:"+sysID+":offers" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if !fakeOnline(f, keys[1]) {
		return nil, errReply("ERR_SYSTEM_NOT_ONLINE")
	}
	att := f.db[keys[2]]
	state, ok := att["state"]
	if !ok {
		return nil, errReply("ERR_NO_ATTEMPT")
	}
	claimRequest := ""
	if len(args) > 4 {
		claimRequest = args[4]
	}
	if state != "offered" {
		fence, expires := atoi(att["fence"]), atoi(att["lease_exp"])
		if state == "claimed" && claimRequest != "" && att["sys"] == sysID && att["claim_request"] == claimRequest && fence >= 1 && expires > now {
			return []any{fence, expires}, nil
		}
		return nil, errReply("ERR_ATTEMPT_NOT_CLAIMABLE")
	}
	if assigned := att["sys"]; assigned != "" && assigned != sysID {
		return nil, errReply("ERR_NOT_HOLDER")
	}
	if now >= atoi(att["lease_exp"]) {
		return nil, errReply("ERR_NO_LEASE")
	}
	ctr := f.hash(keys[0])
	fence := atoi(att["fence"])
	if fence < 1 {
		fence = atoi(ctr["seq"]) + 1
		ctr["seq"] = strconv.FormatInt(fence, 10)
	}
	att["state"] = "claimed"
	att["sys"] = sysID
	att["fence"] = strconv.FormatInt(fence, 10)
	att["lease_exp"] = strconv.FormatInt(exp, 10)
	att["claimed_ms"] = strconv.FormatInt(now, 10)
	att["claim_request"] = claimRequest
	att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
	f.zset(keys[3])[aid] = exp
	f.zset(keys[4])[aid] = now
	delete(f.zsets[keys[5]], aid)
	ctr["inflight"] = strconv.FormatInt(atoi(ctr["inflight"])+1, 10)
	return []any{fence, exp}, nil
}

func mirrorRenew(f *fakeServer, keys, args []string) (any, *replyError) {
	now, exp := atoi(args[0]), atoi(args[1])
	fence, sysID, aid := args[2], args[3], args[4]
	base, ok := poolShapeBase(keys[2], ":leases")
	if !ok || exp < 1 || sysID == "" || aid == "" || keys[0] != base+":sys:"+sysID || keys[1] != base+":att:"+aid || keys[3] != base+":budget_actions" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if !fakeOnline(f, keys[0]) {
		return nil, errReply("ERR_SYSTEM_NOT_ONLINE")
	}
	att := f.db[keys[1]]
	state, ok := att["state"]
	if !ok {
		return nil, errReply("ERR_NO_ATTEMPT")
	}
	cur, ok := att["fence"]
	if !ok || fence != cur {
		return nil, errReply("ERR_FENCE_MISMATCH")
	}
	if att["sys"] != sysID {
		return nil, errReply("ERR_NOT_HOLDER")
	}
	if state != "claimed" && state != "running" {
		return nil, errReply("ERR_ATTEMPT_STATE")
	}
	if now >= atoi(att["lease_exp"]) || now >= exp {
		return nil, errReply("ERR_NO_LEASE")
	}
	att["state"] = "running"
	att["lease_exp"] = strconv.FormatInt(exp, 10)
	att["renewed_ms"] = strconv.FormatInt(now, 10)
	att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
	f.zset(keys[2])[aid] = exp
	if state == "claimed" {
		f.zset(keys[3])[aid] = now
	}
	return []any{exp}, nil
}

func mirrorAppendAttemptLogs(f *fakeServer, keys, args []string) (any, *replyError) {
	now, fence, sysID, aid := atoi(args[0]), args[1], args[2], args[3]
	offset, count := atoi(args[4]), int(atoi(args[5]))
	maxTotal, ttl := atoi(args[6]), atoi(args[7])
	base, ok := poolShapeBase(keys[1], ":att:"+aid)
	if !ok || sysID == "" || aid == "" || offset < 0 || count < 1 || maxTotal < 1 || ttl < 1 || len(args) < 8+count ||
		keys[0] != base+":sys:"+sysID || keys[2] != keys[1]+":logs" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	att := f.db[keys[1]]
	state, exists := att["state"]
	if !exists {
		return nil, errReply("ERR_NO_ATTEMPT")
	}
	if cur, ok := att["fence"]; !ok || fence != cur {
		return nil, errReply("ERR_FENCE_MISMATCH")
	}
	if att["sys"] != sysID {
		return nil, errReply("ERR_NOT_HOLDER")
	}
	if state != "claimed" && state != "running" {
		return nil, errReply("ERR_ATTEMPT_STATE")
	}
	if now >= atoi(att["lease_exp"]) {
		return nil, errReply("ERR_NO_LEASE")
	}
	logs := f.hash(keys[2])
	newFields := int64(0)
	for i := 0; i < count; i++ {
		if _, exists := logs[strconv.FormatInt(offset+int64(i), 10)]; !exists {
			newFields++
		}
	}
	if int64(len(logs))+newFields > maxTotal {
		return nil, errReply("ERR_LOG_LIMIT")
	}
	for i := 0; i < count; i++ {
		logs[strconv.FormatInt(offset+int64(i), 10)] = args[8+i]
	}
	maxOff := offset + int64(count) - 1
	prevMax, err := strconv.ParseInt(att["log_max_offset"], 10, 64)
	if err != nil || maxOff > prevMax {
		att["log_max_offset"] = strconv.FormatInt(maxOff, 10)
	}
	return int64(count), nil
}

func mirrorHeartbeatSystem(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) < 6 || args[0] == "" || atoi(args[1]) < 0 || atoi(args[2]) < 1 || atoi(args[3]) < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if args[5] != "" && atoi(args[5]) < 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	var psiCPU, psiMem, psiIO, psiAsOf string
	if len(args) > 6 {
		psiCPU = args[6]
	}
	if len(args) > 7 {
		psiMem = args[7]
	}
	if len(args) > 8 {
		psiIO = args[8]
	}
	if len(args) > 9 {
		psiAsOf = args[9]
	}
	hasPSI := psiCPU != "" || psiMem != "" || psiIO != "" || psiAsOf != ""
	if hasPSI {
		if psiCPU == "" || psiMem == "" || psiIO == "" || psiAsOf == "" {
			return nil, errReply("ERR_BAD_INPUT")
		}
		c, cErr := strconv.ParseInt(psiCPU, 10, 64)
		m, mErr := strconv.ParseInt(psiMem, 10, 64)
		ioVal, ioErr := strconv.ParseInt(psiIO, 10, 64)
		asOf, asOfErr := strconv.ParseInt(psiAsOf, 10, 64)
		if cErr != nil || mErr != nil || ioErr != nil || asOfErr != nil ||
			c < 0 || c > 100000000 || m < 0 || m > 100000000 || ioVal < 0 || ioVal > 100000000 ||
			asOf < 1 || asOf > 9007199254740991 {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	h := f.hash(keys[0])
	h["status"] = args[0]
	h["available_slots"] = args[1]
	h["cpu_millis"] = args[2]
	h["memory_bytes"] = args[3]
	h["heartbeat_ms"] = args[4]
	if args[5] != "" {
		h["disk_bytes"] = args[5]
	}
	if hasPSI {
		h["psi_cpu_avg10_micro"] = psiCPU
		h["psi_memory_avg10_micro"] = psiMem
		h["psi_io_avg10_micro"] = psiIO
		h["psi_as_of_ms"] = psiAsOf
	} else {
		delete(h, "psi_cpu_avg10_micro")
		delete(h, "psi_memory_avg10_micro")
		delete(h, "psi_io_avg10_micro")
		delete(h, "psi_as_of_ms")
	}
	return int64(1), nil
}

func mirrorPoolSystemAssignCAS(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 1 || len(args) < 5 || args[2] == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	expectedVer, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil || expectedVer < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	h := f.hash(keys[0])
	curVer := int64(0)
	if raw := h["learn_ver"]; raw != "" {
		curVer, err = strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return int64(0), nil
		}
	}
	if curVer != expectedVer {
		return int64(0), nil
	}
	h["learn_ver"] = strconv.FormatInt(curVer+1, 10)
	h["learn_assignments_micro"] = args[1]
	h["learn_last_assign_attempt"] = args[2]
	if args[3] != "" {
		h["learn_gamma_micro"] = args[3]
	}
	if args[4] != "" {
		h["learn_peak_gamma_micro"] = args[4]
	}
	if len(keys) >= 2 && keys[1] != "" {
		if len(args) < 8 {
			return nil, errReply("ERR_BAD_INPUT")
		}
		nowMs, nErr := strconv.ParseInt(args[5], 10, 64)
		cutoff, cErr := strconv.ParseInt(args[6], 10, 64)
		ttlMs, tErr := strconv.ParseInt(args[7], 10, 64)
		if nErr != nil || cErr != nil || tErr != nil || ttlMs < 1 {
			return nil, errReply("ERR_BAD_INPUT")
		}
		z := f.zset(keys[1])
		z[args[2]] = nowMs
		for member, score := range z {
			if member != args[2] && score <= cutoff {
				delete(z, member)
			}
		}
	}
	return int64(1), nil
}

func mirrorPoolSystemOutcomeCAS(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) < 8 || args[7] == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	expectedVer, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil || expectedVer < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	h := f.hash(keys[0])
	curVer := int64(0)
	if raw := h["learn_ver"]; raw != "" {
		curVer, err = strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return int64(0), nil
		}
	}
	if curVer != expectedVer {
		return int64(0), nil
	}
	h["learn_ver"] = strconv.FormatInt(curVer+1, 10)
	h["learn_err_streak"] = args[1]
	h["err_streak"] = args[1]
	h["learn_latency_micro"] = args[2]
	h["learn_latency_peak_micro"] = args[3]
	h["learn_cost_micro"] = args[4]
	h["learn_has_outcome"] = args[5]
	h["learn_last_outcome_ms"] = args[6]
	h["learn_last_outcome_attempt"] = args[7]
	return int64(1), nil
}

func mirrorComplete(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 6 || len(args) != 12 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	now, fence, sysID, aid, outcome, reason := atoi(args[0]), args[1], args[2], args[3], args[4], args[5]
	outcomeClass := args[7]
	legacyBudget := args[8]
	executorDigest := args[9]
	measuredDuration := args[10]
	logComplete := args[11]
	if executorDigest != "" && !domain.ValidSHA256Digest(executorDigest) {
		return nil, errReply("ERR_BAD_EXECUTOR_DIGEST")
	}
	measured, err := strconv.ParseInt(args[6], 10, 64)
	if err != nil || measured < 0 || measured > 1<<53-1 {
		return nil, errReply("ERR_BAD_MEASURED_USAGE")
	}
	measuredDurationRaw := ""
	if measuredDuration != "" {
		parsedDuration, durationErr := strconv.ParseInt(measuredDuration, 10, 64)
		if durationErr != nil || parsedDuration < 0 || parsedDuration > 1<<53-1 {
			return nil, errReply("ERR_BAD_MEASURED_DURATION")
		}
		measuredDurationRaw = strconv.FormatInt(parsedDuration, 10)
	}
	if logComplete != "" && logComplete != "true" && logComplete != "false" {
		return nil, errReply("ERR_BAD_LOG_COMPLETE")
	}
	base, ok := poolShapeBase(keys[0], ":ctr")
	if len(keys) != 6 || len(args) != 12 || !ok || sysID == "" || aid == "" || keys[1] != base+":att:"+aid ||
		keys[2] != base+":leases" || keys[3] != base+":sys:"+sysID || keys[4] != base+":budget_actions" || keys[5] != base+":cancel_actions" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	att := f.db[keys[1]]
	state, ok := att["state"]
	if !ok {
		return nil, errReply("ERR_NO_ATTEMPT")
	}
	cur, ok := att["fence"]
	if !ok || fence != cur {
		return nil, errReply("ERR_FENCE_MISMATCH")
	}
	if att["sys"] != sysID {
		return nil, errReply("ERR_NOT_HOLDER")
	}
	snapshotLegacyBudget := func() {
		if _, exists := att["budget_id"]; !exists {
			att["budget_id"] = legacyBudget
		}
	}
	if outcome != "succeeded" && outcome != "failed" && outcome != "cancelled" {
		return nil, errReply("ERR_BAD_OUTCOME")
	}
	validClass := map[string]bool{
		"passed": true, "failed": true, "skipped": true, "cancelled": true,
		"superseded": true, "timed_out": true, "infra_error": true, "missing_evidence": true,
	}
	if !validClass[outcomeClass] {
		return nil, errReply("ERR_BAD_OUTCOME_CLASS")
	}
	failedClass := outcomeClass == "failed" || outcomeClass == "timed_out" || outcomeClass == "infra_error" || outcomeClass == "missing_evidence"
	cancelledClass := outcomeClass == "skipped" || outcomeClass == "cancelled" || outcomeClass == "superseded"
	if (outcomeClass == "passed" && outcome != "succeeded") || (failedClass && outcome != "failed") || (cancelledClass && outcome != "cancelled") {
		return nil, errReply("ERR_OUTCOME_CLASS_MISMATCH")
	}
	if (state == "succeeded" || state == "failed" || state == "cancelled") && state == outcome && att["outcome_reason"] == reason && att["measured_usage"] == strconv.FormatInt(measured, 10) && att["outcome_class"] == outcomeClass && att["measured_duration_ms"] == measuredDurationRaw && (logComplete == "" || att["log_complete"] == logComplete) && (executorDigest == "" || att["executor_digest"] == executorDigest) {
		snapshotLegacyBudget()
		att["budget_action"] = "settle"
		f.zset(keys[4])[aid] = now
		if outcomeClass == "cancelled" {
			delete(f.zset(keys[5]), aid)
		}
		return outcome, nil
	}
	if state != "claimed" && state != "running" {
		return nil, errReply("ERR_ATTEMPT_STATE")
	}
	if att["cancel_requested"] == "1" && outcomeClass != "cancelled" {
		return nil, errReply("ERR_CANCELLATION_REQUIRED")
	}
	if _, ok := att["lease_exp"]; !ok {
		return nil, errReply("ERR_NO_LEASE")
	}
	att["state"] = outcome
	att["completed_ms"] = strconv.FormatInt(now, 10)
	att["outcome_reason"] = reason
	att["outcome_class"] = outcomeClass
	att["measured_usage"] = strconv.FormatInt(measured, 10)
	if executorDigest != "" {
		att["executor_digest"] = executorDigest
	}
	if measuredDurationRaw != "" {
		att["measured_duration_ms"] = measuredDurationRaw
	}
	if logComplete != "" {
		att["log_complete"] = logComplete
	}
	att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
	delete(att, "lease_exp")
	delete(f.zset(keys[2]), aid)
	snapshotLegacyBudget()
	att["budget_action"] = "settle"
	f.zset(keys[4])[aid] = now
	if outcomeClass == "cancelled" {
		delete(f.zset(keys[5]), aid)
	}
	ctr := f.hash(keys[0])
	if att["capacity_reserved"] == "1" {
		reservedField := "reserved:" + sysID
		if atoi(ctr[reservedField]) > 0 {
			ctr[reservedField] = strconv.FormatInt(atoi(ctr[reservedField])-1, 10)
		}
		delete(att, "capacity_reserved")
	}
	if atoi(ctr["inflight"]) > 0 {
		ctr["inflight"] = strconv.FormatInt(atoi(ctr["inflight"])-1, 10)
	}
	sys := f.hash(keys[3])
	switch outcome {
	case "succeeded":
		sys["err_streak"] = "0"
	case "failed":
		sys["err_streak"] = strconv.FormatInt(atoi(sys["err_streak"])+1, 10)
	}
	return outcome, nil
}

func mirrorReapLeases(f *fakeServer, keys, args []string) (any, *replyError) {
	n := len(keys) - 3
	if n < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[1], ":leases")
	if !ok || n < 0 || len(args) < n+1 || keys[0] != base+":ctr" || keys[2] != base+":budget_actions" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	now, aids, unaddressable := atoi(args[0]), args[1:n+1], args[n+1:]
	for i, aid := range aids {
		if checkID("attempt", aid) != nil || keys[i+3] != base+":att:"+aid {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	for _, member := range unaddressable {
		if checkID("attempt", member) == nil {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	reaped := []any{}
	for i, aid := range aids {
		exp, ok := f.zsets[keys[1]][aid]
		if !ok || exp > now {
			continue
		}
		att := f.hash(keys[i+3])
		oldState := att["state"]
		if att["state"] == "offered" {
			att["state"] = "cancelled"
			att["completed_ms"] = strconv.FormatInt(now, 10)
			att["outcome_reason"] = "accept_lease_expired"
			att["outcome_class"] = "cancelled"
			att["measured_usage"] = "0"
			att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
			delete(att, "lease_exp")
			if att["capacity_reserved"] == "1" {
				ctr := f.hash(keys[0])
				reservedField := "reserved:" + att["sys"]
				if atoi(ctr[reservedField]) > 0 {
					ctr[reservedField] = strconv.FormatInt(atoi(ctr[reservedField])-1, 10)
				}
				delete(att, "capacity_reserved")
			}
			reaped = append(reaped, aid)
		} else if state := att["state"]; state == "claimed" || state == "running" {
			ctr := f.hash(keys[0])
			fence := atoi(ctr["seq"]) + 1
			ctr["seq"] = strconv.FormatInt(fence, 10)
			att["state"] = "reconciling"
			att["fence"] = strconv.FormatInt(fence, 10)
			att["reconciled_ms"] = strconv.FormatInt(now, 10)
			delete(att, "lease_exp")
			if atoi(ctr["inflight"]) > 0 {
				ctr["inflight"] = strconv.FormatInt(atoi(ctr["inflight"])-1, 10)
			}
			reaped = append(reaped, aid)
		}
		if oldState == "offered" || ((oldState == "claimed" || oldState == "running") && att["budget_id"] != "") {
			att["budget_action"] = "release"
		}
		if oldState == "offered" || oldState == "claimed" || oldState == "running" {
			f.zset(keys[2])[aid] = now
		}
		delete(f.zset(keys[1]), aid)
	}
	for _, member := range unaddressable {
		if exp, ok := f.zsets[keys[1]][member]; ok && exp <= now {
			delete(f.zset(keys[1]), member)
		}
	}
	return reaped, nil
}

func mirrorReserve(f *fakeServer, keys, args []string) (any, *replyError) {
	now, ttl := atoi(args[0]), atoi(args[1])
	rid := args[2]
	est := atof(args[3])
	if est <= 0 || est != float64(int64(est)) {
		return nil, errReply("ERR_BAD_EST")
	}
	if _, ok := fakeGet(f, keys[1], rid); ok {
		return nil, errReply("ERR_DUP_RESERVATION")
	}
	if _, ok := fakeGet(f, keys[3], rid); ok {
		return nil, errReply("ERR_DUP_RESERVATION")
	}
	bud := f.hash(keys[0])
	limit := atoi(bud["limit"])
	spent := atoi(bud["spent"])
	reserved := atoi(bud["reserved"])
	if spent+reserved+int64(est) > limit {
		return nil, errReply("ERR_BUDGET_EXCEEDED")
	}
	reserved += int64(est)
	bud["reserved"] = strconv.FormatInt(reserved, 10)
	f.hash(keys[1])[rid] = strconv.FormatInt(int64(est), 10)
	f.zset(keys[2])[rid] = now + ttl
	return []any{reserved, limit - spent - reserved}, nil
}

func mirrorExtendReservation(f *fakeServer, keys, args []string) (any, *replyError) {
	rid := args[0]
	expiry, now := atoi(args[1]), atoi(args[2])
	if rid == "" || expiry <= now {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, ok := fakeGet(f, keys[3], rid); ok {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	if _, ok := fakeGet(f, keys[1], rid); !ok {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	current, active := f.zsets[keys[4]][rid]
	var ok bool
	if active {
		ok = true
	} else {
		current, ok = f.zsets[keys[2]][rid]
	}
	if !ok {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	effective := max(current, expiry)
	f.zset(keys[4])[rid] = effective
	delete(f.zsets[keys[2]], rid)
	return effective, nil
}

func mirrorProtectReservation(f *fakeServer, keys, args []string) (any, *replyError) {
	rid := args[0]
	expiry, now := atoi(args[1]), atoi(args[2])
	if rid == "" || expiry <= now {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, ok := fakeGet(f, keys[3], rid); ok {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	if _, ok := fakeGet(f, keys[1], rid); !ok {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	current, active := f.zsets[keys[4]][rid]
	var ok bool
	if active {
		ok = true
	} else {
		current, ok = f.zsets[keys[2]][rid]
	}
	if !ok {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	if !active && current <= now {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	effective := max(current, expiry)
	if active {
		f.zset(keys[4])[rid] = effective
	} else {
		f.zset(keys[2])[rid] = effective
	}
	return effective, nil
}

func mirrorRelease(f *fakeServer, keys, args []string) (any, *replyError) {
	rid := args[0]
	raw, ok := fakeGet(f, keys[1], rid)
	if !ok {
		return int64(0), nil
	}
	bud := f.hash(keys[0])
	reserved := atoi(bud["reserved"]) - atoi(raw)
	if reserved < 0 {
		reserved = 0
	}
	bud["reserved"] = strconv.FormatInt(reserved, 10)
	delete(f.db[keys[1]], rid)
	delete(f.zset(keys[2]), rid)
	delete(f.zsets[keys[4]], rid)
	return int64(1), nil
}

func mirrorSettle(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) < 6 || keys[5] == "" || len(args) < 3 || args[0] == "" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	rid := args[0]
	actual := atof(args[1])
	nowMs, err := strconv.ParseInt(args[2], 10, 64)
	if err != nil || nowMs < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	var maxEntries, minRetentionMs int64
	if len(args) >= 4 && args[3] != "" {
		maxEntries, err = strconv.ParseInt(args[3], 10, 64)
		if err != nil || maxEntries < 0 {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	if len(args) >= 5 && args[4] != "" {
		minRetentionMs, err = strconv.ParseInt(args[4], 10, 64)
		if err != nil || minRetentionMs < 0 {
			return nil, errReply("ERR_BAD_INPUT")
		}
	}
	bud := f.hash(keys[0])
	if prior, ok := fakeGet(f, keys[3], rid); ok {
		return []any{int64(0), atoi(prior), atoi(bud["spent"]), atoi(bud["reserved"])}, nil
	}
	if actual < 0 || actual != float64(int64(actual)) {
		return nil, errReply("ERR_BAD_ACTUAL")
	}
	raw, ok := fakeGet(f, keys[1], rid)
	if !ok {
		return nil, errReply("ERR_NO_RESERVATION")
	}
	nextReserved := atoi(bud["reserved"]) - atoi(raw)
	if nextReserved < 0 {
		nextReserved = 0
	}
	if int64(actual) > atoi(bud["limit"])-atoi(bud["spent"])-nextReserved {
		return nil, errReply("ERR_BUDGET_EXCEEDED")
	}
	spent := atoi(bud["spent"]) + int64(actual)
	reserved := nextReserved
	bud["spent"] = strconv.FormatInt(spent, 10)
	bud["reserved"] = strconv.FormatInt(reserved, 10)
	delete(f.db[keys[1]], rid)
	delete(f.zset(keys[2]), rid)
	delete(f.zsets[keys[4]], rid)
	f.hash(keys[3])[rid] = strconv.FormatInt(int64(actual), 10)
	idx := f.zset(keys[5])
	idx[fmt.Sprintf("%016d:%s", nowMs, rid)] = 0
	if maxEntries > 0 {
		if excess := int64(len(idx)) - maxEntries; excess > 0 {
			batch := min(int(excess), 64)
			members := make([]string, 0, len(idx))
			for m := range idx {
				members = append(members, m)
			}
			slices.Sort(members)
			cutoff := nowMs - minRetentionMs
			for _, m := range members[:batch] {
				tsRaw, oldRID, ok := strings.Cut(m, ":")
				if !ok {
					continue
				}
				ts, parseErr := strconv.ParseInt(tsRaw, 10, 64)
				if parseErr == nil && ts < cutoff {
					delete(idx, m)
					if oldRID != "" {
						delete(f.hash(keys[3]), oldRID)
					}
				} else {
					break
				}
			}
		}
	}
	return []any{int64(1), int64(actual), spent, reserved}, nil
}

func mirrorEnqueueBudgetAction(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) != 2 || !strings.HasSuffix(keys[0], ":budget_actions") || !poolBasePattern.MatchString(strings.TrimSuffix(keys[0], ":budget_actions")) || checkID("attempt", args[0]) != nil {
		return nil, errReply("ERR_BAD_INPUT")
	}
	due := atoi(args[1])
	if due < 0 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if current, ok := f.zset(keys[0])[args[0]]; !ok || due < current {
		f.zset(keys[0])[args[0]] = due
	}
	return int64(1), nil
}

func mirrorRequestAttemptCancellation(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 3 || len(args) != 4 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	now, aid, jobID, mode := atoi(args[0]), args[1], args[2], args[3]
	if mode != "pending" && mode != "active" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":ctr")
	if !ok || aid == "" || jobID == "" || keys[1] != base+":att:"+aid || keys[2] != base+":cancel_actions" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	att, ok := f.db[keys[1]]
	if !ok {
		return "missing", nil
	}
	state, exists := att["state"]
	if !exists {
		if existingJob, hasJob := att["job"]; hasJob && existingJob != jobID {
			return nil, errReply("ERR_ATTEMPT_CONFLICT")
		}
		return "missing", nil
	}
	if att["job"] != jobID {
		return nil, errReply("ERR_ATTEMPT_CONFLICT")
	}
	if state == "succeeded" || state == "failed" || state == "cancelled" {
		return state, nil
	}
	if state != "offered" && state != "claimed" && state != "running" && state != "reconciling" {
		return nil, errReply("ERR_ATTEMPT_STATE")
	}
	dirty := false
	if mode == "active" {
		if att["cancel_requested"] != "1" {
			att["cancel_requested"] = "1"
			delete(att, "cancel_pending")
			att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
			dirty = true
		}
	} else if att["cancel_requested"] != "1" && att["cancel_pending"] != "1" {
		att["cancel_pending"] = "1"
		dirty = true
	}
	if dirty {
		f.zset(keys[2])[aid] = now
	}
	return state, nil
}

func mirrorCancelOfferedAttempt(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 6 || len(args) != 4 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	now, aid, jobID, sysID := atoi(args[0]), args[1], args[2], args[3]
	base, ok := poolShapeBase(keys[0], ":ctr")
	if !ok || aid == "" || jobID == "" || sysID == "" || keys[1] != base+":att:"+aid || keys[2] != base+":leases" || keys[3] != base+":budget_actions" || keys[4] != base+":cancel_actions" || keys[5] != base+":sys:"+sysID+":offers" {
		return nil, errReply("ERR_BAD_INPUT")
	}
	att := f.hash(keys[1])
	state, exists := att["state"]
	if !exists {
		return nil, errReply("ERR_NO_ATTEMPT")
	}
	if att["job"] != jobID {
		return nil, errReply("ERR_ATTEMPT_CONFLICT")
	}
	if state == "succeeded" || state == "failed" || state == "cancelled" {
		return state, nil
	}
	if state != "offered" {
		return state, nil
	}
	if holder := att["sys"]; holder != "" && holder != sysID {
		return nil, errReply("ERR_ATTEMPT_CONFLICT")
	}
	att["state"] = "cancelled"
	att["completed_ms"] = strconv.FormatInt(now, 10)
	att["outcome_reason"] = "canonical_job_cancelled"
	att["outcome_class"] = "cancelled"
	att["measured_usage"] = "0"
	att["budget_action"] = "release"
	att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
	delete(att, "lease_exp")
	if att["capacity_reserved"] == "1" {
		if holder := att["sys"]; holder != "" {
			ctr := f.hash(keys[0])
			key := "reserved:" + holder
			if reserved := atoi(ctr[key]); reserved > 0 {
				ctr[key] = strconv.FormatInt(reserved-1, 10)
			}
		}
		delete(att, "capacity_reserved")
	}
	delete(f.zset(keys[2]), aid)
	f.zset(keys[3])[aid] = now
	delete(f.zset(keys[4]), aid)
	delete(f.zsets[keys[5]], aid)
	return "cancelled", nil
}

func mirrorAckLifecycleAction(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 2 || len(args) != 2 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[0], ":budget_actions")
	observed := args[1]
	if !ok || checkID("attempt", args[0]) != nil || keys[1] != base+":att:"+args[0] ||
		(observed != "offered" && observed != "claimed" && observed != "running" && observed != "reconciling") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, ok := f.zset(keys[0])[args[0]]; !ok {
		return int64(0), nil
	}
	if f.hash(keys[1])["state"] != observed {
		return int64(0), nil
	}
	delete(f.zset(keys[0]), args[0])
	return int64(1), nil
}

func mirrorAckBudgetAction(f *fakeServer, keys, args []string) (any, *replyError) {
	if _, ok := f.zsets[keys[0]][args[0]]; !ok {
		return int64(0), nil
	}
	delete(f.zsets[keys[0]], args[0])
	return int64(1), nil
}

func mirrorDeferBudgetAction(f *fakeServer, keys, args []string) (any, *replyError) {
	if _, ok := f.zsets[keys[0]][args[0]]; !ok {
		return int64(0), nil
	}
	f.zsets[keys[0]][args[0]] = atoi(args[1])
	return int64(1), nil
}

func mirrorDeferCancellationAction(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) != 2 || !strings.HasSuffix(keys[0], ":cancel_actions") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	return mirrorDeferBudgetAction(f, keys, args)
}

func mirrorAckCancellationAction(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 1 || len(args) != 1 || !strings.HasSuffix(keys[0], ":cancel_actions") {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if _, ok := f.zsets[keys[0]][args[0]]; !ok {
		return int64(0), nil
	}
	delete(f.zsets[keys[0]], args[0])
	return int64(1), nil
}

func mirrorCleanupCancellationPlaceholder(f *fakeServer, keys, args []string) (any, *replyError) {
	if len(keys) != 2 || len(args) != 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	aid := args[0]
	base, ok := poolShapeBase(keys[0], ":cancel_actions")
	if !ok || aid == "" || keys[1] != base+":att:"+aid {
		return nil, errReply("ERR_BAD_INPUT")
	}
	if att, exists := f.db[keys[1]]; exists {
		if _, hasState := att["state"]; hasState {
			return int64(0), nil
		}
		delete(f.db, keys[1])
	}
	delete(f.zsets[keys[0]], aid)
	return int64(1), nil
}

func mirrorReapResv(f *fakeServer, keys, args []string) (any, *replyError) {
	now := atoi(args[0])
	expired := []string{}
	for m, s := range f.zsets[keys[2]] {
		if s <= now {
			expired = append(expired, m)
		}
	}
	slices.SortFunc(expired, func(a, b string) int {
		return cmp.Or(cmp.Compare(f.zsets[keys[2]][a], f.zsets[keys[2]][b]), cmp.Compare(a, b))
	})
	expired = expired[:min(len(expired), int(atoi(args[1])))]
	reaped := int64(0)
	for _, rid := range expired {
		if raw, ok := fakeGet(f, keys[1], rid); ok {
			bud := f.hash(keys[0])
			reserved := atoi(bud["reserved"]) - atoi(raw)
			if reserved < 0 {
				reserved = 0
			}
			bud["reserved"] = strconv.FormatInt(reserved, 10)
			delete(f.db[keys[1]], rid)
			reaped++
		}
		delete(f.zset(keys[2]), rid)
	}
	return reaped, nil
}

var scriptImpls = map[string]scriptImpl{
	"offer_attempt":                    mirrorOffer,
	"claim_attempt":                    mirrorClaim,
	"renew_lease":                      mirrorRenew,
	"complete_attempt":                 mirrorComplete,
	"cancel_offered_attempt":           mirrorCancelOfferedAttempt,
	"request_attempt_cancellation":     mirrorRequestAttemptCancellation,
	"heartbeat_system":                 mirrorHeartbeatSystem,
	"pool_system_assign_cas":           mirrorPoolSystemAssignCAS,
	"pool_system_outcome_cas":          mirrorPoolSystemOutcomeCAS,
	"append_attempt_logs":              mirrorAppendAttemptLogs,
	"reap_expired_leases":              mirrorReapLeases,
	"budget_reserve":                   mirrorReserve,
	"budget_extend_reservation":        mirrorExtendReservation,
	"budget_protect_reservation":       mirrorProtectReservation,
	"budget_release":                   mirrorRelease,
	"budget_settle":                    mirrorSettle,
	"enqueue_budget_action":            mirrorEnqueueBudgetAction,
	"ack_budget_action":                mirrorAckBudgetAction,
	"ack_lifecycle_action":             mirrorAckLifecycleAction,
	"retry_budget_action":              mirrorDeferBudgetAction,
	"retry_cancellation_action":        mirrorDeferCancellationAction,
	"ack_cancellation_action":          mirrorAckCancellationAction,
	"cleanup_cancellation_placeholder": mirrorCleanupCancellationPlaceholder,
	"reap_expired_reservations":        mirrorReapResv,
}

// --- shared test helpers ---

type testClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newTestClock() *testClock {
	return &testClock{now: time.UnixMilli(1_700_000_000_000)}
}

type env struct {
	fake     *fakeServer
	store    *Store
	entities *EntityStore
	clock    *testClock
}

func newEnv(t *testing.T, dial func(addr string) DurabilityPin) *env {
	t.Helper()
	f := newFakeServer(t)
	var pin DurabilityPin
	if dial != nil {
		pin = dial(f.addr)
	} else {
		pin = NewStandalonePin(newClient(t, f.addr))
	}
	clock := newTestClock()
	store, err := NewStore(pin, clock)
	if err != nil {
		t.Fatal(err)
	}
	var entities *EntityStore
	if scp, ok := pin.(SlotClientProvider); ok {
		entities, err = NewEntityStore(scp, clock, Pin{})
		if err != nil {
			t.Fatal(err)
		}
	}
	return &env{fake: f, store: store, entities: entities, clock: clock}
}

func (e *env) claimWithTTL(ctx context.Context, poolID, sysID, attemptID string, leaseTTL time.Duration, claimRequest string, pin Pin) (int64, int64, error) {
	leaseExpiresAt, err := e.store.LeaseExpiryMs(leaseTTL)
	if err != nil {
		return 0, 0, err
	}
	return e.store.ClaimAttemptWithRecoveryAt(ctx, poolID, sysID, attemptID, leaseExpiresAt, claimRequest, pin)
}

func (e *env) renewWithTTL(ctx context.Context, poolID, sysID, attemptID string, fence int64, leaseTTL time.Duration, pin Pin) (int64, error) {
	leaseExpiresAt, err := e.store.LeaseExpiryMs(leaseTTL)
	if err != nil {
		return 0, err
	}
	return e.store.RenewLeaseAt(ctx, poolID, sysID, attemptID, fence, leaseExpiresAt, pin)
}

func (e *env) reserveWithTTL(ctx context.Context, budgetID, resvID string, est int64, resvTTL time.Duration) (int64, int64, error) {
	return e.entities.ReserveBudget(ctx, budgetID, resvID, est, e.clock.Now().Add(resvTTL).UnixMilli())
}

func (e *env) seedSystem(t *testing.T, pool, sys, status string) {
	t.Helper()
	key, err := PoolSystemKey(pool, sys)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.mu.Lock()
	e.fake.hash(key)["status"] = status
	e.fake.mu.Unlock()
}

func (e *env) seedAttempt(t *testing.T, pool, aid, state, kind string) {
	t.Helper()
	key, err := PoolAttemptKey(pool, aid)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.mu.Lock()
	h := e.fake.hash(key)
	h["state"] = state
	h["kind"] = kind
	if state == "offered" {
		expires := e.clock.Now().Add(time.Minute).UnixMilli()
		h["lease_exp"] = strconv.FormatInt(expires, 10)
		leases, err := PoolLeasesKey(pool)
		if err != nil {
			t.Fatal(err)
		}
		e.fake.zset(leases)[aid] = expires
	}
	e.fake.mu.Unlock()
}

func (e *env) seedBudget(t *testing.T, bud string, limit int64) {
	t.Helper()
	key, err := BudgetKey(bud)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.mu.Lock()
	e.fake.hash(key)["limit"] = strconv.FormatInt(limit, 10)
	e.fake.mu.Unlock()
}

func (e *env) attemptField(t *testing.T, pool, aid, field string) (string, bool) {
	t.Helper()
	key, err := PoolAttemptKey(pool, aid)
	if err != nil {
		t.Fatal(err)
	}
	e.fake.mu.Lock()
	defer e.fake.mu.Unlock()
	v, ok := e.fake.db[key][field]
	return v, ok
}

func (e *env) hashField(t *testing.T, key, field string) string {
	t.Helper()
	e.fake.mu.Lock()
	defer e.fake.mu.Unlock()
	return e.fake.db[key][field]
}
