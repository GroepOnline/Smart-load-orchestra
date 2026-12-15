package redisfake

import (
	"bufio"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redislua"
)

// Server is an in-process RESP2 endpoint for tests. Its script engine mirrors
// the embedded Lua branch-for-branch; tests verify every script SHA has a
// registered mirror so drift fails loudly.
type Server struct {
	t    testing.TB
	ln   net.Listener
	addr string

	mu      sync.Mutex
	db      map[string]map[string]string
	zsets   map[string]map[string]int64
	streams map[string][]map[string]string
	scripts map[string]ScriptFunc
	loads   map[string]int
	// test knobs
	commandError   func(args []string) *ReplyError
	failWaitAOF    bool
	waitAOF        func(numLocal, numReplicas int, timeout int64) []int64
	dropLoads      bool
	onCommand      func(args []string)
	onCommandState func(args []string, state *State)
}

// State provides unlocked access to a Server's backing maps inside callbacks
// where Server.mu is already held (such as Mutate and SetOnCommandState).
type State struct {
	s *Server
}

// Hash returns the hash map for key, creating it if absent.
func (st *State) Hash(key string) map[string]string { return st.s.hash(key) }

// ZSet returns the sorted-set map for key, creating it if absent.
func (st *State) ZSet(key string) map[string]int64 { return st.s.zset(key) }

// SetHash replaces the hash map stored at key.
func (st *State) SetHash(key string, fields map[string]string) {
	cp := make(map[string]string, len(fields))
	for k, v := range fields {
		cp[k] = v
	}
	st.s.db[key] = cp
}

// DeleteKey deletes key from both hash and zset tables.
func (st *State) DeleteKey(key string) {
	delete(st.s.db, key)
	delete(st.s.zsets, key)
}

// ScriptFunc implements a Go mirror for one embedded Lua script.
type ScriptFunc func(f *Server, keys, args []string) (any, *ReplyError)

// ReplyError represents a RESP2 error reply.
type ReplyError struct{ Msg string }

func (e *ReplyError) Error() string { return e.Msg }

// ErrReply constructs a RESP2 error reply.
func ErrReply(msg string) *ReplyError { return &ReplyError{Msg: msg} }

// New starts an in-process RESP2 fake server bound to 127.0.0.1:0 and closes
// it automatically when t finishes.
func New(t testing.TB) *Server {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &Server{
		t:       t,
		ln:      ln,
		addr:    ln.Addr().String(),
		db:      map[string]map[string]string{},
		zsets:   map[string]map[string]int64{},
		streams: map[string][]map[string]string{},
		scripts: map[string]ScriptFunc{},
		loads:   map[string]int{},
	}
	for _, s := range redislua.Scripts {
		f.scripts[s.SHA] = scriptImpls[s.Name]
	}
	for _, s := range redislua.ControlScripts {
		f.scripts[s.SHA] = scriptImpls[s.Name]
	}
	go f.serve()
	t.Cleanup(func() { _ = f.ln.Close() })
	return f
}

// Addr returns the TCP address the fake server listens on.
func (f *Server) Addr() string { return f.addr }

// Mutate invokes fn while holding the server lock.
func (f *Server) Mutate(fn func(state *State)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(&State{s: f})
}

// HashGet returns one hash field value and whether it was present.
func (f *Server) HashGet(key, field string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.db[key][field]
	return v, ok
}

// HashCopy returns a shallow copy of the hash stored at key.
func (f *Server) HashCopy(key string) map[string]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	src := f.db[key]
	out := make(map[string]string, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

// HashSet sets one field on the hash at key.
func (f *Server) HashSet(key, field, value string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hash(key)[field] = value
}

// HashSetAll replaces the hash stored at key with a copy of fields.
func (f *Server) HashSetAll(key string, fields map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make(map[string]string, len(fields))
	for k, v := range fields {
		cp[k] = v
	}
	f.db[key] = cp
}

// HashDelete removes one field from the hash at key.
func (f *Server) HashDelete(key, field string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.hash(key), field)
}

// DeleteKey removes key from hash and zset storage.
func (f *Server) DeleteKey(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.db, key)
	delete(f.zsets, key)
}

// FindHashKey returns the first hash key satisfying match.
func (f *Server) FindHashKey(match func(key string, fields map[string]string) bool) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	keys := make([]string, 0, len(f.db))
	for k := range f.db {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if match(k, f.db[k]) {
			return k, true
		}
	}
	return "", false
}

// ZSetScore returns the score of member in sorted set key and whether it exists.
func (f *Server) ZSetScore(key, member string) (int64, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	score, ok := f.zsets[key][member]
	return score, ok
}

// ZSetSet sets member's score in sorted set key.
func (f *Server) ZSetSet(key, member string, score int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.zset(key)[member] = score
}

// ZSetDelete removes member from sorted set key.
func (f *Server) ZSetDelete(key, member string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.zsets[key], member)
}

// ZSetCopy returns a copy of sorted set key.
func (f *Server) ZSetCopy(key string) map[string]int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	src := f.zsets[key]
	out := make(map[string]int64, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

// StreamEntries returns a copy of the stream entries stored at key.
func (f *Server) StreamEntries(key string) []map[string]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	src := f.streams[key]
	out := make([]map[string]string, len(src))
	for i, entry := range src {
		cp := make(map[string]string, len(entry))
		for k, v := range entry {
			cp[k] = v
		}
		out[i] = cp
	}
	return out
}

// ScriptLoads returns how many SCRIPT LOAD commands were received for sha.
func (f *Server) ScriptLoads(sha string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.loads[sha]
}

// SetOnCommand installs a hook called on every RESP2 command before execution.
func (f *Server) SetOnCommand(fn func(args []string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onCommand = fn
}

// SetOnCommandState installs a hook called on every RESP2 command with
// unlocked state access (the server lock is already held).
func (f *Server) SetOnCommandState(fn func(args []string, state *State)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onCommandState = fn
}

// SetCommandError installs a hook that can short-circuit any RESP2 command with an error.
func (f *Server) SetCommandError(fn func(args []string) *ReplyError) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.commandError = fn
}

// SetWaitAOF installs a custom WAITAOF reply handler.
func (f *Server) SetWaitAOF(fn func(numLocal, numReplicas int, timeout int64) []int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.waitAOF = fn
}

// SetFailWaitAOF toggles whether WAITAOF replies with an error.
func (f *Server) SetFailWaitAOF(fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failWaitAOF = fail
}

// SetDropLoads toggles whether SCRIPT LOAD ignores loaded scripts.
func (f *Server) SetDropLoads(drop bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dropLoads = drop
}

// ClearScripts removes all loaded scripts from the server cache.
func (f *Server) ClearScripts() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for sha := range f.scripts {
		delete(f.scripts, sha)
	}
}

// OverrideScript replaces the script implementation for sha and returns a
// function that restores the previous implementation.
func (f *Server) OverrideScript(sha string, fn ScriptFunc) func() {
	f.mu.Lock()
	orig, existed := f.scripts[sha]
	f.scripts[sha] = fn
	f.mu.Unlock()
	return func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		if existed {
			f.scripts[sha] = orig
		} else {
			delete(f.scripts, sha)
		}
	}
}

// HasMirror reports whether a Go mirror is registered for the named Lua script.
func HasMirror(name string) bool { return scriptImpls[name] != nil }

// HasControlMirror reports whether a Go mirror is registered for the named control Lua script.
func HasControlMirror(name string) bool { return controlScriptImpls[name] != nil }

func checkID(kind, id string) error {
	if id == "" || strings.ContainsAny(id, "{}") {
		return fmt.Errorf("redisfake: invalid %s id %q", kind, id)
	}
	return nil
}

func (f *Server) serve() {
	for {
		conn, err := f.ln.Accept()
		if err != nil {
			return
		}
		go f.handle(conn)
	}
}

func (f *Server) handle(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	for {
		args, err := readCommand(r)
		if err != nil {
			return
		}
		reply := f.exec(args)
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
	case *ReplyError:
		b.WriteString("-" + v.Msg + "\r\n")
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

func (f *Server) hash(key string) map[string]string {
	h, ok := f.db[key]
	if !ok {
		h = map[string]string{}
		f.db[key] = h
	}
	return h
}

func (f *Server) zset(key string) map[string]int64 {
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

func (f *Server) exec(args []string) any {
	if len(args) == 0 {
		return ErrReply("ERR empty command")
	}
	name := strings.ToUpper(args[0])
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.onCommand != nil {
		f.onCommand(args)
	}
	if f.onCommandState != nil {
		f.onCommandState(args, &State{s: f})
	}
	if f.commandError != nil {
		if err := f.commandError(args); err != nil {
			return err
		}
	}
	switch name {
	case "HELLO":
		return ErrReply("ERR unsupported command 'HELLO'")
	case "PING":
		return simpleString("PONG")
	case "CLIENT", "SELECT", "AUTH", "RESET":
		return okReply
	case "COMMAND":
		return []any{}
	case "INFO":
		return "# Server\r\nredis_version:9.1.2\r\nmode:standalone\r\nrole:master\r\n"
	case "ECHO":
		if len(args) != 2 {
			return ErrReply("ERR wrong number of arguments")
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
				n++
			}
			if _, ok := f.zsets[k]; ok {
				delete(f.zsets, k)
				n++
			}
		}
		return int64(n)
	case "FLUSHDB", "FLUSHALL":
		f.db = map[string]map[string]string{}
		f.zsets = map[string]map[string]int64{}
		f.streams = map[string][]map[string]string{}
		return okReply
	case "HSET":
		if len(args) < 4 || len(args)%2 != 0 {
			return ErrReply("ERR wrong number of arguments")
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
			return ErrReply("ERR WAITAOF failed by test")
		}
		if f.waitAOF != nil {
			out := f.waitAOF(numLocal, numReplicas, timeout)
			return []any{out[0], out[1]}
		}
		return []any{int64(numLocal), int64(numReplicas)}
	case "CLUSTER":
		if len(args) > 1 && strings.EqualFold(args[1], "KEYSLOT") {
			return int64(redislua.Slot(args[2]))
		}
		return ErrReply("ERR fake: unhandled CLUSTER subcommand")
	case "SCAN":
		if len(args) < 2 {
			return ErrReply("ERR wrong number of arguments")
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
				return ErrReply("ERR fake: unhandled SCAN option")
			}
		}
		if cursor < 0 || count < 1 {
			return ErrReply("ERR fake: invalid SCAN cursor or count")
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
				return ErrReply("ERR fake: invalid SCAN pattern")
			}
			if matched {
				keys = append(keys, key)
			}
		}
		sort.Strings(keys)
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
	return ErrReply("ERR unknown command '" + args[0] + "'")
}

func parseScoreBound(s string) (val float64, exclusive bool) {
	if strings.HasPrefix(s, "(") {
		return atof(s[1:]), true
	}
	return atof(s), false
}

func (f *Server) zrange(args []string) any {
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
	sort.Slice(pairs, func(i, j int) bool {
		if pairs[i].s == pairs[j].s {
			return pairs[i].m < pairs[j].m
		}
		return pairs[i].s < pairs[j].s
	})
	out := make([]any, 0, len(pairs))
	for _, p := range pairs {
		out = append(out, p.m)
	}
	return out
}

// zrangeByScore serves ZRANGE key min max (BYSCORE|BYLEX) [LIMIT offset count].
func (f *Server) zrangeByScore(args []string) any {
	if len(args) < 5 {
		return ErrReply("ERR fake: ZRANGE requires BYSCORE or BYLEX")
	}
	var out []any
	switch {
	case strings.EqualFold(args[4], "BYSCORE"):
		out = f.zrange(args[:4]).([]any)
	case strings.EqualFold(args[4], "BYLEX"):
		out = f.zrangeLex(args[:4]).([]any)
	default:
		return ErrReply("ERR fake: only ZRANGE ... BYSCORE/BYLEX is supported")
	}
	if len(args) == 8 && strings.EqualFold(args[5], "LIMIT") {
		off, count := int(atoi(args[6])), int(atoi(args[7]))
		out = out[min(off, len(out)):]
		out = out[:min(count, len(out))]
	}
	return out
}

func (f *Server) zrangeLex(args []string) any {
	minBound, maxBound := args[2], args[3]
	members := make([]string, 0, len(f.zsets[args[1]]))
	for m := range f.zsets[args[1]] {
		if lexMatch(m, minBound, maxBound) {
			members = append(members, m)
		}
	}
	sort.Strings(members)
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

func (f *Server) script(args []string) any {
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
	return ErrReply("ERR fake: unknown SCRIPT subcommand")
}

func (f *Server) eval(args []string) any {
	var sha string
	if strings.EqualFold(args[0], "EVALSHA") {
		sha = strings.ToLower(args[1])
	} else {
		sum := sha1.Sum([]byte(args[1]))
		sha = hex.EncodeToString(sum[:])
	}
	numKeys, err := strconv.Atoi(args[2])
	if err != nil || len(args) < 3+numKeys {
		return ErrReply("ERR bad script arguments")
	}
	impl, ok := f.scripts[sha]
	if !ok {
		return ErrReply("NOSCRIPT No matching script. Please use EVAL.")
	}
	keys := args[3 : 3+numKeys]
	for _, key := range keys {
		if !redislua.SameSlot(keys[0], key) {
			return ErrReply("CROSSSLOT keys must share a slot")
		}
	}
	res, rerr := impl(f, keys, args[3+numKeys:])
	if rerr != nil {
		return rerr
	}
	return res
}
