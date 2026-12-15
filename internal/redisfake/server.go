// Package redisfake provides an in-process RESP2 Redis/Valkey test double
// with Go mirrors of every embedded Lua script in internal/redisstore.
// Production packages must not import this package (enforced via depguard).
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
	"sync/atomic"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

// ScriptFunc is the signature for test script overrides registered with
// Server.OverrideScript.
type ScriptFunc func(keys, args []string) (any, error)

// State provides unlocked state mutation helpers for callbacks invoked inside
// Server.SetOnCommandMutate while the server mutex is already held.
type State struct {
	server *Server
}

// DeleteKey removes a hash, zset, and stream key from the fake store.
func (s *State) DeleteKey(key string) {
	delete(s.server.db, key)
	delete(s.server.zsets, key)
	delete(s.server.streams, key)
}

// SetHash replaces the hash stored at key with a copy of fields.
func (s *State) SetHash(key string, fields map[string]string) {
	cp := make(map[string]string, len(fields))
	for k, v := range fields {
		cp[k] = v
	}
	s.server.db[key] = cp
}

// SetZSetScore sets member's score in the sorted set at key.
func (s *State) SetZSetScore(key, member string, score int64) {
	s.server.zset(key)[member] = score
}

// DeleteZSetMember removes member from the sorted set at key.
func (s *State) DeleteZSetMember(key, member string) {
	if z, ok := s.server.zsets[key]; ok {
		delete(z, member)
	}
}

// fakeServer is an in-process RESP2 endpoint. Its script engine mirrors the
// embedded Lua branch-for-branch; the tripwire test in lua_lint_test.go pins
// every script SHA to a mirror so drift fails loudly.
type Server struct {
	t    testing.TB
	ln   net.Listener
	addr string

	mu      sync.Mutex
	db      map[string]map[string]string
	zsets   map[string]map[string]int64
	streams map[string][]map[string]string
	scripts map[string]scriptImpl
	loads   map[string]int
	// test knobs
	commandError    func(args []string) *replyError
	failWaitAOF     bool
	waitAOF         func(numLocal, numReplicas int, timeout int64) []int64
	dropLoads       bool
	onCommand       func(args []string)
	onCommandMutate func(args []string, state *State)
}

type scriptImpl func(f *Server, keys, args []string) (any, *replyError)

type replyError struct{ msg string }

func (e *replyError) Error() string { return e.msg }

func errReply(msg string) *replyError { return &replyError{msg: msg} }

func NewServer(t testing.TB) *Server {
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
		scripts: map[string]scriptImpl{},
		loads:   map[string]int{},
	}
	for _, s := range redisstore.Scripts {
		f.scripts[s.SHA] = scriptImpls[s.Name]
	}
	for _, s := range redisstore.ControlScripts {
		f.scripts[s.SHA] = controlScriptImpls[s.Name]
	}
	go f.serve()
	t.Cleanup(func() { _ = f.ln.Close() })
	return f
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
		return errReply("ERR empty command")
	}
	name := strings.ToUpper(args[0])
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.onCommand != nil {
		f.onCommand(args)
	}
	if f.onCommandMutate != nil {
		f.onCommandMutate(args, &State{server: f})
	}
	if f.commandError != nil {
		if err := f.commandError(args); err != nil {
			return err
		}
	}
	switch name {
	case "HELLO":
		return errReply("ERR unsupported command 'HELLO'")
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
			return int64(redisstore.Slot(args[2]))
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
	return errReply("ERR unknown command '" + args[0] + "'")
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
		return errReply("ERR fake: ZRANGE requires BYSCORE or BYLEX")
	}
	var out []any
	switch {
	case strings.EqualFold(args[4], "BYSCORE"):
		out = f.zrange(args[:4]).([]any)
	case strings.EqualFold(args[4], "BYLEX"):
		out = f.zrangeLex(args[:4]).([]any)
	default:
		return errReply("ERR fake: only ZRANGE ... BYSCORE/BYLEX is supported")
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
	return errReply("ERR fake: unknown SCRIPT subcommand")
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
		return errReply("ERR bad script arguments")
	}
	impl, ok := f.scripts[sha]
	if !ok {
		return errReply("NOSCRIPT No matching script. Please use EVAL.")
	}
	keys := args[3 : 3+numKeys]
	for _, key := range keys {
		if !redisstore.SameSlot(keys[0], key) {
			return errReply("CROSSSLOT keys must share a slot")
		}
	}
	res, rerr := impl(f, keys, args[3+numKeys:])
	if rerr != nil {
		return rerr
	}
	return res
}

// NewClient returns a RESP2 go-redis client connected to addr and closes it on
// test cleanup.
func NewClient(t testing.TB, addr string) *redis.Client {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: addr, Protocol: 2})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// Addr returns the TCP listen address of the fake server.
func (f *Server) Addr() string {
	return f.addr
}

// SetHashField sets a single field in the hash at key.
func (f *Server) SetHashField(key, field, value string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hash(key)[field] = value
}

// SetHash replaces the hash at key with a copy of fields.
func (f *Server) SetHash(key string, fields map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make(map[string]string, len(fields))
	for k, v := range fields {
		cp[k] = v
	}
	f.db[key] = cp
}

// HashField returns the value of field in the hash at key and whether it exists.
func (f *Server) HashField(key, field string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.db[key][field]
	return v, ok
}

// DeleteHashField deletes field from the hash at key.
func (f *Server) DeleteHashField(key, field string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if h, ok := f.db[key]; ok {
		delete(h, field)
	}
}

// DeleteKey removes key from hashes, sorted sets, and streams.
func (f *Server) DeleteKey(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.db, key)
	delete(f.zsets, key)
	delete(f.streams, key)
}

// FindHashKey returns the first hash key with the given prefix whose field
// equals value.
func (f *Server) FindHashKey(prefix, field, value string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for key, fields := range f.db {
		if strings.HasPrefix(key, prefix) && fields[field] == value {
			return key, true
		}
	}
	return "", false
}

// ZSetScore returns member's score in the sorted set at key and whether it exists.
func (f *Server) ZSetScore(key, member string) (int64, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	v, ok := f.zsets[key][member]
	return v, ok
}

// SetZSetScore sets member's score in the sorted set at key.
func (f *Server) SetZSetScore(key, member string, score int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.zset(key)[member] = score
}

// DeleteZSetMember removes member from the sorted set at key.
func (f *Server) DeleteZSetMember(key, member string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if z, ok := f.zsets[key]; ok {
		delete(z, member)
	}
}

// ZSetLen returns the number of members in the sorted set at key.
func (f *Server) ZSetLen(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.zsets[key])
}

// StreamEntries returns a deep copy of all entries in the stream at key.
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

// OverrideScript replaces the script handler for sha and returns a restore
// function that reverts to the previous handler.
func (f *Server) OverrideScript(sha string, fn ScriptFunc) func() {
	sha = strings.ToLower(sha)
	f.mu.Lock()
	orig, hadOrig := f.scripts[sha]
	if fn == nil {
		delete(f.scripts, sha)
	} else {
		f.scripts[sha] = func(_ *Server, keys, args []string) (any, *replyError) {
			res, err := fn(keys, args)
			if err != nil {
				return nil, errReply(err.Error())
			}
			return res, nil
		}
	}
	f.mu.Unlock()
	return func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		if hadOrig {
			f.scripts[sha] = orig
		} else {
			delete(f.scripts, sha)
		}
	}
}

// ScriptLoadCount returns how many times SCRIPT LOAD has been invoked for sha.
func (f *Server) ScriptLoadCount(sha string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.loads[strings.ToLower(sha)]
}

// SetDropLoads configures whether SCRIPT LOAD ignores loaded scripts (useful
// for testing NOSCRIPT propagation).
func (f *Server) SetDropLoads(drop bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dropLoads = drop
}

// FlushScripts clears all loaded scripts from the fake server cache.
func (f *Server) FlushScripts() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for sha := range f.scripts {
		delete(f.scripts, sha)
	}
}

// SetWaitAOF installs a custom WAITAOF response handler.
func (f *Server) SetWaitAOF(fn func(numLocal, numReplicas int, timeout int64) []int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.waitAOF = fn
}

// SetFailWaitAOF configures whether WAITAOF returns a simulated server error.
func (f *Server) SetFailWaitAOF(fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failWaitAOF = fail
}

// SetCommandError installs a fault-injection hook evaluated before every
// command. Returning a non-nil error sends a RESP2 error reply with err.Error().
func (f *Server) SetCommandError(fn func(args []string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if fn == nil {
		f.commandError = nil
		return
	}
	f.commandError = func(args []string) *replyError {
		if err := fn(args); err != nil {
			return errReply(err.Error())
		}
		return nil
	}
}

// SetOnCommand installs an observer callback invoked before every command.
// The callback runs under the server mutex and must not call locking methods
// on Server; use SetOnCommandMutate if state mutation is required.
func (f *Server) SetOnCommand(fn func(args []string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onCommand = fn
}

// SetOnCommandMutate installs a callback invoked under the server mutex before
// every command, passing an unlocked State view for atomic test mutations.
func (f *Server) SetOnCommandMutate(fn func(args []string, state *State)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onCommandMutate = fn
}

// TrackWrites installs a command observer that increments and returns an atomic
// counter on every mutating RESP2 command.
func (f *Server) TrackWrites() *atomic.Int64 {
	var count atomic.Int64
	f.SetOnCommand(func(args []string) {
		if len(args) == 0 {
			return
		}
		switch strings.ToUpper(args[0]) {
		case "SET", "DEL", "HSET", "HDEL", "HINCRBY", "ZADD", "ZREM", "EVALSHA", "EVAL", "PEXPIRE":
			count.Add(1)
		}
	})
	return &count
}

func checkID(kind, id string) error {
	if id == "" || strings.ContainsAny(id, "{}") {
		return fmt.Errorf("invalid %s id", kind)
	}
	return nil
}
