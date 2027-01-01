package redistest

import (
	"crypto/sha1" //nolint:gosec // Redis EVALSHA protocol requires SHA-1 script digest
	"encoding/hex"
	"path"
	"slices"
	"strconv"
	"strings"
)

func (f *Server) execConn(connID int, args []string) (any, bool) {
	if len(args) == 0 {
		return ErrReply("ERR empty command"), false
	}
	name := strings.ToUpper(args[0])
	f.Mu.Lock()
	defer f.Mu.Unlock()
	if f.OnCommand != nil {
		f.OnCommand(args)
	}
	if f.OnConnCommand != nil {
		f.OnConnCommand(connID, args)
	}
	if f.DropOnCommand != nil && f.DropOnCommand(args) {
		return nil, true
	}
	if f.CommandError != nil {
		if err := f.CommandError(args); err != nil {
			return err, false
		}
	}
	return f.execLocked(name, args), false
}

func (f *Server) execLocked(name string, args []string) any {
	if reply, handled := f.execBasic(name, args); handled {
		return reply
	}
	if reply, handled := f.execHash(name, args); handled {
		return reply
	}
	if reply, handled := f.execZSet(name, args); handled {
		return reply
	}
	return f.execAdmin(name, args)
}

func (f *Server) execBasic(name string, args []string) (any, bool) {
	switch name {
	case "HELLO":
		return ErrReply("ERR unsupported command 'HELLO'"), true
	case "PING":
		return simpleString("PONG"), true
	case "CLIENT", "SELECT", "AUTH", "RESET", "ASKING":
		return okReply, true
	case "COMMAND", "KEYS":
		return []any{}, true
	case "INFO":
		return "# Server\r\nredis_version:9.1.2\r\nmode:standalone\r\nrole:master\r\n", true
	case "ECHO":
		return execEcho(args), true
	case "SET":
		f.Hash(args[1])["__str__"] = args[2]
		return okReply, true
	case "GET":
		return f.execGet(args[1]), true
	case "EXISTS":
		return f.execExists(args[1:]), true
	case "PEXPIRE":
		return f.execPExpire(args[1]), true
	case "DEL":
		return f.execDel(args[1:]), true
	case "FLUSHDB", "FLUSHALL":
		return f.execFlush(), true
	default:
		return nil, false
	}
}

func execEcho(args []string) any {
	if len(args) != 2 {
		return ErrReply("ERR wrong number of arguments")
	}
	return args[1]
}

func (f *Server) execGet(key string) any {
	if v, ok := f.DB[key]["__str__"]; ok {
		return v
	}
	return nil
}

func (f *Server) execFlush() any {
	f.DB = map[string]map[string]string{}
	f.PTTL = map[string]int64{}
	f.ZSets = map[string]map[string]int64{}
	f.Streams = map[string][]map[string]string{}
	f.zscanCursors = map[uint64]string{}
	f.nextZScanCursor = 0
	return okReply
}

func (f *Server) execExists(keys []string) int64 {
	var n int64
	for _, k := range keys {
		if _, ok := f.DB[k]; ok {
			n++
			continue
		}
		if _, ok := f.ZSets[k]; ok {
			n++
		}
	}
	return n
}

func (f *Server) execPExpire(key string) int64 {
	if _, ok := f.DB[key]; ok {
		return 1
	}
	if _, ok := f.ZSets[key]; ok {
		return 1
	}
	return 0
}

func (f *Server) execDel(keys []string) int64 {
	var n int64
	for _, k := range keys {
		if _, ok := f.DB[k]; ok {
			delete(f.DB, k)
			delete(f.PTTL, k)
			n++
		}
		if _, ok := f.ZSets[k]; ok {
			delete(f.ZSets, k)
			delete(f.PTTL, k)
			n++
		}
	}
	return n
}

func (f *Server) execHash(name string, args []string) (any, bool) {
	switch name {
	case "HSET":
		return f.execHSet(args), true
	case "HGET":
		if v, ok := f.DB[args[1]][args[2]]; ok {
			return v, true
		}
		return nil, true
	case "HMGET":
		return f.execHMGet(args[1], args[2:]), true
	case "HGETALL":
		out := []any{}
		for k, v := range f.DB[args[1]] {
			out = append(out, k, v)
		}
		return out, true
	case "HDEL":
		return f.execHDel(args[1], args[2:]), true
	case "HINCRBY":
		h := f.Hash(args[1])
		n := atoi(h[args[2]]) + atoi(args[3])
		h[args[2]] = strconv.FormatInt(n, 10)
		return n, true
	default:
		return nil, false
	}
}

func (f *Server) execHSet(args []string) any {
	if len(args) < 4 || len(args)%2 != 0 {
		return ErrReply("ERR wrong number of arguments")
	}
	h := f.Hash(args[1])
	var n int64
	for i := 2; i < len(args); i += 2 {
		if _, exists := h[args[i]]; !exists {
			n++
		}
		h[args[i]] = args[i+1]
	}
	return n
}

func (f *Server) execHMGet(key string, fields []string) []any {
	out := make([]any, 0, len(fields))
	for _, field := range fields {
		if v, ok := f.DB[key][field]; ok {
			out = append(out, v)
		} else {
			out = append(out, nil)
		}
	}
	return out
}

func (f *Server) execHDel(key string, fields []string) int64 {
	var n int64
	for _, field := range fields {
		if _, ok := f.DB[key][field]; ok {
			delete(f.DB[key], field)
			n++
		}
	}
	return n
}

func (f *Server) execZSet(name string, args []string) (any, bool) {
	switch name {
	case "ZADD":
		return execZAdd(f, args), true
	case "ZREM":
		return execZRem(f, args), true
	case "ZCARD":
		return int64(len(f.ZSets[args[1]])), true
	case "ZSCORE":
		if v, ok := f.ZSets[args[1]][args[2]]; ok {
			return strconv.FormatInt(v, 10), true
		}
		return nil, true
	case "ZRANGEBYSCORE":
		return f.zrange(args), true
	case "ZCOUNT":
		return f.zcount(args), true
	case "ZRANGEBYLEX":
		return f.zrangeLex(args), true
	case "ZRANGE":
		return f.zrangeByScore(args), true
	case "ZSCAN":
		return f.zscan(args), true
	default:
		return nil, false
	}
}

func execZAdd(f *Server, args []string) int64 {
	z := f.ZSet(args[1])
	var n int64
	for i := 2; i+1 < len(args); i += 2 {
		if _, ok := z[args[i+1]]; !ok {
			n++
		}
		z[args[i+1]] = atoi(args[i])
	}
	return n
}

func execZRem(f *Server, args []string) int64 {
	z := f.ZSets[args[1]]
	var n int64
	for _, m := range args[2:] {
		if _, ok := z[m]; ok {
			delete(z, m)
			n++
		}
	}
	return n
}

func (f *Server) execAdmin(name string, args []string) any {
	switch name {
	case "SCRIPT":
		return f.execScript(args[1:])
	case "EVALSHA", "EVAL":
		return f.execEval(args)
	case "WAITAOF":
		return f.execWaitAOF(args)
	case "CLUSTER":
		if len(args) > 1 && strings.EqualFold(args[1], "KEYSLOT") {
			return int64(slot(args[2]))
		}
		return ErrReply("ERR fake: unhandled CLUSTER subcommand")
	case "SCAN":
		return f.execScan(args)
	default:
		return ErrReply("ERR unknown command '" + args[0] + "'")
	}
}

func (f *Server) execWaitAOF(args []string) any {
	numLocal, _ := strconv.Atoi(args[1])
	numReplicas, _ := strconv.Atoi(args[2])
	timeout := atoi(args[3])
	if f.FailWaitAOF {
		return ErrReply("ERR WAITAOF failed by test")
	}
	if f.WaitAOF != nil {
		out := f.WaitAOF(numLocal, numReplicas, timeout)
		return []any{out[0], out[1]}
	}
	return []any{int64(numLocal), int64(numReplicas)}
}

func (f *Server) execScan(args []string) any {
	cursor, pattern, count, rerr := parseScanArgs(args)
	if rerr != nil {
		return rerr
	}
	keys, rerr := f.matchingScanKeys(pattern)
	if rerr != nil {
		return rerr
	}
	if cursor > int64(len(keys)) {
		return []any{"0", []any{}}
	}
	remaining := int64(len(keys)) - cursor
	end := cursor + min(count, remaining)
	batch := make([]any, 0, end-cursor)
	for _, key := range keys[cursor:end] {
		batch = append(batch, key)
	}
	var next int64
	if end < int64(len(keys)) {
		next = end
	}
	return []any{strconv.FormatInt(next, 10), batch}
}

func parseScanArgs(args []string) (cursor int64, pattern string, count int64, rerr *ReplyError) {
	if len(args) < 2 {
		return 0, "", 0, ErrReply("ERR wrong number of arguments")
	}
	cursor = atoi(args[1])
	pattern = "*"
	count = 10
	for i := 2; i+1 < len(args); i += 2 {
		switch strings.ToUpper(args[i]) {
		case "MATCH":
			pattern = args[i+1]
		case "COUNT":
			count = atoi(args[i+1])
		default:
			return 0, "", 0, ErrReply("ERR fake: unhandled SCAN option")
		}
	}
	if cursor < 0 || count < 1 {
		return 0, "", 0, ErrReply("ERR fake: invalid SCAN cursor or count")
	}
	return cursor, pattern, count, nil
}

func (f *Server) matchingScanKeys(pattern string) ([]string, *ReplyError) {
	all := make(map[string]struct{}, len(f.DB)+len(f.ZSets))
	for key := range f.DB {
		all[key] = struct{}{}
	}
	for key := range f.ZSets {
		all[key] = struct{}{}
	}
	keys := make([]string, 0, len(all))
	for key := range all {
		matched, err := path.Match(pattern, key)
		if err != nil {
			return nil, ErrReply("ERR fake: invalid SCAN pattern")
		}
		if matched {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	return keys, nil
}

func (f *Server) execScript(args []string) any {
	sub := strings.ToUpper(args[0])
	switch sub {
	case "LOAD":
		sum := sha1.Sum([]byte(args[1])) //nolint:gosec // Redis EVALSHA protocol requires SHA-1 script digest
		sha := hex.EncodeToString(sum[:])
		if impl := lookupMirror(f.shaToName[sha]); impl != nil && !f.DropLoads {
			f.Scripts[sha] = impl
		}
		f.Loads[sha]++
		return sha
	case "FLUSH":
		clear(f.Scripts)
		return okReply
	case "EXISTS":
		out := make([]any, 0, len(args)-1)
		for _, sha := range args[1:] {
			_, ok := f.Scripts[sha]
			out = append(out, ok)
		}
		return out
	default:
		return ErrReply("ERR fake: unknown SCRIPT subcommand")
	}
}

func (f *Server) execEval(args []string) any {
	var sha string
	if strings.EqualFold(args[0], "EVALSHA") {
		sha = strings.ToLower(args[1])
	} else {
		sum := sha1.Sum([]byte(args[1])) //nolint:gosec // Redis EVALSHA protocol requires SHA-1 script digest
		sha = hex.EncodeToString(sum[:])
	}
	numKeys, err := strconv.Atoi(args[2])
	if err != nil || len(args) < 3+numKeys {
		return ErrReply("ERR bad script arguments")
	}
	impl, ok := f.Scripts[sha]
	if !ok {
		return ErrReply("NOSCRIPT No matching script. Please use EVAL.")
	}
	keys := args[3 : 3+numKeys]
	for _, key := range keys {
		if !sameSlot(keys[0], key) {
			return ErrReply("CROSSSLOT keys must share a slot")
		}
	}
	res, rerr := impl(f, keys, args[3+numKeys:])
	if rerr != nil {
		return rerr
	}
	return res
}
