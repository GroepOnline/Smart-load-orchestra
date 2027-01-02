// Package redistest provides an in-process RESP2 Valkey/Redis server with
// branch-for-branch Go mirrors of embedded Lua scripts for unit tests.
package redistest

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// ScriptSpec binds a registered Lua script name to its SHA-1 digest so
// redistest avoids importing internal/redisstore.
type ScriptSpec struct {
	Name string
	SHA  string
}

// ReplyError is a RESP2 simple error returned by a command or script mirror.
type ReplyError struct{ msg string }

// Error returns the wire error message.
func (e *ReplyError) Error() string { return e.msg }

// ErrReply constructs a RESP2 simple error reply.
func ErrReply(msg string) *ReplyError { return &ReplyError{msg: msg} }

// ScriptImpl executes a mirrored Lua script against the fake server state.
type ScriptImpl func(f *Server, keys, args []string) (any, *ReplyError)

type scriptImpl = ScriptImpl

type simpleString string

const okReply = simpleString("OK")

// Server is an in-process RESP2 endpoint whose script engine mirrors the
// embedded Valkey Lua scripts.
type Server struct {
	ln   net.Listener
	Addr string

	Mu      sync.Mutex
	DB      map[string]map[string]string
	PTTL    map[string]int64
	ZSets   map[string]map[string]int64
	Streams map[string][]map[string]string
	Loads   map[string]int

	Scripts   map[string]ScriptImpl
	shaToName map[string]string

	CommandError    func(args []string) *ReplyError
	FailWaitAOF     bool
	WaitAOF         func(numLocal, numReplicas int, timeout int64) []int64
	DropLoads       bool
	OnCommand       func(args []string)
	OnConnCommand   func(connID int, args []string)
	DropOnCommand   func(args []string) bool
	nextConnID      int
	zscanCursors    map[uint64]string
	nextZScanCursor uint64
}

// NewServer starts an in-process RESP2 server bound to 127.0.0.1:0 and
// registers the supplied script metadata against the built-in Go mirrors.
func NewServer(tb testing.TB, specs ...ScriptSpec) *Server {
	tb.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	f := &Server{
		ln:           ln,
		Addr:         ln.Addr().String(),
		DB:           map[string]map[string]string{},
		PTTL:         map[string]int64{},
		ZSets:        map[string]map[string]int64{},
		Streams:      map[string][]map[string]string{},
		Loads:        map[string]int{},
		Scripts:      map[string]ScriptImpl{},
		shaToName:    map[string]string{},
		zscanCursors: map[uint64]string{},
	}
	for _, s := range specs {
		impl := lookupMirror(s.Name)
		if impl == nil {
			_ = ln.Close()
			tb.Fatalf("redistest: no mirror registered for script %q", s.Name)
		}
		f.shaToName[s.SHA] = s.Name
		f.Scripts[s.SHA] = impl
	}
	go f.serve()
	tb.Cleanup(func() { _ = f.ln.Close() })
	return f
}

// HasMirror reports whether a Go mirror is registered for the named Lua script.
func HasMirror(name string) bool {
	return lookupMirror(name) != nil
}

func lookupMirror(name string) scriptImpl {
	if impl := coreScriptImpls[name]; impl != nil {
		return impl
	}
	return controlScriptImpls[name]
}

// Hash returns the mutable hash map for key, creating it if absent.
// Callers must hold f.Mu when accessing concurrently with live commands.
func (f *Server) Hash(key string) map[string]string {
	h, ok := f.DB[key]
	if !ok {
		h = map[string]string{}
		f.DB[key] = h
	}
	return h
}

// ZSet returns the mutable sorted-set map for key, creating it if absent.
// Callers must hold f.Mu when accessing concurrently with live commands.
func (f *Server) ZSet(key string) map[string]int64 {
	z, ok := f.ZSets[key]
	if !ok {
		z = map[string]int64{}
		f.ZSets[key] = z
	}
	return z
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
	f.Mu.Lock()
	f.nextConnID++
	connID := f.nextConnID
	f.Mu.Unlock()
	r := bufio.NewReader(conn)
	var scratch, encBuf []byte
	var argsBuf []string
	for {
		var err error
		if argsBuf, scratch, err = readCommand(r, argsBuf[:0], scratch); err != nil {
			return
		}
		reply, drop := f.execConn(connID, argsBuf)
		if drop {
			return
		}
		encBuf = encode(encBuf[:0], reply)
		if _, err := conn.Write(encBuf); err != nil {
			return
		}
	}
}

const (
	maxRESPArrayLen = 1 << 20  // 1,048,576 arguments
	maxRESPBulkLen  = 64 << 20 // 64 MiB bulk string
)

// readRESPHeader parses a single RESP2 length line (array '*' or bulk '$')
// without allocating a per-line string on the hot benchmark path.
func readRESPHeader(r *bufio.Reader, prefix byte, maxLen int) (int, error) {
	line, err := r.ReadSlice('\n')
	if err != nil {
		return 0, err
	}
	line = bytes.TrimRight(line, "\r\n")
	if len(line) < 2 || line[0] != prefix {
		return 0, fmt.Errorf("fake: invalid resp header %q", string(line))
	}
	n := 0
	for _, c := range line[1:] {
		if c < '0' || c > '9' {
			return 0, fmt.Errorf("fake: invalid resp length %q", string(line))
		}
		n = n*10 + int(c-'0')
		if n > maxLen {
			return 0, fmt.Errorf("fake: resp length overflow %q", string(line))
		}
	}
	return n, nil
}

func readCommand(r *bufio.Reader, args []string, scratch []byte) ([]string, []byte, error) {
	n, err := readRESPHeader(r, '*', maxRESPArrayLen)
	if err != nil {
		return nil, scratch, err
	}
	if cap(args) < n {
		args = make([]string, 0, n)
	}
	for range n {
		size, err := readRESPHeader(r, '$', maxRESPBulkLen)
		if err != nil {
			return nil, scratch, err
		}
		need := size + 2
		if cap(scratch) < need {
			scratch = make([]byte, need)
		}
		buf := scratch[:need]
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, scratch, err
		}
		args = append(args, string(buf[:size]))
	}
	return args, scratch, nil
}

func encode(b []byte, v any) []byte {
	switch v := v.(type) {
	case nil:
		return append(b, "$-1\r\n"...)
	case simpleString:
		return append(append(append(b, '+'), v...), "\r\n"...)
	case *ReplyError:
		return append(append(append(b, '-'), v.msg...), "\r\n"...)
	case int:
		return append(strconv.AppendInt(append(b, ':'), int64(v), 10), "\r\n"...)
	case int64:
		return append(strconv.AppendInt(append(b, ':'), v, 10), "\r\n"...)
	case bool:
		if v {
			return append(b, ":1\r\n"...)
		}
		return append(b, ":0\r\n"...)
	case string:
		b = append(strconv.AppendInt(append(b, '$'), int64(len(v)), 10), "\r\n"...)
		return append(append(b, v...), "\r\n"...)
	case []any:
		b = append(strconv.AppendInt(append(b, '*'), int64(len(v)), 10), "\r\n"...)
		for _, item := range v {
			b = encode(b, item)
		}
		return b
	default:
		return fmt.Appendf(b, "-ERR fake: cannot encode %T\r\n", v)
	}
}

func atoi(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

func atof(s string) float64 {
	n, _ := strconv.ParseFloat(s, 64)
	return n
}

func fakeGet(f *Server, key, field string) (string, bool) {
	v, ok := f.DB[key][field]
	return v, ok
}

func fakeOnline(f *Server, sysKey string) bool {
	v, _ := fakeGet(f, sysKey, "status")
	return v == "online"
}

func hashTag(key string) string {
	open := strings.IndexByte(key, '{')
	if open < 0 {
		return key
	}
	closeIdx := strings.IndexByte(key[open+1:], '}')
	if closeIdx <= 0 {
		return key
	}
	return key[open+1 : open+1+closeIdx]
}

var crc16tab [256]uint16

func init() {
	for i := range crc16tab {
		sum := uint16(i) << 8
		for range 8 {
			if sum&0x8000 != 0 {
				sum = sum<<1 ^ 0x1021
			} else {
				sum <<= 1
			}
		}
		crc16tab[i] = sum
	}
}

func crc16(key string) uint16 {
	var sum uint16
	for i := range len(key) {
		sum = sum<<8 ^ crc16tab[(sum>>8)^uint16(key[i])&0x00ff]
	}
	return sum
}

func slot(key string) uint16 { return crc16(hashTag(key)) % (1 << 14) }

func sameSlot(a, b string) bool { return slot(a) == slot(b) }
