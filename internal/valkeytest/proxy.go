package valkeytest

import (
	"bufio"
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/redis/go-redis/v9"
)

// Server wraps an isolated Valkey database behind a thin RESP2 TCP proxy that
// supports command observation, write counting, and fault injection.
type Server struct {
	upstream string
	db       int
	direct   *redis.Client
	ln       net.Listener
	addr     string

	mu           sync.Mutex
	loads        map[string]int
	onCommand    func(args []string)
	commandError func(args []string) error
	commandReply func(args []string) (any, bool)
	waitAOF      func(local, replicas int, timeoutMs int64) ([]int64, error)
	dropLoads    bool
}

func newProxyServer(upstream string, db int, direct *redis.Client) (*Server, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	s := &Server{
		upstream: upstream,
		db:       db,
		direct:   direct,
		ln:       ln,
		addr:     ln.Addr().String(),
		loads:    map[string]int{},
	}
	go s.serve()
	return s, nil
}

// Addr returns the TCP address of the RESP2 proxy.
func (s *Server) Addr() string { return s.addr }

// DirectClient returns a go-redis client connected directly to the isolated
// Valkey database, bypassing proxy hooks.
func (s *Server) DirectClient() *redis.Client { return s.direct }

// OnCommand registers a callback invoked before each client command is
// forwarded to Valkey.
func (s *Server) OnCommand(fn func(args []string)) {
	s.mu.Lock()
	s.onCommand = fn
	s.mu.Unlock()
}

// TrackWrites configures OnCommand to count mutating RESP2 commands and
// returns the atomic counter.
func (s *Server) TrackWrites() *atomic.Int64 {
	var count atomic.Int64
	s.OnCommand(func(args []string) {
		if len(args) == 0 {
			return
		}
		switch strings.ToUpper(args[0]) {
		case "SET", "DEL", "HSET", "HDEL", "HINCRBY", "ZADD", "ZREM", "EVALSHA", "EVAL", "PEXPIRE", "XADD":
			count.Add(1)
		}
	})
	return &count
}

// SetCommandError registers a hook that can inject a Redis error reply for
// matching commands instead of forwarding them to Valkey.
func (s *Server) SetCommandError(fn func(args []string) error) {
	s.mu.Lock()
	s.commandError = fn
	s.mu.Unlock()
}

// SetCommandReply registers a hook that can return a synthetic RESP2 reply for
// matching commands instead of forwarding them to Valkey.
func (s *Server) SetCommandReply(fn func(args []string) (any, bool)) {
	s.mu.Lock()
	s.commandReply = fn
	s.mu.Unlock()
}

// SetWaitAOF registers a custom handler for WAITAOF commands. Pass nil to
// restore direct forwarding to Valkey.
func (s *Server) SetWaitAOF(fn func(local, replicas int, timeoutMs int64) ([]int64, error)) {
	s.mu.Lock()
	s.waitAOF = fn
	s.mu.Unlock()
}

// SetDropLoads causes SCRIPT LOAD commands to return the script SHA without
// loading the script into Valkey, allowing tests to exercise NOSCRIPT retry
// exhaustion.
func (s *Server) SetDropLoads(drop bool) {
	s.mu.Lock()
	s.dropLoads = drop
	s.mu.Unlock()
}

// ScriptLoads returns the number of SCRIPT LOAD commands observed for sha.
func (s *Server) ScriptLoads(sha string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loads[sha]
}

func (s *Server) close() {
	_ = s.ln.Close()
}

func (s *Server) serve() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		go s.handleConn(conn)
	}
}

func (s *Server) dialUpstream() (net.Conn, *bufio.Reader, error) {
	up, err := net.Dial("tcp", s.upstream)
	if err != nil {
		return nil, nil, err
	}
	upReader := bufio.NewReader(up)
	if s.db != 0 {
		if err := writeCommand(up, []string{"SELECT", strconv.Itoa(s.db)}); err != nil {
			_ = up.Close()
			return nil, nil, err
		}
		if _, err := readRESPValue(upReader); err != nil {
			_ = up.Close()
			return nil, nil, err
		}
	}
	return up, upReader, nil
}

func (s *Server) handleConn(client net.Conn) {
	defer func() { _ = client.Close() }()
	up, upReader, err := s.dialUpstream()
	if err != nil {
		return
	}
	defer func() { _ = up.Close() }()

	clientReader := bufio.NewReader(client)
	for {
		args, err := readCommand(clientReader)
		if err != nil {
			return
		}
		if reply, handled := s.intercept(args); handled {
			if err := writeReply(client, reply); err != nil {
				return
			}
			continue
		}
		if err := writeCommand(up, args); err != nil {
			return
		}
		raw, err := readRESPValue(upReader)
		if err != nil {
			return
		}
		if _, err := client.Write(raw); err != nil {
			return
		}
	}
}

type respError struct{ msg string }

func (s *Server) intercept(args []string) (any, bool) {
	if len(args) == 0 {
		return respError{msg: "ERR empty command"}, true
	}
	cmd := strings.ToUpper(args[0])
	if cmd == "HELLO" {
		// Force go-redis to negotiate RESP2 so proxy framing stays uniform.
		return respError{msg: "ERR unknown command 'HELLO'"}, true
	}

	s.mu.Lock()
	onCmd := s.onCommand
	cmdErr := s.commandError
	cmdReply := s.commandReply
	waitAOF := s.waitAOF
	dropLoads := s.dropLoads
	s.mu.Unlock()

	if onCmd != nil {
		onCmd(args)
	}
	if cmd == "SCRIPT" && len(args) >= 3 && strings.EqualFold(args[1], "LOAD") {
		sum := sha1.Sum([]byte(args[2]))
		sha := hex.EncodeToString(sum[:])
		s.mu.Lock()
		s.loads[sha]++
		s.mu.Unlock()
		if dropLoads {
			return sha, true
		}
	}
	if cmdErr != nil {
		if err := cmdErr(args); err != nil {
			return respError{msg: err.Error()}, true
		}
	}
	if cmdReply != nil {
		if reply, ok := cmdReply(args); ok {
			return reply, true
		}
	}
	if cmd == "WAITAOF" && waitAOF != nil && len(args) >= 4 {
		return handleWaitAOF(args, waitAOF), true
	}
	return nil, false
}

func handleWaitAOF(args []string, fn func(local, replicas int, timeoutMs int64) ([]int64, error)) any {
	local, _ := strconv.Atoi(args[1])
	replicas, _ := strconv.Atoi(args[2])
	timeout, _ := strconv.ParseInt(args[3], 10, 64)
	res, err := fn(local, replicas, timeout)
	if err != nil {
		return respError{msg: err.Error()}
	}
	return res
}

func readCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("valkeytest: unexpected command prefix %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 {
		return nil, fmt.Errorf("valkeytest: invalid command length %q", line)
	}
	args := make([]string, 0, n)
	for range n {
		head, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		head = strings.TrimRight(head, "\r\n")
		if !strings.HasPrefix(head, "$") {
			return nil, fmt.Errorf("valkeytest: expected bulk head %q", head)
		}
		size, err := strconv.Atoi(head[1:])
		if err != nil || size < 0 {
			return nil, fmt.Errorf("valkeytest: invalid bulk size %q", head)
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:size]))
	}
	return args, nil
}

func writeCommand(w io.Writer, args []string) error {
	var b bytes.Buffer
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	_, err := w.Write(b.Bytes())
	return err
}

func readRESPValue(r *bufio.Reader) ([]byte, error) {
	var buf bytes.Buffer
	if err := readRESPInto(r, &buf); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func readRESPInto(r *bufio.Reader, out *bytes.Buffer) error {
	line, err := r.ReadBytes('\n')
	if err != nil {
		return err
	}
	if len(line) == 0 {
		return io.ErrUnexpectedEOF
	}
	out.Write(line)
	trimmed := strings.TrimRight(string(line[1:]), "\r\n")
	switch line[0] {
	case '+', '-', ':':
		return nil
	case '$':
		return readBulkPayload(r, out, trimmed)
	case '*':
		return readArrayPayload(r, out, trimmed)
	default:
		return fmt.Errorf("valkeytest: unsupported RESP prefix %q", line[0])
	}
}

func readBulkPayload(r *bufio.Reader, out *bytes.Buffer, lenStr string) error {
	n, err := strconv.Atoi(lenStr)
	if err != nil {
		return err
	}
	if n < 0 {
		return nil
	}
	payload := make([]byte, n+2)
	if _, err := io.ReadFull(r, payload); err != nil {
		return err
	}
	out.Write(payload)
	return nil
}

func readArrayPayload(r *bufio.Reader, out *bytes.Buffer, lenStr string) error {
	n, err := strconv.Atoi(lenStr)
	if err != nil {
		return err
	}
	for range n {
		if err := readRESPInto(r, out); err != nil {
			return err
		}
	}
	return nil
}

func writeReply(w io.Writer, v any) error {
	var b strings.Builder
	encodeReply(&b, v)
	_, err := io.WriteString(w, b.String())
	return err
}

func encodeReply(b *strings.Builder, v any) {
	switch v := v.(type) {
	case nil:
		b.WriteString("$-1\r\n")
	case respError:
		b.WriteString("-" + v.msg + "\r\n")
	case int:
		fmt.Fprintf(b, ":%d\r\n", v)
	case int64:
		fmt.Fprintf(b, ":%d\r\n", v)
	case string:
		fmt.Fprintf(b, "$%d\r\n%s\r\n", len(v), v)
	case []int64:
		fmt.Fprintf(b, "*%d\r\n", len(v))
		for _, item := range v {
			fmt.Fprintf(b, ":%d\r\n", item)
		}
	case []string:
		fmt.Fprintf(b, "*%d\r\n", len(v))
		for _, item := range v {
			fmt.Fprintf(b, "$%d\r\n%s\r\n", len(item), item)
		}
	case []any:
		fmt.Fprintf(b, "*%d\r\n", len(v))
		for _, item := range v {
			encodeReply(b, item)
		}
	default:
		panic(fmt.Sprintf("valkeytest: unsupported reply type %T", v))
	}
}
