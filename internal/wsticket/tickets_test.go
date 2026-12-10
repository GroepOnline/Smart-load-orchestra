package wsticket

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
	"github.com/redis/go-redis/v9"
)

type testClock struct{}

func (testClock) Now() time.Time { return time.UnixMilli(1700000000000).UTC() }

type miniRedis struct {
	mu        sync.Mutex
	values    map[string]string
	getDelErr string
	ln        net.Listener
}

func newMiniRedis(t *testing.T) (*miniRedis, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	m := &miniRedis{values: map[string]string{}, ln: ln}
	go m.serve()
	return m, func() { _ = ln.Close() }
}

func readRESPLine(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r"), nil
}

func readRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := readRESPLine(r)
	if err != nil {
		return nil, err
	}
	if !strings.HasPrefix(line, "*") {
		return nil, io.ErrUnexpectedEOF
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		ln, err := readRESPLine(r)
		if err != nil || !strings.HasPrefix(ln, "$") {
			return nil, err
		}
		size, err := strconv.Atoi(ln[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		out = append(out, string(buf[:size]))
	}
	return out, nil
}

func (m *miniRedis) serve() {
	for {
		conn, err := m.ln.Accept()
		if err != nil {
			return
		}
		go m.conn(conn)
	}
}

func (m *miniRedis) conn(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	for {
		cmd, err := readRESPCommand(r)
		if err != nil {
			return
		}
		if len(cmd) == 0 {
			continue
		}
		switch strings.ToUpper(cmd[0]) {
		case "HELLO", "CLIENT":
			_, _ = conn.Write([]byte("-ERR unknown command\r\n"))
		case "SET":
			if len(cmd) < 3 {
				_, _ = conn.Write([]byte("-ERR bad SET\r\n"))
				continue
			}
			nx := false
			for _, arg := range cmd[3:] {
				if strings.EqualFold(arg, "NX") {
					nx = true
				}
			}
			m.mu.Lock()
			_, exists := m.values[cmd[1]]
			if nx && exists {
				m.mu.Unlock()
				_, _ = conn.Write([]byte("$-1\r\n"))
				continue
			}
			m.values[cmd[1]] = cmd[2]
			m.mu.Unlock()
			_, _ = conn.Write([]byte("+OK\r\n"))
		case "GETDEL":
			if len(cmd) != 2 {
				_, _ = conn.Write([]byte("-ERR bad GETDEL\r\n"))
				continue
			}
			m.mu.Lock()
			forcedErr := m.getDelErr
			value, ok := m.values[cmd[1]]
			if forcedErr == "" {
				delete(m.values, cmd[1])
			}
			m.mu.Unlock()
			if forcedErr != "" {
				_, _ = conn.Write([]byte("-" + forcedErr + "\r\n"))
				continue
			}
			if !ok {
				_, _ = conn.Write([]byte("$-1\r\n"))
				continue
			}
			_, _ = conn.Write([]byte("$" + strconv.Itoa(len(value)) + "\r\n" + value + "\r\n"))
		default:
			_, _ = conn.Write([]byte("+OK\r\n"))
		}
	}
}

func TestRedisTicketStoreIssueConsumeValidation(t *testing.T) {
	mini, closeMini := newMiniRedis(t)
	defer closeMini()
	client := redis.NewClient(&redis.Options{Addr: mini.ln.Addr().String(), Protocol: 2})
	defer func() { _ = client.Close() }()
	pin := redisstore.NewStandalonePin(client)
	store, err := NewRedisStore(pin, "telemetry-ws", testClock{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	rec, err := store.Issue(ctx, "tester", time.Minute)
	if err != nil || rec.Token == "" || rec.Subject != "tester" {
		t.Fatalf("issue %#v %v", rec, err)
	}
	got, err := store.Consume(ctx, rec.Token)
	if err != nil || got.Subject != "tester" {
		t.Fatalf("consume %#v %v", got, err)
	}
	if _, err := store.Consume(ctx, rec.Token); !errors.Is(err, ErrNotFound) {
		t.Fatalf("second consume %v", err)
	}
	if _, err := NewRedisStore(nil, "x", testClock{}); err == nil {
		t.Fatal("nil slots accepted")
	}
	if _, err := NewRedisStore(pin, "", testClock{}); err == nil {
		t.Fatal("empty tenant accepted")
	}
	if _, err := NewRedisStore(pin, "x", nil); err == nil {
		t.Fatal("nil clock accepted")
	}
	if _, err := store.Issue(ctx, "", time.Minute); err == nil {
		t.Fatal("empty subject accepted")
	}
}

func TestRedisTicketStoreConsumeErrorHandling(t *testing.T) {
	mini, closeMini := newMiniRedis(t)
	defer closeMini()
	client := redis.NewClient(&redis.Options{Addr: mini.ln.Addr().String(), Protocol: 2})
	defer func() { _ = client.Close() }()
	pin := redisstore.NewStandalonePin(client)
	store, err := NewRedisStore(pin, "telemetry-ws", testClock{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := store.Consume(ctx, "missing-ticket"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing ticket err=%v, want ErrNotFound", err)
	}
	mini.mu.Lock()
	mini.getDelErr = "NOPERM this user has no permissions to run the 'getdel' command"
	mini.mu.Unlock()
	_, err = store.Consume(ctx, "any-ticket")
	if err == nil {
		t.Fatal("expected NOPERM error, got nil")
	}
	if errors.Is(err, ErrNotFound) {
		t.Fatalf("NOPERM error must not map to ErrNotFound: %v", err)
	}
	if !strings.Contains(err.Error(), "NOPERM") {
		t.Fatalf("expected wrapped NOPERM error, got %v", err)
	}
}
