package redisfake

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redislua"
)

func TestAllLuaScriptsHaveMirrors(t *testing.T) {
	if got := len(redislua.Scripts); got != 21 {
		t.Fatalf("len(redislua.Scripts) = %d, want 21", got)
	}
	if got := len(redislua.ControlScripts); got != 37 {
		t.Fatalf("len(redislua.ControlScripts) = %d, want 37", got)
	}
	srv := New(t)
	for _, s := range redislua.Scripts {
		if !HasMirror(s.Name) {
			t.Fatalf("missing mirror for core script %s", s.Name)
		}
		srv.mu.Lock()
		_, loaded := srv.scripts[s.SHA]
		srv.mu.Unlock()
		if !loaded {
			t.Fatalf("core script %s (%s) not preloaded", s.Name, s.SHA)
		}
	}
	for _, s := range redislua.ControlScripts {
		if !HasControlMirror(s.Name) || !HasMirror(s.Name) {
			t.Fatalf("missing mirror for control script %s", s.Name)
		}
		srv.mu.Lock()
		_, loaded := srv.scripts[s.SHA]
		srv.mu.Unlock()
		if !loaded {
			t.Fatalf("control script %s (%s) not preloaded", s.Name, s.SHA)
		}
	}
}

func sendRESP(t *testing.T, conn net.Conn, r *bufio.Reader, args ...string) string {
	t.Helper()
	var b strings.Builder
	fmt.Fprintf(&b, "*%d\r\n", len(args))
	for _, a := range args {
		fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(a), a)
	}
	if _, err := conn.Write([]byte(b.String())); err != nil {
		t.Fatal(err)
	}
	line, err := r.ReadString('\n')
	if err != nil {
		t.Fatal(err)
	}
	return line
}

func TestScanAndCommandError(t *testing.T) {
	srv := New(t)
	srv.HashSet("{tenant:t1}:conc:a", "holder", "j1")
	srv.HashSet("{tenant:t1}:conc:b", "holder", "j2")
	srv.ZSetSet("{tenant:t1}:conc:c", "m1", 10)
	srv.HashSet("{tenant:t1}:other", "k", "v")

	conn, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	r := bufio.NewReader(conn)

	if got := sendRESP(t, conn, r, "PING"); got != "+PONG\r\n" {
		t.Fatalf("PING = %q, want +PONG", got)
	}

	// SCAN page 1 with MATCH and COUNT 2.
	if got := sendRESP(t, conn, r, "SCAN", "0", "MATCH", "{tenant:t1}:conc:*", "COUNT", "2"); got != "*2\r\n" {
		t.Fatalf("SCAN header = %q, want *2", got)
	}
	// Read cursor bulk string + array of 2 keys.
	for range 7 {
		if _, err := r.ReadString('\n'); err != nil {
			t.Fatal(err)
		}
	}

	// Verify commandError hook intercepts commands.
	srv.SetCommandError(func(args []string) *ReplyError {
		if strings.EqualFold(args[0], "SCAN") {
			return ErrReply("ERR injected scan failure")
		}
		return nil
	})
	if got := sendRESP(t, conn, r, "SCAN", "0"); got != "-ERR injected scan failure\r\n" {
		t.Fatalf("injected SCAN error = %q, want -ERR injected scan failure", got)
	}
	srv.SetCommandError(nil)
}

func TestStateAccessorsAndHooks(t *testing.T) {
	srv := New(t)
	srv.HashSetAll("h1", map[string]string{"a": "1", "b": "2"})
	if v, ok := srv.HashGet("h1", "a"); !ok || v != "1" {
		t.Fatalf("HashGet(h1, a) = %q, %v", v, ok)
	}
	srv.HashDelete("h1", "b")
	if got := srv.HashCopy("h1"); len(got) != 1 || got["a"] != "1" {
		t.Fatalf("HashCopy(h1) = %v", got)
	}
	if k, ok := srv.FindHashKey(func(key string, fields map[string]string) bool {
		return key == "h1" && fields["a"] == "1"
	}); !ok || k != "h1" {
		t.Fatalf("FindHashKey = %q, %v", k, ok)
	}
	srv.DeleteKey("h1")
	if _, ok := srv.HashGet("h1", "a"); ok {
		t.Fatal("h1 still exists after DeleteKey")
	}

	srv.ZSetSet("z1", "m1", 42)
	if score, ok := srv.ZSetScore("z1", "m1"); !ok || score != 42 {
		t.Fatalf("ZSetScore = %d, %v", score, ok)
	}
	if cp := srv.ZSetCopy("z1"); cp["m1"] != 42 {
		t.Fatalf("ZSetCopy = %v", cp)
	}
	srv.ZSetDelete("z1", "m1")
	if _, ok := srv.ZSetScore("z1", "m1"); ok {
		t.Fatal("m1 still exists after ZSetDelete")
	}

	srv.Mutate(func(st *State) {
		st.SetHash("h2", map[string]string{"x": "y"})
		st.ZSet("z2")["m"] = 7
		st.DeleteKey("h2")
	})
	if score, ok := srv.ZSetScore("z2", "m"); !ok || score != 7 {
		t.Fatalf("Mutate ZSet = %d, %v", score, ok)
	}

	restore := srv.OverrideScript(redislua.ClaimAttempt.SHA, func(*Server, []string, []string) (any, *ReplyError) {
		return "overridden", nil
	})
	restore()
	if got := srv.StreamEntries("missing"); len(got) != 0 {
		t.Fatalf("StreamEntries(missing) = %v", got)
	}
}
