package redisfake

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"
)

func TestScriptRegistryMirrors(t *testing.T) {
	if len(redisstore.Scripts) != 21 {
		t.Fatalf("len(redisstore.Scripts)=%d, want 21", len(redisstore.Scripts))
	}
	for _, s := range redisstore.Scripts {
		if scriptImpls[s.Name] == nil {
			t.Fatalf("no fake mirror registered for script %s", s.Name)
		}
		if shaToName[s.SHA] != s.Name {
			t.Fatalf("shaToName[%s]=%q, want %q", s.SHA, shaToName[s.SHA], s.Name)
		}
	}
	if len(redisstore.ControlScripts) != 37 {
		t.Fatalf("len(redisstore.ControlScripts)=%d, want 37", len(redisstore.ControlScripts))
	}
	for _, s := range redisstore.ControlScripts {
		if controlScriptImpls[s.Name] == nil {
			t.Fatalf("no fake mirror registered for control script %s", s.Name)
		}
		if scriptImpls[s.Name] == nil {
			t.Fatalf("control script %s missing from unified scriptImpls", s.Name)
		}
		if shaToName[s.SHA] != s.Name {
			t.Fatalf("shaToName[%s]=%q, want %q", s.SHA, shaToName[s.SHA], s.Name)
		}
	}
}

func TestServerStateHelpersAndHooks(t *testing.T) {
	s := NewServer(t)
	ctx := context.Background()
	client := NewClient(t, s.Addr())

	// Hash helpers
	s.SetHashField("h:1", "a", "1")
	if v, ok := s.HashField("h:1", "a"); !ok || v != "1" {
		t.Fatalf("HashField=%q,%v want 1,true", v, ok)
	}
	if key, ok := s.FindHashKey("h:", "a", "1"); !ok || key != "h:1" {
		t.Fatalf("FindHashKey=%q,%v want h:1,true", key, ok)
	}
	if _, ok := s.FindHashKey("missing:", "a", "1"); ok {
		t.Fatal("FindHashKey matched non-existent prefix")
	}
	s.DeleteHashField("h:1", "a")
	if _, ok := s.HashField("h:1", "a"); ok {
		t.Fatal("DeleteHashField did not delete field")
	}
	s.SetHash("h:2", map[string]string{"k": "v"})
	if v, ok := s.HashField("h:2", "k"); !ok || v != "v" {
		t.Fatalf("SetHash HashField=%q,%v want v,true", v, ok)
	}

	// ZSet helpers
	s.SetZSetScore("z:1", "m1", 10)
	s.SetZSetScore("z:1", "m2", 20)
	if score, ok := s.ZSetScore("z:1", "m1"); !ok || score != 10 {
		t.Fatalf("ZSetScore=%d,%v want 10,true", score, ok)
	}
	if got := s.ZSetLen("z:1"); got != 2 {
		t.Fatalf("ZSetLen=%d want 2", got)
	}
	s.DeleteZSetMember("z:1", "m1")
	if _, ok := s.ZSetScore("z:1", "m1"); ok {
		t.Fatal("DeleteZSetMember did not delete member")
	}

	// SCAN across hashes and zsets
	keys, cursor, err := client.Scan(ctx, 0, "h:*", 1).Result()
	if err != nil {
		t.Fatalf("SCAN: %v", err)
	}
	if len(keys) != 1 || cursor == 0 {
		t.Fatalf("first SCAN page keys=%v cursor=%d", keys, cursor)
	}
	more, nextCursor, err := client.Scan(ctx, cursor, "h:*", 10).Result()
	if err != nil || nextCursor != 0 || len(more) != 1 {
		t.Fatalf("second SCAN page keys=%v cursor=%d err=%v", more, nextCursor, err)
	}

	// DeleteKey
	s.DeleteKey("h:1")
	if _, ok := s.HashField("h:1", "a"); ok {
		t.Fatal("DeleteKey did not remove hash")
	}

	// TrackWrites
	writes := s.TrackWrites()
	if err := client.Set(ctx, "k:1", "v1", 0).Err(); err != nil {
		t.Fatalf("SET: %v", err)
	}
	if writes.Load() == 0 {
		t.Fatal("TrackWrites did not count SET")
	}

	// SetCommandError
	s.SetCommandError(func(args []string) error {
		if len(args) > 0 && strings.EqualFold(args[0], "GET") {
			return errors.New("ERR injected get failure")
		}
		return nil
	})
	if err := client.Get(ctx, "k:1").Err(); err == nil || !strings.Contains(err.Error(), "injected get failure") {
		t.Fatalf("GET err=%v, want injected error", err)
	}
	s.SetCommandError(nil)
	if val, err := client.Get(ctx, "k:1").Result(); err != nil || val != "v1" {
		t.Fatalf("GET after clear val=%q err=%v", val, err)
	}

	// SetOnCommandMutate
	s.SetOnCommandMutate(func(args []string, state *State) {
		if len(args) > 0 && strings.EqualFold(args[0], "PING") {
			state.SetHash("hook:h", map[string]string{"x": "1"})
			state.SetZSetScore("hook:z", "m", 42)
			state.DeleteZSetMember("hook:z", "m")
			state.DeleteKey("h:2")
		}
	})
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("PING: %v", err)
	}
	if v, ok := s.HashField("hook:h", "x"); !ok || v != "1" {
		t.Fatalf("SetOnCommandMutate hash=%q,%v", v, ok)
	}
	if _, ok := s.ZSetScore("hook:z", "m"); ok {
		t.Fatal("SetOnCommandMutate DeleteZSetMember failed")
	}
	s.SetOnCommandMutate(nil)

	// OverrideScript + restore + error reply
	restore := s.OverrideScript(redisstore.ClaimAttempt.SHA, func(_, _ []string) (any, error) {
		return nil, errors.New("ERR custom override")
	})
	if err := client.EvalSha(ctx, redisstore.ClaimAttempt.SHA, []string{"{p}:k"}).Err(); err == nil || !strings.Contains(err.Error(), "custom override") {
		t.Fatalf("OverrideScript err=%v", err)
	}
	restore()

	// FlushScripts + SetDropLoads + ScriptLoadCount
	s.FlushScripts()
	s.SetDropLoads(true)
	if err := client.ScriptLoad(ctx, redisstore.ClaimAttempt.Src).Err(); err != nil {
		t.Fatalf("SCRIPT LOAD: %v", err)
	}
	if got := s.ScriptLoadCount(redisstore.ClaimAttempt.SHA); got != 1 {
		t.Fatalf("ScriptLoadCount=%d want 1", got)
	}
	s.SetDropLoads(false)

	// WaitAOF hooks
	s.SetWaitAOF(func(local, replicas int, _ int64) []int64 {
		return []int64{int64(local), int64(replicas)}
	})
	if res, err := client.WaitAOF(ctx, 1, 0, time.Second).Result(); err != nil || len(res) != 2 || res[0] != 1 {
		t.Fatalf("WaitAOF res=%v err=%v", res, err)
	}
	s.SetWaitAOF(nil)
	s.SetFailWaitAOF(true)
	if err := client.WaitAOF(ctx, 1, 0, time.Second).Err(); err == nil {
		t.Fatal("expected WaitAOF error when failWaitAOF is true")
	}
	s.SetFailWaitAOF(false)

	// StreamEntries empty
	if entries := s.StreamEntries("missing:stream"); len(entries) != 0 {
		t.Fatalf("StreamEntries=%v want empty", entries)
	}
}
