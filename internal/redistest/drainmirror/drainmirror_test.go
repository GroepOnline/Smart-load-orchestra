package drainmirror

import (
	"strings"
	"testing"
)

func newTestState() (State, map[string]map[string]string, map[string]map[string]int64) {
	hashes := map[string]map[string]string{}
	zsets := map[string]map[string]int64{}
	st := State{
		Hash: func(k string) map[string]string {
			if hashes[k] == nil {
				hashes[k] = map[string]string{}
			}
			return hashes[k]
		},
		ZSet: func(k string) map[string]int64 {
			if zsets[k] == nil {
				zsets[k] = map[string]int64{}
			}
			return zsets[k]
		},
		ZSetHas: func(k, m string) bool {
			_, ok := zsets[k][m]
			return ok
		},
		HashField: func(k, f string) (string, bool) {
			v, ok := hashes[k][f]
			return v, ok
		},
		ValidID: func(id string) bool { return id != "" && !strings.ContainsAny(id, "{}") },
		ShapeBase: func(key, suffix string) (string, bool) {
			if !strings.HasSuffix(key, suffix) {
				return "", false
			}
			return strings.TrimSuffix(key, suffix), true
		},
	}
	return st, hashes, zsets
}

func TestEvalControlSystemDrainingIndexPrune(t *testing.T) {
	t.Parallel()
	st, _, zsets := newTestState()
	base := "{tenant:ctl-system}"
	idx := base + ":idx:draining"
	st.ZSet(idx)["s_live"] = 100
	st.ZSet(idx)["s_stale"] = 100
	st.Hash(base + ":ent:s_live")["payload"] = `{"id":"s_live","status":"draining","drain_deadline_at":"2026-12-22T10:00:00Z"}`

	res, errCode := EvalControlSystemDrainingIndexPrune(st, []string{idx, base + ":ent:s_live", base + ":ent:s_stale"}, []string{"s_live", "s_stale"})
	if errCode != "" || res.(int64) != 1 {
		t.Fatalf("got (%v, %q), want (1, '')", res, errCode)
	}
	if _, ok := zsets[idx]["s_live"]; !ok {
		t.Fatal("s_live should remain")
	}
	if _, ok := zsets[idx]["s_stale"]; ok {
		t.Fatal("s_stale should be pruned")
	}
	if _, code := EvalControlSystemDrainingIndexPrune(st, []string{idx}, nil); code != "ERR_BAD_INPUT" {
		t.Fatalf("bad keys code=%q", code)
	}
}

func TestEvalReapDrainingSystemLeases(t *testing.T) {
	t.Parallel()
	st, _, zsets := newTestState()
	base := "{pool:p1}"
	keys := []string{
		base + ":ctr",
		base + ":leases",
		base + ":budget_actions",
		base + ":sys:s1",
		base + ":sys:s1:leases",
		base + ":att:a1",
		base + ":att:a2",
		base + ":att:a_stale",
		base + ":att:a_other",
	}
	st.Hash(base + ":ctr")["inflight"] = "1"
	st.Hash(base + ":ctr")["reserved:s1"] = "1"
	st.Hash(base + ":sys:s1")["status"] = "draining"
	st.ZSet(base + ":leases")["a1"] = 100
	st.ZSet(base + ":leases")["a2"] = 100
	st.ZSet(base + ":leases")["a_other"] = 100
	for _, id := range []string{"a1", "a2", "a_stale", "a_other"} {
		st.ZSet(base + ":sys:s1:leases")[id] = 100
	}
	st.Hash(base + ":att:a1")["sys"] = "s1"
	st.Hash(base + ":att:a1")["state"] = "offered"
	st.Hash(base + ":att:a1")["cancel_requested"] = "1"
	st.Hash(base + ":att:a1")["capacity_reserved"] = "1"
	st.Hash(base + ":att:a2")["sys"] = "s1"
	st.Hash(base + ":att:a2")["state"] = "running"
	st.Hash(base + ":att:a2")["budget_id"] = "b1"
	st.Hash(base + ":att:a_other")["sys"] = "s2"

	res, errCode := EvalReapDrainingSystemLeases(st, keys, []string{"500", "s1", "a1", "a2", "a_stale", "a_other"})
	if errCode != "" || len(res.([]any)) != 2 {
		t.Fatalf("got (%v, %q), want 2 reaped", res, errCode)
	}
	if len(zsets[base+":sys:s1:leases"]) != 0 {
		t.Fatalf("remaining sys leases=%v, want empty", zsets[base+":sys:s1:leases"])
	}
	if _, code := EvalReapDrainingSystemLeases(st, keys[:4], []string{"500", "s1"}); code != "ERR_BAD_INPUT" {
		t.Fatalf("short keys code=%q", code)
	}
}
