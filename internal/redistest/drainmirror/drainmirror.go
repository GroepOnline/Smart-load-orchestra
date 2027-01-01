package drainmirror

import (
	"encoding/json"
	"strconv"
	"strings"
)

// State provides minimal access to the fake Valkey server's hashes and zsets
// without creating an import cycle with package redistest.
type State struct {
	Hash      func(key string) map[string]string
	ZSet      func(key string) map[string]int64
	ZSetHas   func(key, member string) bool
	HashField func(key, field string) (string, bool)
	ValidID   func(id string) bool
	ShapeBase func(key, suffix string) (string, bool)
}

// EvalControlSystemDrainingIndexPrune mirrors control_system_draining_index_prune.lua.
func EvalControlSystemDrainingIndexPrune(st State, keys, args []string) (any, string) {
	if len(keys) < 2 || len(args) != len(keys)-1 {
		return nil, "ERR_BAD_INPUT"
	}
	base, ok := st.ShapeBase(keys[0], ":idx:draining")
	if !ok {
		return nil, "ERR_BAD_INPUT"
	}
	for i := 1; i < len(keys); i++ {
		id := args[i-1]
		if id == "" || keys[i] != base+":ent:"+id {
			return nil, "ERR_BAD_INPUT"
		}
	}
	var pruned int64
	z := st.ZSet(keys[0])
	for i := 1; i < len(keys); i++ {
		id := args[i-1]
		if systemEntityIsDraining(st, keys[i], id) {
			continue
		}
		if _, present := z[id]; present {
			delete(z, id)
			pruned++
		}
	}
	return pruned, ""
}

func systemEntityIsDraining(st State, key, id string) bool {
	raw, exists := st.HashField(key, "payload")
	if !exists || raw == "" {
		return false
	}
	var decoded struct {
		ID              string `json:"id"`
		Status          string `json:"status"`
		DrainDeadlineAt string `json:"drain_deadline_at"`
	}
	return json.Unmarshal([]byte(raw), &decoded) == nil &&
		decoded.ID == id &&
		decoded.Status == "draining" &&
		decoded.DrainDeadlineAt != ""
}

// EvalReapDrainingSystemLeases mirrors reap_draining_system_leases.lua.
func EvalReapDrainingSystemLeases(st State, keys, args []string) (any, string) {
	n := len(keys) - 5
	if n < 0 || len(args) != n+2 {
		return nil, "ERR_BAD_INPUT"
	}
	now := atoi(args[0])
	sysID := args[1]
	base, ok := st.ShapeBase(keys[1], ":leases")
	if !ok || !st.ValidID(sysID) || keys[0] != base+":ctr" || keys[2] != base+":budget_actions" || keys[3] != base+":sys:"+sysID || keys[4] != base+":sys:"+sysID+":leases" {
		return nil, "ERR_BAD_INPUT"
	}
	attKeys := keys[5:]
	aids := args[2:]
	for i, aid := range aids {
		if !st.ValidID(aid) || attKeys[i] != base+":att:"+aid {
			return nil, "ERR_BAD_INPUT"
		}
	}
	if st.Hash(keys[3])["status"] != "draining" {
		return []any{}, ""
	}
	reaped := []any{}
	for i, aid := range aids {
		if reapOneDrainingLease(st, keys, attKeys[i], sysID, aid, now) {
			reaped = append(reaped, aid)
		}
	}
	return reaped, ""
}

func reapOneDrainingLease(st State, keys []string, attKey, sysID, aid string, now int64) bool {
	if !st.ZSetHas(keys[1], aid) {
		delete(st.ZSet(keys[4]), aid)
		return false
	}
	att := st.Hash(attKey)
	if att["sys"] != sysID {
		delete(st.ZSet(keys[4]), aid)
		return false
	}
	switch att["state"] {
	case "offered":
		outcomeClass := "evicted"
		if att["cancel_requested"] == "1" {
			outcomeClass = "cancelled"
		}
		att["state"] = "cancelled"
		att["completed_ms"] = strconv.FormatInt(now, 10)
		att["outcome_reason"] = "drain_deadline_exceeded"
		att["outcome_class"] = outcomeClass
		att["measured_usage"] = "0"
		att["drain_reaped"] = "1"
		att["budget_action"] = "release"
		att["revision"] = strconv.FormatInt(atoi(att["revision"])+1, 10)
		delete(att, "lease_exp")
		releaseDrainingCapacityReserved(st, keys[0], att, sysID)
		st.ZSet(keys[2])[aid] = now
		delete(st.ZSet(keys[1]), aid)
		delete(st.ZSet(keys[4]), aid)
		return true
	case "claimed", "running":
		ctr := st.Hash(keys[0])
		fence := atoi(ctr["seq"]) + 1
		ctr["seq"] = strconv.FormatInt(fence, 10)
		att["state"] = "reconciling"
		att["fence"] = strconv.FormatInt(fence, 10)
		att["reconciled_ms"] = strconv.FormatInt(now, 10)
		att["drain_reaped"] = "1"
		delete(att, "lease_exp")
		releaseDrainingCapacityReserved(st, keys[0], att, sysID)
		if atoi(ctr["inflight"]) > 0 {
			ctr["inflight"] = strconv.FormatInt(atoi(ctr["inflight"])-1, 10)
		}
		if att["budget_id"] != "" {
			att["budget_action"] = "release"
		}
		st.ZSet(keys[2])[aid] = now
		delete(st.ZSet(keys[1]), aid)
		delete(st.ZSet(keys[4]), aid)
		return true
	default:
		delete(st.ZSet(keys[4]), aid)
		return false
	}
}

func releaseDrainingCapacityReserved(st State, ctrKey string, att map[string]string, sysID string) {
	if att["capacity_reserved"] != "1" {
		return
	}
	ctr := st.Hash(ctrKey)
	reservedField := "reserved:" + sysID
	if atoi(ctr[reservedField]) > 0 {
		ctr[reservedField] = strconv.FormatInt(atoi(ctr[reservedField])-1, 10)
	}
	delete(att, "capacity_reserved")
}

func atoi(s string) int64 {
	v, _ := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
	return v
}
