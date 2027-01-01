package redistest

import "strconv"

func mirrorReapDrainingSystemLeases(f *Server, keys, args []string) (any, *ReplyError) {
	n := len(keys) - 5
	if n < 0 || len(args) != n+2 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	now := atoi(args[0])
	sysID := args[1]
	base, ok := poolShapeBase(keys[1], ":leases")
	if !ok || !validID(sysID) || keys[0] != base+":ctr" || keys[2] != base+":budget_actions" || keys[3] != base+":sys:"+sysID || keys[4] != base+":sys:"+sysID+":leases" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	aids := args[2:]
	for i, aid := range aids {
		if !validID(aid) || keys[i+5] != base+":att:"+aid {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
	}
	if f.Hash(keys[3])["status"] != "draining" {
		return []any{}, nil
	}
	reaped := []any{}
	for i, aid := range aids {
		if reapOneDrainingLease(f, keys, keys[i+5], sysID, aid, now) {
			reaped = append(reaped, aid)
		}
	}
	return reaped, nil
}

func reapOneDrainingLease(f *Server, keys []string, attKey, sysID, aid string, now int64) bool {
	if _, ok := f.ZSets[keys[1]][aid]; !ok {
		delete(f.ZSet(keys[4]), aid)
		return false
	}
	att := f.Hash(attKey)
	if att["sys"] != sysID {
		delete(f.ZSet(keys[4]), aid)
		return false
	}
	oldState := att["state"]
	switch oldState {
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
		releaseDrainingCapacityReserved(f, keys[0], att, sysID)
		f.ZSet(keys[2])[aid] = now
		delete(f.ZSet(keys[1]), aid)
		delete(f.ZSet(keys[4]), aid)
		return true
	case "claimed", "running":
		ctr := f.Hash(keys[0])
		fence := atoi(ctr["seq"]) + 1
		ctr["seq"] = strconv.FormatInt(fence, 10)
		att["state"] = "reconciling"
		att["fence"] = strconv.FormatInt(fence, 10)
		att["reconciled_ms"] = strconv.FormatInt(now, 10)
		att["drain_reaped"] = "1"
		delete(att, "lease_exp")
		releaseDrainingCapacityReserved(f, keys[0], att, sysID)
		if atoi(ctr["inflight"]) > 0 {
			ctr["inflight"] = strconv.FormatInt(atoi(ctr["inflight"])-1, 10)
		}
		if att["budget_id"] != "" {
			att["budget_action"] = "release"
		}
		f.ZSet(keys[2])[aid] = now
		delete(f.ZSet(keys[1]), aid)
		delete(f.ZSet(keys[4]), aid)
		return true
	default:
		delete(f.ZSet(keys[4]), aid)
		return false
	}
}

func releaseDrainingCapacityReserved(f *Server, ctrKey string, att map[string]string, sysID string) {
	if att["capacity_reserved"] != "1" {
		return
	}
	ctr := f.Hash(ctrKey)
	reservedField := "reserved:" + sysID
	if atoi(ctr[reservedField]) > 0 {
		ctr[reservedField] = strconv.FormatInt(atoi(ctr[reservedField])-1, 10)
	}
	delete(att, "capacity_reserved")
}

func mirrorPoolSystemLeasesBackfillEntry(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 3 || len(args) != 2 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	aid := args[0]
	expectedSys := args[1]
	base, ok := poolShapeBase(keys[0], ":leases")
	if !ok || !validID(aid) || !validID(expectedSys) || keys[1] != base+":att:"+aid || keys[2] != base+":sys:"+expectedSys+":leases" {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	score, active := f.ZSets[keys[0]][aid]
	if !active {
		return int64(0), nil
	}
	att := f.DB[keys[1]]
	holder := att["sys"]
	if holder == "" {
		return int64(3), nil
	}
	switch att["state"] {
	case "succeeded", "failed", "cancelled", "reconciling":
		return int64(0), nil
	}
	if holder != expectedSys {
		return int64(2), nil
	}
	f.ZSet(keys[2])[aid] = score
	return int64(1), nil
}
