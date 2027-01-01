package redistest

import "github.com/GroepOnline/Smart-load-orchestra/internal/redistest/drainmirror"

// drainMirrorState adapts *Server's in-memory hash and sorted-set maps to
// drainmirror.State without introducing an import cycle between package
// redistest and its focused drainmirror child subpackage.
//
// Both mirrors operate strictly on same-slot Valkey key shapes:
//   - reap_draining_system_leases:
//     KEYS[1..5] = ctr, leases, budget_actions, sys, sys:leases; KEYS[6..] = att
//   - control_system_draining_index_prune:
//     KEYS[1] = {tenant:ctl-system}:idx:draining; KEYS[2..] = ent:<sid>
func drainMirrorState(f *Server) drainmirror.State {
	return drainmirror.State{
		Hash: f.Hash,
		ZSet: f.ZSet,
		ZSetHas: func(key, member string) bool {
			_, ok := f.ZSets[key][member]
			return ok
		},
		HashField: func(key, field string) (string, bool) {
			return fakeGet(f, key, field)
		},
		ValidID:   validID,
		ShapeBase: poolShapeBase,
	}
}

// mirrorReapDrainingSystemLeases evaluates the in-memory mirror of
// reap_draining_system_leases.lua against f. Active offered attempts settle as
// cancelled with drain_reaped=1, claimed/running attempts advance to a fresh
// fence in state reconciling, and stale members of KEYS[5] (missing from
// KEYS[2], owned by another system, or already terminal) are lazily pruned
// from {pool:<pid>}:sys:<sid>:leases without failing the batch.
func mirrorReapDrainingSystemLeases(f *Server, keys, args []string) (any, *ReplyError) {
	res, errCode := drainmirror.EvalReapDrainingSystemLeases(drainMirrorState(f), keys, args)
	if errCode != "" {
		return nil, ErrReply(errCode)
	}
	return res, nil
}

// mirrorControlSystemDrainingIndexPrune evaluates the in-memory mirror of
// control_system_draining_index_prune.lua against f.
func mirrorControlSystemDrainingIndexPrune(f *Server, keys, args []string) (any, *ReplyError) {
	res, errCode := drainmirror.EvalControlSystemDrainingIndexPrune(drainMirrorState(f), keys, args)
	if errCode != "" {
		return nil, ErrReply(errCode)
	}
	return res, nil
}
