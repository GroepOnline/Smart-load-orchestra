package nodeapi

func init() {
	controlScriptImpls["control_event_trigger_create_lifecycle"] = mirrorNodeEventTriggerNoop
	controlScriptImpls["control_event_trigger_save"] = mirrorNodeEventTriggerNoop
	controlScriptImpls["control_event_trigger_save_journal"] = mirrorNodeEventTriggerNoop
	controlScriptImpls["control_event_trigger_remove"] = mirrorNodeEventTriggerNoop
	controlScriptImpls["control_event_trigger_remove_journal"] = mirrorNodeEventTriggerNoop
	controlScriptImpls["control_event_trigger_enabled_index_prune"] = mirrorNodeEventTriggerNoop
	controlScriptImpls["control_event_trigger_index_backfill_entry"] = mirrorNodeEventTriggerNoop
	controlScriptImpls["control_event_trigger_index_backfill_complete"] = mirrorNodeEventTriggerBackfillComplete
}

func mirrorNodeEventTriggerNoop(_ *fakeServer, _, _ []string) (any, *replyError) {
	return int64(1), nil
}

func mirrorNodeEventTriggerBackfillComplete(f *fakeServer, keys, _ []string) (any, *replyError) {
	if len(keys) != 1 {
		return nil, errReply("ERR_BAD_INPUT")
	}
	f.hash(keys[0])["__str__"] = "1"
	return int64(1), nil
}
