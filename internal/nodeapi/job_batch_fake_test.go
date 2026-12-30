package nodeapi

import "github.com/GroepOnline/Smart-load-orchestra/internal/redisstore"

func init() {
	controlScriptImpls["control_job_batch_admission"] = mirrorControlJobBatchAdmission
	for _, s := range redisstore.ControlScripts {
		impl := controlScriptImpls[s.Name]
		if impl == nil {
			panic("redisstore: no fake mirror for control script " + s.Name)
		}
		shaToName[s.SHA] = s.Name
		scriptImpls[s.Name] = impl
	}
}

func mirrorControlJobBatchAdmission(_ *fakeServer, _, _ []string) (any, *replyError) {
	return nil, &replyError{msg: "ERR_BAD_INPUT"}
}
