package nodeapi

var _ = func() bool {
	controlScriptImpls["control_job_batch_admission"] = mirrorControlJobBatchAdmission
	return true
}()

func mirrorControlJobBatchAdmission(_ *fakeServer, _, _ []string) (any, *replyError) {
	return nil, &replyError{msg: "ERR_BAD_INPUT"}
}
