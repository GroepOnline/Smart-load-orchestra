package nodeapi

func mirrorControlJobBatchAdmission(_ *fakeServer, _, _ []string) (any, *replyError) {
	return nil, &replyError{msg: "ERR_BAD_INPUT"}
}
