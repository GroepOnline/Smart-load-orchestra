package nodeapi

func mirrorControlJobBatchCreate(_ *fakeServer, _, _ []string) (any, *replyError) {
	return nil, errReply("ERR_NOT_IMPLEMENTED")
}
