package telemetryapi

import "context"

type eventHubRing struct {
	ringHistoryScanned bool
	ringCoversPrefix   bool
	ringEvictedMaxID   string
	ring               []rawEvent
	ringHead           int
	ringLen            int
	ringIndex          map[string]uint64
	nextSeq            uint64
}

type eventHubReconcile struct {
	seenIDs         map[string]struct{}
	reconcileFloor  string
	reconcileCursor string
	arrivalSeq      int64
	arrivalPrimed   bool
	tailCursor      string
}

type eventHubPoller struct {
	pollerCancel   context.CancelFunc
	pollerDone     chan struct{}
	lastPollerDone chan struct{}
}

type eventHubPollLoop struct{ hub *eventHub }
type eventHubCatchup struct{ hub *eventHub }
