package redislua

// JobConcurrencyPendingEntry is one FIFO waiting occupant of a workflow
// concurrency group. The ordering is maintained atomically inside the control
// slot; external callers must treat it as read-only evidence.
type JobConcurrencyPendingEntry struct {
	ID      string `json:"id"`
	SinceMS int64  `json:"since_ms"`
}
