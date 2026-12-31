package domain

import "time"

// SyncProposal is the pending limit change returned by pricing sync and
// resolved by the approve/reject endpoints.
type SyncProposal struct {
	ID            string        `json:"id"`
	CurrentLimit  int64         `json:"current_limit"`
	ProposedLimit int64         `json:"proposed_limit"`
	Source        string        `json:"source"`
	ObservedAt    time.Time     `json:"observed_at"`
	State         ProposalState `json:"-"` // Internal FSM state; not part of the control API proposal.
}
