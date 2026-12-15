package redisstore

import "github.com/GroepOnline/Smart-load-orchestra/internal/redislua"

// Script is an embedded Lua program addressed by its SHA1, the same digest the
// server computes for EVALSHA.
type Script = redislua.Script

// OfferAttempt creates an offered attempt on an online system.
var OfferAttempt = redislua.OfferAttempt

// ClaimAttempt leases an offered attempt to an online system.
var ClaimAttempt = redislua.ClaimAttempt

// RenewLease extends a held lease and marks the attempt running.
var RenewLease = redislua.RenewLease

// CompleteAttempt settles a held lease into a terminal state.
var CompleteAttempt = redislua.CompleteAttempt

// CancelOfferedAttempt settles a never-claimed offer after canonical cancellation.
var CancelOfferedAttempt = redislua.CancelOfferedAttempt

// RequestAttemptCancellation durably records pending or active cancellation evidence in the pool slot.
var RequestAttemptCancellation = redislua.RequestAttemptCancellation

// AppendAttemptLogs validates a held lease and appends monotonic log fields atomically.
var AppendAttemptLogs = redislua.AppendAttemptLogs

// HeartbeatSystem projects live node capacity into the pool system hash.
var HeartbeatSystem = redislua.HeartbeatSystem

// ReapExpiredLeases fences off expired leases and marks them reconciling.
var ReapExpiredLeases = redislua.ReapExpiredLeases

// BudgetReserve atomically reserves budget units.
var BudgetReserve = redislua.BudgetReserve

// BudgetExtendReservation monotonically extends a live reservation expiry.
var BudgetExtendReservation = redislua.BudgetExtendReservation

// BudgetProtectReservation monotonically extends expiry without activating ownership.
var BudgetProtectReservation = redislua.BudgetProtectReservation

// BudgetRelease idempotently releases a held reservation.
var BudgetRelease = redislua.BudgetRelease

// BudgetSettle settles a reservation at its actual cost.
var BudgetSettle = redislua.BudgetSettle

// ReapExpiredReservations releases reservations past their expiry.
var ReapExpiredReservations = redislua.ReapExpiredReservations

var (
	enqueueBudgetAction     = redislua.EnqueueBudgetAction
	ackBudgetAction         = redislua.AckBudgetAction
	ackLifecycleAction      = redislua.AckLifecycleAction
	retryBudgetAction       = redislua.RetryBudgetAction
	retryCancellationAction = redislua.RetryCancellationAction
	ackCancellationAction   = redislua.AckCancellationAction
)

// Scripts lists every embedded script in a stable order.
var Scripts = redislua.Scripts

// ScriptBySHA resolves a script by its server-side SHA1, or nil.
func ScriptBySHA(sha string) *Script { return redislua.ScriptBySHA(sha) }

// MustScript resolves a script by name and panics on a typo; a compile-time
// guard for wiring mistakes, not a runtime lookup.
func MustScript(name string) *Script { return redislua.MustScript(name) }
