package redislua

import (
	"crypto/sha1"
	_ "embed"
	"encoding/hex"
	"fmt"
)

// Script is an embedded Lua program addressed by its SHA1, the same digest the
// server computes for EVALSHA.
type Script struct {
	Name string
	Src  string
	SHA  string
}

func newScript(name, src string) *Script {
	sum := sha1.Sum([]byte(src))
	return &Script{Name: name, Src: src, SHA: hex.EncodeToString(sum[:])}
}

//go:embed lua/offer_attempt.lua
var offerAttemptLua string

//go:embed lua/claim_attempt.lua
var claimAttemptLua string

//go:embed lua/renew_lease.lua
var renewLeaseLua string

//go:embed lua/complete_attempt.lua
var completeAttemptLua string

//go:embed lua/cancel_offered_attempt.lua
var cancelOfferedAttemptLua string

//go:embed lua/request_attempt_cancellation.lua
var requestAttemptCancellationLua string

//go:embed lua/append_attempt_logs.lua
var appendAttemptLogsLua string

//go:embed lua/heartbeat_system.lua
var heartbeatSystemLua string

//go:embed lua/reap_expired_leases.lua
var reapExpiredLeasesLua string

//go:embed lua/budget_reserve.lua
var budgetReserveLua string

//go:embed lua/budget_extend_reservation.lua
var budgetExtendReservationLua string

//go:embed lua/budget_protect_reservation.lua
var budgetProtectReservationLua string

//go:embed lua/budget_release.lua
var budgetReleaseLua string

//go:embed lua/budget_settle.lua
var budgetSettleLua string

//go:embed lua/reap_expired_reservations.lua
var reapExpiredReservationsLua string

// OfferAttempt creates an offered attempt on an online system.
var OfferAttempt = newScript("offer_attempt", offerAttemptLua)

// ClaimAttempt leases an offered attempt to an online system.
var ClaimAttempt = newScript("claim_attempt", claimAttemptLua)

// RenewLease extends a held lease and marks the attempt running.
var RenewLease = newScript("renew_lease", renewLeaseLua)

// CompleteAttempt settles a held lease into a terminal state.
var CompleteAttempt = newScript("complete_attempt", completeAttemptLua)

// CancelOfferedAttempt settles a never-claimed offer after canonical cancellation.
var CancelOfferedAttempt = newScript("cancel_offered_attempt", cancelOfferedAttemptLua)

// RequestAttemptCancellation durably records pending or active cancellation evidence in the pool slot.
var RequestAttemptCancellation = newScript("request_attempt_cancellation", requestAttemptCancellationLua)

// AppendAttemptLogs validates a held lease and appends monotonic log fields atomically.
var AppendAttemptLogs = newScript("append_attempt_logs", appendAttemptLogsLua)

// HeartbeatSystem projects live node capacity into the pool system hash.
var HeartbeatSystem = newScript("heartbeat_system", heartbeatSystemLua)

// ReapExpiredLeases fences off expired leases and marks them reconciling.
var ReapExpiredLeases = newScript("reap_expired_leases", reapExpiredLeasesLua)

// BudgetReserve atomically reserves budget units.
var BudgetReserve = newScript("budget_reserve", budgetReserveLua)

// BudgetExtendReservation monotonically extends a live reservation expiry.
var BudgetExtendReservation = newScript("budget_extend_reservation", budgetExtendReservationLua)

// BudgetProtectReservation monotonically extends expiry without activating ownership.
var BudgetProtectReservation = newScript("budget_protect_reservation", budgetProtectReservationLua)

// BudgetRelease idempotently releases a held reservation.
var BudgetRelease = newScript("budget_release", budgetReleaseLua)

// BudgetSettle settles a reservation at its actual cost.
var BudgetSettle = newScript("budget_settle", budgetSettleLua)

// ReapExpiredReservations releases reservations past their expiry.
var ReapExpiredReservations = newScript("reap_expired_reservations", reapExpiredReservationsLua)

//go:embed lua/enqueue_budget_action.lua
var enqueueBudgetActionLua string

//go:embed lua/ack_budget_action.lua
var ackBudgetActionLua string

//go:embed lua/ack_lifecycle_action.lua
var ackLifecycleActionLua string

//go:embed lua/retry_budget_action.lua
var retryBudgetActionLua string

//go:embed lua/retry_cancellation_action.lua
var retryCancellationActionLua string

//go:embed lua/ack_cancellation_action.lua
var ackCancellationActionLua string

// EnqueueBudgetAction publishes one durable pool reconciliation action.
var EnqueueBudgetAction = newScript("enqueue_budget_action", enqueueBudgetActionLua)

// AckBudgetAction acknowledges one completion-budget action.
var AckBudgetAction = newScript("ack_budget_action", ackBudgetActionLua)

// AckLifecycleAction acknowledges one active lifecycle projection action.
var AckLifecycleAction = newScript("ack_lifecycle_action", ackLifecycleActionLua)

// RetryBudgetAction defers one completion-settlement retry.
var RetryBudgetAction = newScript("retry_budget_action", retryBudgetActionLua)

// RetryCancellationAction defers one cancellation propagation retry.
var RetryCancellationAction = newScript("retry_cancellation_action", retryCancellationActionLua)

// AckCancellationAction removes fulfilled cancellation propagation work.
var AckCancellationAction = newScript("ack_cancellation_action", ackCancellationActionLua)

// Scripts lists every embedded script in a stable order.
var Scripts = []*Script{
	EnqueueBudgetAction,
	AckBudgetAction,
	AckLifecycleAction,
	RetryBudgetAction,
	RetryCancellationAction,
	AckCancellationAction,
	OfferAttempt,
	ClaimAttempt,
	RenewLease,
	CompleteAttempt,
	CancelOfferedAttempt,
	RequestAttemptCancellation,
	AppendAttemptLogs,
	HeartbeatSystem,
	ReapExpiredLeases,
	BudgetReserve,
	BudgetExtendReservation,
	BudgetProtectReservation,
	BudgetRelease,
	BudgetSettle,
	ReapExpiredReservations,
}

var scriptBySHA = func() map[string]*Script {
	bySHA := make(map[string]*Script, len(Scripts))
	for _, s := range Scripts {
		bySHA[s.SHA] = s
	}
	return bySHA
}()

// ScriptBySHA resolves a script by its server-side SHA1, or nil.
func ScriptBySHA(sha string) *Script { return scriptBySHA[sha] }

// MustScript resolves a script by name and panics on a typo; a compile-time
// guard for wiring mistakes, not a runtime lookup.
func MustScript(name string) *Script {
	for _, s := range Scripts {
		if s.Name == name {
			return s
		}
	}
	panic(fmt.Sprintf("redislua: unknown script %q", name))
}
