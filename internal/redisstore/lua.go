package redisstore

import (
	"crypto/sha1" //nolint:gosec // Redis EVALSHA protocol requires SHA-1 script digest
	_ "embed"
	"encoding/hex"
	"fmt"
	"strings"
)

// Script is an embedded Lua program addressed by its SHA1, the same digest the
// server computes for EVALSHA.
type Script struct {
	Name string
	Src  string
	SHA  string
}

func newScript(name, src string) *Script {
	sum := sha1.Sum([]byte(src)) //nolint:gosec // Redis EVALSHA protocol requires SHA-1 script digest
	return &Script{Name: name, Src: src, SHA: hex.EncodeToString(sum[:])}
}

func composeLua(src string, helpers ...string) string {
	if len(helpers) == 0 {
		return src
	}
	var b strings.Builder
	for _, h := range helpers {
		b.WriteString(strings.TrimRight(h, "\n"))
		b.WriteString("\n\n")
	}
	b.WriteString(src)
	return b.String()
}

//go:embed lua/lib/strip_suffix.lua
var luaLibStripSuffix string

//go:embed lua/lib/decode_pending.lua
var luaLibDecodePending string

//go:embed lua/lib/remove_pending.lua
var luaLibRemovePending string

//go:embed lua/lib/valid_repo_or_none.lua
var luaLibValidRepoOrNone string

//go:embed lua/lib/valid_sha256_or_none.lua
var luaLibValidSHA256OrNone string

//go:embed lua/lib/valid_state_or_none.lua
var luaLibValidStateOrNone string

//go:embed lua/lib/normalize_utc_ts.lua
var luaLibNormalizeUTCTS string

//go:embed lua/lib/valid_class.lua
var luaLibValidClass string

//go:embed lua/lib/extract_consumed_token.lua
var luaLibExtractConsumedToken string

//go:embed lua/lib/has_prefix.lua
var luaLibHasPrefix string

//go:embed lua/lib/concurrency_identity.lua
var luaLibConcurrencyIdentity string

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

//go:embed lua/pool_system_assign_cas.lua
var poolSystemAssignCASLua string

//go:embed lua/pool_system_outcome_cas.lua
var poolSystemOutcomeCASLua string

//go:embed lua/reap_expired_leases.lua
var reapExpiredLeasesLua string

//go:embed lua/reap_draining_system_leases.lua
var reapDrainingSystemLeasesLua string

//go:embed lua/pool_system_leases_backfill_entry.lua
var poolSystemLeasesBackfillEntryLua string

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
var OfferAttempt = newScript("offer_attempt", composeLua(offerAttemptLua, luaLibStripSuffix))

// ClaimAttempt leases an offered attempt to an online system.
var ClaimAttempt = newScript("claim_attempt", composeLua(claimAttemptLua, luaLibStripSuffix))

// RenewLease extends a held lease and marks the attempt running.
var RenewLease = newScript("renew_lease", composeLua(renewLeaseLua, luaLibStripSuffix))

// CompleteAttempt settles a held lease into a terminal state.
var CompleteAttempt = newScript("complete_attempt", composeLua(completeAttemptLua, luaLibStripSuffix))

// CancelOfferedAttempt settles a never-claimed offer after canonical cancellation.
var CancelOfferedAttempt = newScript("cancel_offered_attempt", composeLua(cancelOfferedAttemptLua, luaLibStripSuffix))

// RequestAttemptCancellation durably records pending or active cancellation evidence in the pool slot.
var RequestAttemptCancellation = newScript("request_attempt_cancellation", composeLua(requestAttemptCancellationLua, luaLibStripSuffix))

// AppendAttemptLogs validates a held lease and appends monotonic log fields atomically.
var AppendAttemptLogs = newScript("append_attempt_logs", composeLua(appendAttemptLogsLua, luaLibStripSuffix))

// HeartbeatSystem projects live node capacity into the pool system hash.
var HeartbeatSystem = newScript("heartbeat_system", heartbeatSystemLua)

// PoolSystemAssignCAS atomically commits an ILB assignment learning update via learn_ver CAS.
var PoolSystemAssignCAS = newScript("pool_system_assign_cas", poolSystemAssignCASLua)

// PoolSystemOutcomeCAS atomically commits an ILB outcome learning update via learn_ver CAS.
var PoolSystemOutcomeCAS = newScript("pool_system_outcome_cas", poolSystemOutcomeCASLua)

// ReapExpiredLeases fences off expired leases and marks them reconciling.
var ReapExpiredLeases = newScript("reap_expired_leases", composeLua(reapExpiredLeasesLua, luaLibStripSuffix))

// ReapDrainingSystemLeases fences off active leases held by a draining system past its drain deadline.
var ReapDrainingSystemLeases = newScript("reap_draining_system_leases", composeLua(reapDrainingSystemLeasesLua, luaLibStripSuffix))

// PoolSystemLeasesBackfillEntry atomically revalidates an active lease's live
// membership, score, and holder before indexing it into {pool:<pid>}:sys:<sid>:leases.
var PoolSystemLeasesBackfillEntry = newScript("pool_system_leases_backfill_entry", composeLua(poolSystemLeasesBackfillEntryLua, luaLibStripSuffix))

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

//go:embed lua/cleanup_cancellation_placeholder.lua
var cleanupCancellationPlaceholderLua string

var enqueueBudgetAction = newScript("enqueue_budget_action", enqueueBudgetActionLua)
var ackBudgetAction = newScript("ack_budget_action", ackBudgetActionLua)
var ackLifecycleAction = newScript("ack_lifecycle_action", composeLua(ackLifecycleActionLua, luaLibStripSuffix))
var retryBudgetAction = newScript("retry_budget_action", retryBudgetActionLua)
var retryCancellationAction = newScript("retry_cancellation_action", retryCancellationActionLua)
var ackCancellationAction = newScript("ack_cancellation_action", ackCancellationActionLua)
var cleanupCancellationPlaceholder = newScript("cleanup_cancellation_placeholder", composeLua(cleanupCancellationPlaceholderLua, luaLibStripSuffix))

// Scripts lists every embedded script in a stable order.
var Scripts = []*Script{
	enqueueBudgetAction,
	ackBudgetAction,
	ackLifecycleAction,
	retryBudgetAction,
	retryCancellationAction,
	ackCancellationAction,
	cleanupCancellationPlaceholder,
	OfferAttempt,
	ClaimAttempt,
	RenewLease,
	CompleteAttempt,
	CancelOfferedAttempt,
	RequestAttemptCancellation,
	AppendAttemptLogs,
	HeartbeatSystem,
	PoolSystemAssignCAS,
	PoolSystemOutcomeCAS,
	ReapExpiredLeases,
	ReapDrainingSystemLeases,
	PoolSystemLeasesBackfillEntry,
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
	panic(fmt.Sprintf("redisstore: unknown script %q", name))
}
