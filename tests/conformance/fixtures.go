package conformance

import (
	"strings"
	"time"
)

// Deterministic fixtures shared by the reference mock server and the suite.
// All identifiers satisfy the ULID patterns in api/openapi/node-v1.yaml
// (prefix + "_" + [0-7][0-9A-HJKMNP-TV-Z]{25}). They are fixed literals so a
// Rust or Go port of this suite addresses byte-identical resources.
const (
	// SysOnline is the canonical System.status == "online" node.
	SysOnline = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAV"
	// SysDraining / SysOffline / SysActive / SysPaused are systems whose
	// status must reject lease claim and renew. "offline" and "active" are
	// intentionally non-canonical spellings: the gate is an exact
	// status == "online" comparison, never a deny-list.
	SysDraining = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAW"
	SysOffline  = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAX"
	SysActive   = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAY"
	SysPaused   = "sys_01ARZ3NDEKTSV4RRFFQ69G5FAZ"
	// SysOther is a second online system used for subject-binding checks.
	SysOther = "sys_01ARZ3NDEKTSV4RRFFQ69G5FB0"
	// SysUnknown is well-formed but never provisioned; lookups must 404.
	SysUnknown = "sys_01ARZ3NDEKTSV4RRFFQ69G5FB2"
	// OtherSubject is the jwt.sub used by the wrong-subject token scenario.
	OtherSubject = "sys_01ARZ3NDEKTSV4RRFFQ69G5FB3"

	// Attempt identifiers seeded by the reference server.
	AttOffer1       = "att_01ARZ3NDEKTSV4RRFFQ69G5FC0" // offered @ SysOnline
	AttOffer2       = "att_01ARZ3NDEKTSV4RRFFQ69G5FC1" // offered @ SysOnline
	AttOffer3       = "att_01ARZ3NDEKTSV4RRFFQ69G5FC2" // offered @ SysOnline
	AttOfferDrain   = "att_01ARZ3NDEKTSV4RRFFQ69G5FC3" // offered @ SysDraining
	AttOfferOffline = "att_01ARZ3NDEKTSV4RRFFQ69G5FC4" // offered @ SysOffline
	AttOfferActive  = "att_01ARZ3NDEKTSV4RRFFQ69G5FC5" // offered @ SysActive
	AttOfferPaused  = "att_01ARZ3NDEKTSV4RRFFQ69G5FC6" // offered @ SysPaused
	AttOfferOther   = "att_01ARZ3NDEKTSV4RRFFQ69G5FC7" // offered @ SysOther
	AttRun          = "att_01ARZ3NDEKTSV4RRFFQ69G5FC8" // running @ SysOnline, fence 42
	AttRunDrain     = "att_01ARZ3NDEKTSV4RRFFQ69G5FC9" // running @ SysDraining, fence 7
	AttRunOffline   = "att_01ARZ3NDEKTSV4RRFFQ69G5FCA" // running @ SysOffline, fence 8
	AttRunActive    = "att_01ARZ3NDEKTSV4RRFFQ69G5FCB" // running @ SysActive, fence 9
	AttRunPaused    = "att_01ARZ3NDEKTSV4RRFFQ69G5FCC" // running @ SysPaused, fence 10
	AttRunOther     = "att_01ARZ3NDEKTSV4RRFFQ69G5FCD" // running @ SysOther, fence 21
	AttRecon        = "att_01ARZ3NDEKTSV4RRFFQ69G5FCE" // reconciling @ SysOnline, fence 11
	AttExpired      = "att_01ARZ3NDEKTSV4RRFFQ69G5FCF" // running @ SysOnline, expired lease, fence 13
	AttDone         = "att_01ARZ3NDEKTSV4RRFFQ69G5FD0" // succeeded @ SysOnline, fence 12

	// Fence tokens carried by the seeded running attempts.
	FenceRun      int64 = 42
	FenceRunDrain int64 = 7
	FenceRunOff   int64 = 8
	FenceRunAct   int64 = 9
	FenceRunPaus  int64 = 10
	FenceRunOth   int64 = 21
	FenceRecon    int64 = 11
	FenceExpired  int64 = 13
	FenceDone     int64 = 12

	// RegBound is an approved Registration bound to SysOnline.
	RegBound = "reg_01ARZ3NDEKTSV4RRFFQ69G5FD1"
	// RegUnknown is well-formed but never provisioned.
	RegUnknown = "reg_01ARZ3NDEKTSV4RRFFQ69G5FD2"
)

// MockEpoch is the fixed clock instant used by the reference server and the
// token minter. Fixed timestamps keep every response byte-deterministic.
var MockEpoch = time.Date(2026, 11, 24, 0, 0, 0, 0, time.UTC)

// MockEpochMillis is MockEpoch in Unix milliseconds for lease fields.
var MockEpochMillis = MockEpoch.UnixMilli()

// tail26 renders n as a 26-character Crockford base32 string, matching the
// [0-9A-HJKMNP-TV-Z] alphabet used by the entity ULID patterns.
func tail26(n uint64) string {
	const alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
	var buf [26]byte
	for i := len(buf) - 1; i >= 0; i-- {
		buf[i] = alphabet[n%32]
		n /= 32
	}
	return string(buf[:])
}

// Problem codes emitted by the reference server. Only ERR_FENCE_MISMATCH is
// contract-canonical (AGENTS.md §4); the rest are reference labels that a
// conforming implementation may rename as long as the HTTP status and the
// application/problem+json shape match.
const (
	CodeFenceMismatch       = "ERR_FENCE_MISMATCH"
	CodeUserAgent           = "ERR_USER_AGENT"
	CodeUnauthorized        = "ERR_UNAUTHORIZED"
	CodeSubjectMismatch     = "ERR_SUBJECT_MISMATCH"
	CodeSystemNotOnline     = "ERR_SYSTEM_NOT_ONLINE"
	CodeLeaseExpired        = "ERR_LEASE_EXPIRED"
	CodeStateConflict       = "ERR_STATE_CONFLICT"
	CodeIdempotencyConflict = "ERR_IDEMPOTENCY_CONFLICT"
	CodeNotFound            = "ERR_NOT_FOUND"
	CodeBadRequest          = "ERR_BAD_REQUEST"
	CodeUnprocessable       = "ERR_UNPROCESSABLE"
)

// userAgent is the mandatory outbound identity every suite request carries:
// chefgroep-exec-<component>/<version> per AGENTS.md §4.
const userAgent = "chefgroep-exec-conformance/1.0.0"

// validULIDTail reports whether s is a 26-char Crockford base32 tail whose
// first character is in [0-7], i.e. the shape after "<prefix>_".
func validULIDTail(s string) bool {
	if len(s) != 26 || s[0] > '7' {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'A' || c > 'Z') {
			return false
		}
		if strings.ContainsRune("ILOU", rune(c)) {
			return false
		}
	}
	return true
}
