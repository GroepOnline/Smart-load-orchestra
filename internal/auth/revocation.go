package auth

import (
	"strings"
	"sync"
	"time"
)

type subjectRevocationEntry struct {
	revokedBefore time.Time
	suspended     bool
	expiresAt     time.Time
}

// SubjectRevocationList tracks subjects whose offline-verified JWTs must be
// rejected immediately upon receiving identity lifecycle webhooks (e.g.
// account.suspended, session.revoked, grant.revoked, group.membership_changed).
// It is safe for concurrent use.
type SubjectRevocationList struct {
	mu      sync.RWMutex
	entries map[string]subjectRevocationEntry
	ttl     time.Duration
	now     func() time.Time
}

// NewSubjectRevocationList creates a subject revocation list whose non-suspended
// revocation entries expire after ttl (typically VerifierConfig.MaxTokenTTL).
func NewSubjectRevocationList(ttl time.Duration, now func() time.Time) *SubjectRevocationList {
	if now == nil {
		now = time.Now
	}
	return &SubjectRevocationList{
		entries: make(map[string]subjectRevocationEntry),
		ttl:     ttl,
		now:     now,
	}
}

func (l *SubjectRevocationList) pruneLocked(now time.Time) {
	for sub, entry := range l.entries {
		if !entry.suspended && !entry.expiresAt.IsZero() && !now.Before(entry.expiresAt) {
			delete(l.entries, sub)
		}
	}
}

// Suspend marks sub as suspended and revokes all tokens issued at or before now.
// Suspended entries remain active until Resume is called.
func (l *SubjectRevocationList) Suspend(sub string) {
	sub = strings.TrimSpace(sub)
	if l == nil || sub == "" {
		return
	}
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pruneLocked(now)
	entry := l.entries[sub]
	entry.suspended = true
	if entry.revokedBefore.Before(now) {
		entry.revokedBefore = now
	}
	entry.expiresAt = time.Time{}
	l.entries[sub] = entry
}

// Resume clears the suspended state for sub so newly minted tokens (iat > revokedBefore)
// are accepted again, while keeping pre-suspension tokens rejected until ttl elapses.
func (l *SubjectRevocationList) Resume(sub string) {
	sub = strings.TrimSpace(sub)
	if l == nil || sub == "" {
		return
	}
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pruneLocked(now)
	entry, ok := l.entries[sub]
	if !ok {
		return
	}
	entry.suspended = false
	if l.ttl > 0 {
		entry.expiresAt = now.Add(l.ttl)
	} else {
		delete(l.entries, sub)
		return
	}
	l.entries[sub] = entry
}

// Revoke rejects all tokens for sub issued at or before now until ttl elapses.
func (l *SubjectRevocationList) Revoke(sub string) {
	sub = strings.TrimSpace(sub)
	if l == nil || sub == "" {
		return
	}
	now := l.now()
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pruneLocked(now)
	entry := l.entries[sub]
	if entry.revokedBefore.Before(now) {
		entry.revokedBefore = now
	}
	if !entry.suspended && l.ttl > 0 {
		entry.expiresAt = now.Add(l.ttl)
	}
	l.entries[sub] = entry
}

// IsRevoked reports whether a token for sub issued at issuedAt must be rejected.
func (l *SubjectRevocationList) IsRevoked(sub string, issuedAt time.Time) bool {
	sub = strings.TrimSpace(sub)
	if l == nil || sub == "" {
		return false
	}
	now := l.now()
	l.mu.RLock()
	entry, ok := l.entries[sub]
	l.mu.RUnlock()
	if !ok {
		return false
	}
	if entry.suspended {
		return true
	}
	if !entry.expiresAt.IsZero() && !now.Before(entry.expiresAt) {
		return false
	}
	// Fail closed at full precision: because JWT iat claims (RFC 7519 NumericDate)
	// have whole-second resolution, a token whose iat falls in the same second as
	// revokedBefore cannot be distinguished from one minted before the revocation
	// and must be rejected. Tokens minted in any subsequent second (iat > revokedBefore)
	// are accepted once a suspension is resumed.
	return !issuedAt.After(entry.revokedBefore)
}

// Revocations returns the Verifier's subject revocation list for wiring
// identity lifecycle webhook receivers.
func (v *Verifier) Revocations() *SubjectRevocationList {
	return v.revocations
}

// RevokeSubject immediately rejects offline JWTs for sub issued at or before now.
func (v *Verifier) RevokeSubject(sub string) {
	v.revocations.Revoke(sub)
}

// SuspendSubject immediately rejects all offline JWTs for sub until ResumeSubject is called.
func (v *Verifier) SuspendSubject(sub string) {
	v.revocations.Suspend(sub)
}

// ResumeSubject lifts a subject suspension while continuing to reject pre-suspension tokens.
func (v *Verifier) ResumeSubject(sub string) {
	v.revocations.Resume(sub)
}
