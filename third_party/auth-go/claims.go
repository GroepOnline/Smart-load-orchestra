package authgo

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode"
)

// MaxDelegationDepth is the maximum allowed nesting depth for RFC 8693 act claims
// (0-indexed: depth 0 is the outer act object, up to 4 nested act hops).
const MaxDelegationDepth = 4

// ErrMalformedClaim indicates a fail-closed rejection of a malformed cnf or act claim.
var ErrMalformedClaim = errors.New("authgo: malformed token claim")

// ActorClaim represents an RFC 8693 Section 4.1 delegated actor (`act`) claim chain.
type ActorClaim struct {
	Sub      string      `json:"sub"`
	ClientID string      `json:"client_id,omitempty"`
	Act      *ActorClaim `json:"act,omitempty"`
}

// Depth returns the 0-indexed nesting depth of the actor chain (0 for a single node).
func (a *ActorClaim) Depth() int {
	if a == nil {
		return 0
	}
	depth := 0
	for cur := a.Act; cur != nil; cur = cur.Act {
		depth++
	}
	return depth
}

// Clone returns a deep copy of the actor chain.
func (a *ActorClaim) Clone() *ActorClaim {
	if a == nil {
		return nil
	}
	return &ActorClaim{
		Sub:      a.Sub,
		ClientID: a.ClientID,
		Act:      a.Act.Clone(),
	}
}

// ParseConfirmationClaim enforces fail-closed RFC 7800/8705/9449 confirmation (`cnf`)
// claim parsing for a present cnf value. Only a JSON object containing a single
// non-empty, whitespace-free string "jkt" member is accepted.
func ParseConfirmationClaim(raw any) (string, error) {
	cnf, ok := raw.(map[string]any)
	if !ok || cnf == nil {
		return "", fmt.Errorf("%w: malformed cnf claim", ErrMalformedClaim)
	}
	if len(cnf) == 0 {
		return "", fmt.Errorf("%w: empty cnf claim", ErrMalformedClaim)
	}
	rawJKT, hasJKT := cnf["jkt"]
	if !hasJKT || len(cnf) != 1 {
		return "", fmt.Errorf("%w: unsupported cnf confirmation method", ErrMalformedClaim)
	}
	jkt, ok := rawJKT.(string)
	if !ok {
		return "", fmt.Errorf("%w: malformed cnf.jkt claim", ErrMalformedClaim)
	}
	if jkt == "" || strings.IndexFunc(jkt, unicode.IsSpace) >= 0 {
		return "", fmt.Errorf("%w: invalid cnf.jkt claim", ErrMalformedClaim)
	}
	return jkt, nil
}

// ParseConfirmationClaimJSON parses an optional raw JSON `cnf` field.
// When raw is empty (omitted), returns ("", nil). Any present value (including
// explicit JSON null) is validated fail-closed.
func ParseConfirmationClaimJSON(raw json.RawMessage) (string, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return "", nil
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return "", fmt.Errorf("%w: malformed cnf JSON", ErrMalformedClaim)
	}
	return ParseConfirmationClaim(decoded)
}

// ParseActClaim validates a present RFC 8693 `act` claim recursively up to
// MaxDelegationDepth (4). Fails closed on null, non-objects, missing/empty sub,
// invalid client_id, or chains exceeding MaxDelegationDepth.
func ParseActClaim(raw any) (*ActorClaim, error) {
	return parseActClaimDepth(raw, 0)
}

func parseActClaimDepth(raw any, depth int) (*ActorClaim, error) {
	if depth > MaxDelegationDepth {
		return nil, fmt.Errorf("%w: act delegation chain exceeds max depth %d", ErrMalformedClaim, MaxDelegationDepth)
	}
	obj, ok := raw.(map[string]any)
	if !ok || obj == nil {
		return nil, fmt.Errorf("%w: malformed act claim", ErrMalformedClaim)
	}
	rawSub, hasSub := obj["sub"]
	sub, ok := rawSub.(string)
	if !hasSub || !ok || strings.TrimSpace(sub) == "" {
		return nil, fmt.Errorf("%w: act claim missing non-empty sub", ErrMalformedClaim)
	}
	var clientID string
	if rawClientID, hasClientID := obj["client_id"]; hasClientID {
		cid, ok := rawClientID.(string)
		if !ok || strings.TrimSpace(cid) == "" {
			return nil, fmt.Errorf("%w: act claim has invalid client_id", ErrMalformedClaim)
		}
		clientID = cid
	}
	var nested *ActorClaim
	if rawNested, hasNested := obj["act"]; hasNested {
		var err error
		nested, err = parseActClaimDepth(rawNested, depth+1)
		if err != nil {
			return nil, err
		}
	}
	return &ActorClaim{
		Sub:      sub,
		ClientID: clientID,
		Act:      nested,
	}, nil
}

// ParseActClaimJSON parses an optional raw JSON `act` field.
// When raw is empty (omitted), returns (nil, nil). Any present value (including
// explicit JSON null) is validated fail-closed.
func ParseActClaimJSON(raw json.RawMessage) (*ActorClaim, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, nil
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return nil, fmt.Errorf("%w: malformed act JSON", ErrMalformedClaim)
	}
	return ParseActClaim(decoded)
}
