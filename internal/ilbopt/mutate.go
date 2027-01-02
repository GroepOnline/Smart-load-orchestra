package ilbopt

import (
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilb"
	"github.com/GroepOnline/Smart-load-orchestra/internal/ilboptcore"
)

// FloatRange defines inclusive [Min, Max] bounds for a tunable float parameter.
type FloatRange = ilboptcore.FloatRange

// Int64Range defines inclusive [Min, Max] bounds for a tunable int64 parameter.
type Int64Range = ilboptcore.Int64Range

// SearchBounds constrains all tunable policy parameters during mutation.
type SearchBounds = ilboptcore.SearchBounds

// DefaultSearchBounds returns safe, validated search bounds loaded from
// configs/ilb-optimizer.json.
func DefaultSearchBounds() SearchBounds { return ilboptcore.DefaultSearchBounds() }

// ClonePolicy returns a deep copy of pol so mutations never alias maps.
func ClonePolicy(pol ilb.PolicyConfig) ilb.PolicyConfig { return ilboptcore.ClonePolicy(pol) }
