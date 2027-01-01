package domain

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// EntityKind names one of the 22 schema-bound domain kinds. The value equals
// the schema file stem in schemas/<kind>.schema.json.
type EntityKind string

const (
	KindAdapterType        EntityKind = "adapter-type"
	KindApproval           EntityKind = "approval"
	KindAttempt            EntityKind = "attempt"
	KindBudget             EntityKind = "budget"
	KindCacheStore         EntityKind = "cache-store"
	KindDecisionTrace      EntityKind = "decision-trace"
	KindEvent              EntityKind = "event"
	KindEventTrigger       EntityKind = "event-trigger"
	KindExclusiveLease     EntityKind = "exclusive-lease"
	KindExecutionProfile   EntityKind = "execution-profile"
	KindJob                EntityKind = "job"
	KindPlatformPolicy     EntityKind = "platform-policy"
	KindPool               EntityKind = "pool"
	KindRateCard           EntityKind = "rate-card"
	KindRegistration       EntityKind = "registration"
	KindRule               EntityKind = "rule"
	KindSchedule           EntityKind = "schedule"
	KindSecretRef          EntityKind = "secret-ref"
	KindSource             EntityKind = "source"
	KindSystem             EntityKind = "system"
	KindTenantQuota        EntityKind = "tenant-quota"
	KindWebhookDestination EntityKind = "webhook-destination"
)

// kindPrefix maps each entity kind to its fixed ULID text prefix. The prefixes
// mirror the ^<prefix>_[0-7][0-9A-HJKMNP-TV-Z]{25}$ patterns in the schemas.
var kindPrefix = map[EntityKind]string{
	KindAdapterType:        "adt",
	KindApproval:           "apr",
	KindAttempt:            "att",
	KindBudget:             "bud",
	KindCacheStore:         "csh",
	KindDecisionTrace:      "trc",
	KindEvent:              "evt",
	KindEventTrigger:       "trg",
	KindExclusiveLease:     "exl",
	KindExecutionProfile:   "prf",
	KindJob:                "job",
	KindPlatformPolicy:     "pol",
	KindPool:               "polp",
	KindRateCard:           "prc",
	KindRegistration:       "reg",
	KindRule:               "rul",
	KindSchedule:           "sch",
	KindSecretRef:          "sec",
	KindSource:             "src",
	KindSystem:             "sys",
	KindTenantQuota:        "qta",
	KindWebhookDestination: "sub",
}

var prefixToKind = func() map[string]EntityKind {
	m := make(map[string]EntityKind, len(kindPrefix))
	for kind, prefix := range kindPrefix {
		m[prefix] = kind
	}
	return m
}()

// EntityKinds returns all 22 kinds in schema-filename order.
func EntityKinds() []EntityKind {
	return []EntityKind{
		KindAdapterType, KindApproval, KindAttempt, KindBudget, KindCacheStore,
		KindDecisionTrace, KindEvent, KindEventTrigger, KindExclusiveLease, KindExecutionProfile,
		KindJob, KindPlatformPolicy, KindPool, KindRateCard, KindRegistration,
		KindRule, KindSchedule, KindSecretRef, KindSource, KindSystem,
		KindTenantQuota, KindWebhookDestination,
	}
}

// Valid reports whether kind is one of the 22 schema-bound kinds.
func (k EntityKind) Valid() bool {
	return k.Prefix() != ""
}

// Prefix returns the fixed ULID text prefix of the kind (e.g. "polp" for Pool).
func (k EntityKind) Prefix() string {
	if len(k) == 0 {
		return ""
	}
	if k[0] < 'p' {
		return k.prefixAM()
	}
	return k.prefixPZ()
}

func (k EntityKind) prefixAM() string {
	switch k {
	case KindAdapterType:
		return "adt"
	case KindApproval:
		return "apr"
	case KindAttempt:
		return "att"
	case KindBudget:
		return "bud"
	case KindCacheStore:
		return "csh"
	case KindDecisionTrace:
		return "trc"
	case KindEvent:
		return "evt"
	case KindEventTrigger:
		return "trg"
	case KindExclusiveLease:
		return "exl"
	case KindExecutionProfile:
		return "prf"
	case KindJob:
		return "job"
	default:
		return ""
	}
}

func (k EntityKind) prefixPZ() string {
	switch k {
	case KindPlatformPolicy:
		return "pol"
	case KindPool:
		return "polp"
	case KindRateCard:
		return "prc"
	case KindRegistration:
		return "reg"
	case KindRule:
		return "rul"
	case KindSchedule:
		return "sch"
	case KindSecretRef:
		return "sec"
	case KindSource:
		return "src"
	case KindSystem:
		return "sys"
	case KindTenantQuota:
		return "qta"
	case KindWebhookDestination:
		return "sub"
	default:
		return ""
	}
}

// SchemaName returns the schema file stem (identical to the kind value).
func (k EntityKind) SchemaName() string { return string(k) }

// KindForID derives the entity kind from an id's <prefix>_ segment.
func KindForID(id string) (EntityKind, error) {
	sep := strings.IndexByte(id, '_')
	if sep <= 0 {
		return "", fmt.Errorf("%w: %q has no prefix separator", ErrUnknownEntityKind, id)
	}
	kind, ok := prefixToKind[id[:sep]]
	if !ok {
		return "", fmt.Errorf("%w: %q", ErrUnknownEntityKind, id)
	}
	return kind, nil
}

// KindForPrefix resolves an id prefix (without the underscore) to a kind.
func KindForPrefix(prefix string) (EntityKind, error) {
	kind, ok := prefixToKind[prefix]
	if !ok {
		return "", fmt.Errorf("%w: prefix %q", ErrUnknownEntityKind, prefix)
	}
	return kind, nil
}

// SchemaVersion is the semver string stored in every entity's schema_version.
type SchemaVersion string

// SchemaV1 is the only schema_version produced by this milestone.
const SchemaV1 SchemaVersion = "1.0"

// ETag renders the strong revision validator: rev-<n> inside HTTP quotes.
func ETag(revision int64) string {
	var buf [32]byte
	out := append(buf[:0], `"rev-`...)
	out = strconv.AppendInt(out, revision, 10)
	out = append(out, '"')
	return string(out)
}

// ParseETag accepts the strong quoted revision validator "rev-<n>".
func ParseETag(etag string) (int64, error) {
	if len(etag) < 2 || etag[0] != '"' || etag[len(etag)-1] != '"' {
		return 0, fmt.Errorf("malformed revision ETag %q", etag)
	}
	raw := etag[1 : len(etag)-1]
	rev, ok := strings.CutPrefix(raw, "rev-")
	if !ok {
		return 0, fmt.Errorf("malformed revision ETag %q", etag)
	}
	for _, digit := range rev {
		if digit < '0' || digit > '9' {
			return 0, fmt.Errorf("malformed revision ETag %q", etag)
		}
	}
	n, err := strconv.ParseInt(rev, 10, 64)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("malformed revision ETag %q", etag)
	}
	return n, nil
}

// compareVersions orders two "x[.y]" schema versions; -1, 0 or +1.
func compareVersions(a, b SchemaVersion) (int, error) {
	pa, err := parseVersion(a)
	if err != nil {
		return 0, err
	}
	pb, err := parseVersion(b)
	if err != nil {
		return 0, err
	}
	return slices.Compare([]int64{pa.major, pa.minor}, []int64{pb.major, pb.minor}), nil
}

type versionPair struct{ major, minor int64 }

func normalizeVersion(v SchemaVersion) (SchemaVersion, error) {
	p, err := parseVersion(v)
	if err != nil {
		return "", err
	}
	return SchemaVersion(fmt.Sprintf("%d.%d", p.major, p.minor)), nil
}

func parseVersion(v SchemaVersion) (versionPair, error) {
	majorStr, minorStr, hasDot := strings.Cut(string(v), ".")
	if hasDot && strings.IndexByte(minorStr, '.') >= 0 {
		return versionPair{}, fmt.Errorf("%w %q", ErrSchemaVersion, v)
	}
	var p versionPair
	var err error
	if p.major, err = strconv.ParseInt(majorStr, 10, 64); err != nil || p.major < 0 {
		return versionPair{}, fmt.Errorf("%w %q", ErrSchemaVersion, v)
	}
	if hasDot {
		if p.minor, err = strconv.ParseInt(minorStr, 10, 64); err != nil || p.minor < 0 {
			return versionPair{}, fmt.Errorf("%w %q", ErrSchemaVersion, v)
		}
	}
	return p, nil
}
