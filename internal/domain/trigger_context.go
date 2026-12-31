package domain

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
)

const (
	// MaxTriggerContextLabels bounds the number of key/value labels carried in
	// one TriggerContext or allowlisted in TriggerContextBindings.
	MaxTriggerContextLabels = 32
	// MaxTriggerContextLabelKeyBytes bounds each TriggerContext label key length.
	MaxTriggerContextLabelKeyBytes = 64
	// MaxTriggerContextLabelValueBytes bounds each TriggerContext label value length.
	MaxTriggerContextLabelValueBytes = 512
	// MaxTriggerContextFieldBytes bounds scalar metadata strings in TriggerContext.
	MaxTriggerContextFieldBytes = 512
	// MaxTriggerContextPayloadBytes bounds the total serialized JSON size of
	// TriggerContext (8 KiB).
	MaxTriggerContextPayloadBytes = 8192
	// TriggerEnvPrefix is reserved exclusively for runner-injected trigger context
	// environment variables.
	TriggerEnvPrefix = "CHEF_TRIGGER_"
)

// TriggerContextSource identifies the control-plane mechanism that admitted a job.
type TriggerContextSource string

const (
	TriggerContextSourceWebhook       TriggerContextSource = "webhook"
	TriggerContextSourceInternalEvent TriggerContextSource = "internal_event"
	TriggerContextSourceSchedule      TriggerContextSource = "schedule"
)

// Valid reports whether s is a recognized TriggerContextSource.
func (s TriggerContextSource) Valid() bool {
	switch s {
	case TriggerContextSourceWebhook, TriggerContextSourceInternalEvent, TriggerContextSourceSchedule:
		return true
	default:
		return false
	}
}

// TriggerContextBindings configures which immutable TriggerContext fields and
// label keys chef-runner may project into CHEF_TRIGGER_* environment variables.
type TriggerContextBindings struct {
	ExposeCoreFields bool     `json:"expose_core_fields,omitempty"`
	AllowedLabels    []string `json:"allowed_labels,omitempty"`
}

// Clone returns a deep copy of b, or nil when b is nil.
func (b *TriggerContextBindings) Clone() *TriggerContextBindings {
	if b == nil {
		return nil
	}
	cp := *b
	if b.AllowedLabels != nil {
		cp.AllowedLabels = slices.Clone(b.AllowedLabels)
	}
	return &cp
}

// Validate checks TriggerContextBindings bounds, key syntax, duplicates, and
// normalized CHEF_TRIGGER_LABEL_* environment variable collisions.
func (b *TriggerContextBindings) Validate(kind EntityKind, prefix string) error {
	if b == nil {
		return nil
	}
	if len(b.AllowedLabels) > MaxTriggerContextLabels {
		return invalid(kind, prefix+".allowed_labels", fmt.Sprintf("must contain at most %d labels", MaxTriggerContextLabels))
	}
	seenKeys := make(map[string]struct{}, len(b.AllowedLabels))
	seenEnv := make(map[string]string, len(b.AllowedLabels))
	for i, key := range b.AllowedLabels {
		itemField := fmt.Sprintf("%s.allowed_labels[%d]", prefix, i)
		if err := validateTriggerLabelKey(kind, itemField, key); err != nil {
			return err
		}
		if _, dup := seenKeys[key]; dup {
			return invalid(kind, itemField, fmt.Sprintf("duplicate allowed label %q", key))
		}
		seenKeys[key] = struct{}{}
		envName, ok := NormalizeTriggerLabelEnvKey(key)
		if !ok {
			return invalid(kind, itemField, fmt.Sprintf("label %q cannot be projected to a valid env name", key))
		}
		if prev, collide := seenEnv[envName]; collide {
			return invalid(kind, itemField, fmt.Sprintf("label %q collides with %q on env var %s", key, prev, envName))
		}
		seenEnv[envName] = key
	}
	return nil
}

// TriggerContext records immutable, bounded provenance metadata for a job
// admitted by an EventTrigger or Schedule, along with optional opt-in bindings
// controlling which CHEF_TRIGGER_* env vars chef-runner injects.
type TriggerContext struct {
	Source     TriggerContextSource    `json:"source"`
	TriggerID  string                  `json:"trigger_id,omitempty"`
	ScheduleID string                  `json:"schedule_id,omitempty"`
	EventID    string                  `json:"event_id,omitempty"`
	EventType  string                  `json:"event_type,omitempty"`
	RawSource  string                  `json:"raw_source,omitempty"`
	Subject    string                  `json:"subject,omitempty"`
	Label      string                  `json:"label,omitempty"`
	HopDepth   int                     `json:"hop_depth,omitempty"`
	Labels     map[string]string       `json:"labels,omitempty"`
	Bindings   *TriggerContextBindings `json:"bindings,omitempty"`
}

// Clone returns a deep copy of tc, or nil when tc is nil.
func (tc *TriggerContext) Clone() *TriggerContext {
	if tc == nil {
		return nil
	}
	cp := *tc
	if tc.Labels != nil {
		cp.Labels = maps.Clone(tc.Labels)
	}
	cp.Bindings = tc.Bindings.Clone()
	return &cp
}

// Validate enforces source, reference, character-safety, label count/size,
// bindings, and 8 KiB serialized payload bounds on TriggerContext.
func (tc *TriggerContext) Validate(kind EntityKind, prefix string) error {
	if tc == nil {
		return nil
	}
	if err := tc.validateIdentity(kind, prefix); err != nil {
		return err
	}
	if err := tc.validateScalars(kind, prefix); err != nil {
		return err
	}
	if err := tc.validateLabels(kind, prefix); err != nil {
		return err
	}
	if err := tc.Bindings.Validate(kind, prefix+".bindings"); err != nil {
		return err
	}
	raw, err := json.Marshal(tc)
	if err != nil {
		return invalid(kind, prefix, fmt.Sprintf("marshal trigger_context: %v", err))
	}
	if len(raw) > MaxTriggerContextPayloadBytes {
		return invalid(kind, prefix, fmt.Sprintf("serialized payload %d bytes exceeds maximum of %d bytes", len(raw), MaxTriggerContextPayloadBytes))
	}
	return nil
}

func (tc *TriggerContext) validateIdentity(kind EntityKind, prefix string) error {
	if !tc.Source.Valid() {
		return invalid(kind, prefix+".source", fmt.Sprintf("invalid value %q", tc.Source))
	}
	if tc.TriggerID != "" {
		if err := checkRef(kind, prefix+".trigger_id", tc.TriggerID, KindEventTrigger); err != nil {
			return err
		}
	}
	if tc.ScheduleID != "" {
		if err := checkRef(kind, prefix+".schedule_id", tc.ScheduleID, KindSchedule); err != nil {
			return err
		}
	}
	if tc.TriggerID != "" && tc.ScheduleID != "" {
		return invalid(kind, prefix, "must not set both trigger_id and schedule_id")
	}
	if tc.Source == TriggerContextSourceSchedule && tc.ScheduleID == "" {
		return invalid(kind, prefix+".schedule_id", "is required when source is schedule")
	}
	if (tc.Source == TriggerContextSourceWebhook || tc.Source == TriggerContextSourceInternalEvent) && tc.TriggerID == "" {
		return invalid(kind, prefix+".trigger_id", "is required for event trigger sources")
	}
	if tc.HopDepth < 0 || tc.HopDepth > MaxEventTriggerDepth {
		return invalid(kind, prefix+".hop_depth", fmt.Sprintf("must be between 0 and %d", MaxEventTriggerDepth))
	}
	return nil
}

func (tc *TriggerContext) validateScalars(kind EntityKind, prefix string) error {
	fields := [5]struct {
		name  string
		value string
	}{
		{"event_id", tc.EventID},
		{"event_type", tc.EventType},
		{"raw_source", tc.RawSource},
		{"subject", tc.Subject},
		{"label", tc.Label},
	}
	for _, f := range fields {
		if f.value == "" {
			continue
		}
		if err := validateTriggerStringValue(kind, prefix+"."+f.name, f.value, MaxTriggerContextFieldBytes); err != nil {
			return err
		}
	}
	return nil
}

func (tc *TriggerContext) validateLabels(kind EntityKind, prefix string) error {
	if len(tc.Labels) > MaxTriggerContextLabels {
		return invalid(kind, prefix+".labels", fmt.Sprintf("must contain at most %d labels", MaxTriggerContextLabels))
	}
	for k, v := range tc.Labels {
		keyField := fmt.Sprintf("%s.labels[%q]", prefix, k)
		if err := validateTriggerLabelKey(kind, keyField, k); err != nil {
			return err
		}
		if err := validateTriggerStringValue(kind, keyField, v, MaxTriggerContextLabelValueBytes); err != nil {
			return err
		}
	}
	return nil
}

func validateTriggerLabelKey(kind EntityKind, field, key string) error {
	if key == "" || len(key) > MaxTriggerContextLabelKeyBytes {
		return invalid(kind, field, fmt.Sprintf("must be between 1 and %d bytes", MaxTriggerContextLabelKeyBytes))
	}
	if strings.TrimSpace(key) != key {
		return invalid(kind, field, "must not have leading or trailing whitespace")
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		if !isASCIIAlphaNum(c) && c != '.' && c != '_' && c != '-' {
			return invalid(kind, field, fmt.Sprintf("contains invalid character %q", c))
		}
	}
	return nil
}

func validateTriggerStringValue(kind EntityKind, field, value string, maxBytes int) error {
	if len(value) > maxBytes {
		return invalid(kind, field, fmt.Sprintf("exceeds maximum length of %d bytes", maxBytes))
	}
	if HasUnsafeTriggerControlChar(value) {
		return invalid(kind, field, "must not contain NUL, newline, or control characters")
	}
	return nil
}

// HasUnsafeTriggerControlChar reports whether s contains NUL, CR, LF, or any
// non-printable ASCII control character (< 0x20 or 0x7f).
func HasUnsafeTriggerControlChar(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c == 0x7f {
			return true
		}
	}
	return false
}

// NormalizeTriggerLabelEnvKey maps a validated TriggerContext label key to its
// canonical CHEF_TRIGGER_LABEL_<KEY> POSIX environment variable name.
func NormalizeTriggerLabelEnvKey(labelKey string) (string, bool) {
	if labelKey == "" || len(labelKey) > MaxTriggerContextLabelKeyBytes {
		return "", false
	}
	var b strings.Builder
	b.Grow(len(TriggerEnvPrefix) + len("LABEL_") + len(labelKey))
	b.WriteString(TriggerEnvPrefix)
	b.WriteString("LABEL_")
	hasAlphaNum := false
	for i := 0; i < len(labelKey); i++ {
		c := labelKey[i]
		switch {
		case c >= 'a' && c <= 'z':
			b.WriteByte(c - 'a' + 'A')
			hasAlphaNum = true
		case (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9'):
			b.WriteByte(c)
			hasAlphaNum = true
		case c == '_' || c == '-' || c == '.':
			b.WriteByte('_')
		default:
			return "", false
		}
	}
	if !hasAlphaNum {
		return "", false
	}
	return b.String(), true
}
