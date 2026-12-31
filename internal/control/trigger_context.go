package control

import (
	"encoding/json"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func buildEventTriggerContext(trg domain.EventTrigger, input TriggerEventInput) *domain.TriggerContext {
	hopDepth := min(max(input.HopDepth, 0), domain.MaxEventTriggerDepth)
	tc := &domain.TriggerContext{
		Source:    domain.TriggerContextSource(input.Source),
		TriggerID: trg.ID,
		EventID:   sanitizeTriggerField(input.EventID, domain.MaxTriggerContextFieldBytes),
		EventType: sanitizeTriggerField(input.EventType, domain.MaxTriggerContextFieldBytes),
		RawSource: sanitizeTriggerField(input.RawSource, domain.MaxTriggerContextFieldBytes),
		Subject:   sanitizeTriggerField(input.Subject, domain.MaxTriggerContextFieldBytes),
		Label:     sanitizeTriggerField(input.Label, domain.MaxTriggerContextFieldBytes),
		HopDepth:  hopDepth,
	}
	priorityKeys := collectAllowedTriggerLabelKeys(trg)
	tc.Labels = boundTriggerLabels(input.Labels, priorityKeys)
	trimTriggerContextToBudget(tc, priorityKeys)
	return tc
}

func buildScheduleTriggerContext(sched domain.Schedule, scheduledAt time.Time) *domain.TriggerContext {
	subject := sanitizeTriggerField(sched.Name, domain.MaxTriggerContextFieldBytes)
	if subject == "" {
		subject = sched.ID
	}
	return &domain.TriggerContext{
		Source:     domain.TriggerContextSourceSchedule,
		ScheduleID: sched.ID,
		EventType:  "schedule.fired",
		Subject:    subject,
		Labels: map[string]string{
			"scheduled_at": scheduledAt.UTC().Format(time.RFC3339),
		},
	}
}

func resolveJobTriggerContext(
	base *domain.TriggerContext,
	templateBindings *domain.TriggerContextBindings,
	fallbackBindings *domain.TriggerContextBindings,
	isApprovalGate bool,
) *domain.TriggerContext {
	if base == nil {
		return nil
	}
	cp := base.Clone()
	if isApprovalGate {
		cp.Bindings = nil
		return cp
	}
	switch {
	case templateBindings != nil:
		cp.Bindings = templateBindings.Clone()
	case fallbackBindings != nil:
		cp.Bindings = fallbackBindings.Clone()
	}
	var priorityKeys map[string]struct{}
	if cp.Bindings != nil && len(cp.Bindings.AllowedLabels) > 0 {
		priorityKeys = make(map[string]struct{}, len(cp.Bindings.AllowedLabels))
		for _, key := range cp.Bindings.AllowedLabels {
			priorityKeys[key] = struct{}{}
		}
	}
	trimTriggerContextToBudget(cp, priorityKeys)
	return cp
}

func collectAllowedTriggerLabelKeys(trg domain.EventTrigger) map[string]struct{} {
	keys := make(map[string]struct{})
	add := func(b *domain.TriggerContextBindings) {
		if b == nil {
			return
		}
		for _, k := range b.AllowedLabels {
			keys[k] = struct{}{}
		}
	}
	add(trg.TriggerContextBindings)
	add(trg.JobTemplate.TriggerContextBindings)
	if trg.WorkflowTemplate != nil {
		for _, step := range trg.WorkflowTemplate.Steps {
			add(step.TriggerContextBindings)
		}
	}
	return keys
}

func boundTriggerLabels(raw map[string]string, priorityKeys map[string]struct{}) map[string]string {
	if len(raw) == 0 {
		return nil
	}
	var prioritized, rest []string
	for k := range raw {
		if !validTriggerLabelKeyFast(k) {
			continue
		}
		if _, ok := priorityKeys[k]; ok {
			prioritized = append(prioritized, k)
		} else {
			rest = append(rest, k)
		}
	}
	slices.Sort(prioritized)
	slices.Sort(rest)
	out := make(map[string]string, min(len(prioritized)+len(rest), domain.MaxTriggerContextLabels))
	for _, k := range append(prioritized, rest...) {
		if len(out) >= domain.MaxTriggerContextLabels {
			break
		}
		out[k] = sanitizeTriggerField(raw[k], domain.MaxTriggerContextLabelValueBytes)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func trimTriggerContextToBudget(tc *domain.TriggerContext, priorityKeys map[string]struct{}) {
	if tc == nil || len(tc.Labels) == 0 {
		return
	}
	raw, err := json.Marshal(tc)
	if err == nil && len(raw) <= domain.MaxTriggerContextPayloadBytes {
		return
	}
	var nonPriority, priority []string
	for k := range tc.Labels {
		if _, ok := priorityKeys[k]; ok {
			priority = append(priority, k)
		} else {
			nonPriority = append(nonPriority, k)
		}
	}
	slices.Sort(nonPriority)
	slices.Reverse(nonPriority)
	slices.Sort(priority)
	slices.Reverse(priority)
	for _, k := range append(nonPriority, priority...) {
		delete(tc.Labels, k)
		if len(tc.Labels) == 0 {
			tc.Labels = nil
		}
		raw, err := json.Marshal(tc)
		if err == nil && len(raw) <= domain.MaxTriggerContextPayloadBytes {
			return
		}
	}
}

func sanitizeTriggerField(s string, maxBytes int) string {
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(min(len(s), maxBytes))
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			continue
		}
		rLen := utf8.RuneLen(r)
		if rLen < 0 || b.Len()+rLen > maxBytes {
			break
		}
		b.WriteRune(r)
	}
	return b.String()
}

func validTriggerLabelKeyFast(key string) bool {
	if key == "" || len(key) > domain.MaxTriggerContextLabelKeyBytes {
		return false
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !isAlphaNum && c != '.' && c != '_' && c != '-' {
			return false
		}
	}
	return true
}
