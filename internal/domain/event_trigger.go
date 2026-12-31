package domain

import (
	"fmt"
	"strings"
)

// EventTriggerSource identifies whether an EventTrigger evaluates verified
// inbound webhooks or internal outbox events.
type EventTriggerSource string

const (
	EventTriggerSourceWebhook       EventTriggerSource = "webhook"
	EventTriggerSourceInternalEvent EventTriggerSource = "internal_event"

	// DefaultMaxEventTriggerDepth is the default bounded hop limit applied when
	// an EventTrigger omits max_trigger_depth.
	DefaultMaxEventTriggerDepth = 1
	// MaxEventTriggerDepth is the hard upper bound on trigger hop chaining to
	// prevent unbounded internal trigger loops.
	MaxEventTriggerDepth = 8
	// MaxEventTriggerEventTypes bounds the number of event type patterns per trigger.
	MaxEventTriggerEventTypes = 64
)

// Valid reports whether s is a recognized EventTriggerSource.
func (s EventTriggerSource) Valid() bool {
	return s == EventTriggerSourceWebhook || s == EventTriggerSourceInternalEvent
}

// EventTriggerFilter constrains matching events by optional subject, label, or
// key/value label attributes.
type EventTriggerFilter struct {
	Subject string            `json:"subject,omitempty"`
	Label   string            `json:"label,omitempty"`
	Labels  map[string]string `json:"labels,omitempty"`
}

// EventTrigger declaratively maps verified inbound webhooks or internal outbox
// events to a single job or multi-step DAG workflow (trg_).
type EventTrigger struct {
	Envelope
	Name                   string                  `json:"name,omitempty"`
	TenantID               string                  `json:"tenant_id"`
	Enabled                bool                    `json:"enabled"`
	EventSource            EventTriggerSource      `json:"event_source"`
	EventTypes             []string                `json:"event_types"`
	Filter                 *EventTriggerFilter     `json:"filter,omitempty"`
	MaxTriggerDepth        int                     `json:"max_trigger_depth,omitempty"`
	TriggerContextBindings *TriggerContextBindings `json:"trigger_context_bindings,omitempty"`
	JobTemplate            ScheduleJobTemplate     `json:"job_template,omitzero"`
	WorkflowTemplate       *WorkflowTemplate       `json:"workflow_template,omitempty"`
}

// EffectiveMaxTriggerDepth returns the configured hop limit or the default bound.
func (t EventTrigger) EffectiveMaxTriggerDepth() int {
	if t.MaxTriggerDepth > 0 {
		return t.MaxTriggerDepth
	}
	return DefaultMaxEventTriggerDepth
}

// Validate checks EventTrigger envelope, tenant isolation, event source,
// event type filters, hop bounds, and job/workflow template invariants.
func (t *EventTrigger) Validate() error {
	if err := t.validateKind(KindEventTrigger); err != nil {
		return err
	}
	if strings.TrimSpace(t.TenantID) == "" {
		return invalid(KindEventTrigger, "tenant_id", "is required")
	}
	if err := t.validateEventSpec(); err != nil {
		return err
	}
	return t.validateTargetTemplate()
}

func (t *EventTrigger) validateEventSpec() error {
	if !t.EventSource.Valid() {
		return invalid(KindEventTrigger, "event_source", fmt.Sprintf("invalid event_source %q", t.EventSource))
	}
	if len(t.EventTypes) == 0 || len(t.EventTypes) > MaxEventTriggerEventTypes {
		return invalid(KindEventTrigger, "event_types", fmt.Sprintf("must contain between 1 and %d entries", MaxEventTriggerEventTypes))
	}
	for i, et := range t.EventTypes {
		if strings.TrimSpace(et) == "" {
			return invalid(KindEventTrigger, fmt.Sprintf("event_types[%d]", i), "must be non-empty")
		}
	}
	if t.MaxTriggerDepth < 0 || t.MaxTriggerDepth > MaxEventTriggerDepth {
		return invalid(KindEventTrigger, "max_trigger_depth", fmt.Sprintf("must be between 0 and %d", MaxEventTriggerDepth))
	}
	if t.Filter != nil {
		for k, v := range t.Filter.Labels {
			if strings.TrimSpace(k) == "" || strings.TrimSpace(v) == "" {
				return invalid(KindEventTrigger, "filter.labels", "label keys and values must be non-empty")
			}
		}
	}
	return t.TriggerContextBindings.Validate(KindEventTrigger, "trigger_context_bindings")
}

func (t *EventTrigger) validateTargetTemplate() error {
	hasJob := !t.JobTemplate.IsZero()
	hasWorkflow := t.WorkflowTemplate != nil
	if hasJob == hasWorkflow {
		return invalid(KindEventTrigger, "job_template", "event_trigger must set exactly one of job_template or workflow_template")
	}
	if hasJob {
		if err := validateScheduleJobTemplate(KindEventTrigger, "job_template", &t.JobTemplate); err != nil {
			return err
		}
		if t.JobTemplate.TenantID != t.TenantID {
			return invalid(KindEventTrigger, "job_template.tenant_id", "must match event_trigger.tenant_id")
		}
		return nil
	}
	if err := t.WorkflowTemplate.Validate(KindEventTrigger); err != nil {
		return err
	}
	for i, step := range t.WorkflowTemplate.Steps {
		if step.TenantID != t.TenantID {
			return invalid(KindEventTrigger, fmt.Sprintf("workflow_template.steps[%d].tenant_id", i), "must match event_trigger.tenant_id")
		}
	}
	return nil
}
