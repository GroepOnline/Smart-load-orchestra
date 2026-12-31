package bootstrap

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
)

// Source document names as referenced in error messages and provenance.
const (
	fileRouting = "workflow-routing.json"
	filePolicy  = "dynamic-ci-capacity-policy.json"
)

// WorkflowRouting is the parsed form of the workflow-routing.json source
// inventory. Route keeps every field it does not consume in Extra, so the
// parsed document is a lossless capture of the source.
type WorkflowRouting struct {
	SchemaVersion          int      `json:"schema_version"`
	ObservedAt             string   `json:"observed_at"`
	ForbiddenLegacyLabels  []string `json:"forbidden_legacy_labels"`
	Routes                 []Route  `json:"routes"`
	LatestPartialRefreshAt string   `json:"latest_partial_refresh_at"`
}

// Route is one workflow routing record.
type Route struct {
	ID            string         `json:"id"`
	Status        string         `json:"status"`
	PlaneID       *string        `json:"plane_id"`
	TrustClass    string         `json:"trust_class"`
	Repositories  []string       `json:"repositories"`
	RunnerGroupID *int64         `json:"runner_group_id"`
	RunnerGroup   string         `json:"runner_group"`
	Labels        []string       `json:"labels"`
	FallbackFor   *string        `json:"fallback_for"`
	ProofRuns     []int64        `json:"proof_runs"`
	Extra         map[string]any `json:"-"`
}

// UnmarshalJSON fills the known fields and keeps the remainder in Extra.
func (r *Route) UnmarshalJSON(data []byte) error {
	type plain Route
	if err := json.Unmarshal(data, (*plain)(r)); err != nil {
		return err
	}
	extras, err := keepExtras(data, routeKnownFields)
	if err != nil {
		return err
	}
	r.Extra = extras
	return nil
}

// routeKnownFields must match Route's json tags 1:1 so keepExtras preserves all unconsumed fields.
var routeKnownFields = map[string]bool{
	"id": true, "status": true, "plane_id": true, "trust_class": true,
	"repositories": true, "runner_group_id": true, "runner_group": true,
	"labels": true, "fallback_for": true, "proof_runs": true,
}

// CapacityPolicy is the parsed form of the
// dynamic-ci-capacity-policy.json source inventory. Profile and RouteDefinition keep
// their unconsumed fields in Extra.
type CapacityPolicy struct {
	SchemaVersion         int                 `json:"schema_version"`
	Purpose               string              `json:"purpose"`
	AsOfUTC               string              `json:"as_of_utc"`
	AdmissionRule         string              `json:"admission_rule"`
	SnapshotMaxAgeSeconds int64               `json:"snapshot_max_age_seconds"`
	Profiles              map[string]Profile  `json:"profiles"`
	TrustPolicy           map[string][]string `json:"trust_policy"`
	RouteDefinitions      []RouteDefinition   `json:"route_definitions"`
}

// Profile is one capacity profile of the source policy.
type Profile struct {
	CPUMillis               int64          `json:"cpu_m"`
	MemoryMib               int64          `json:"memory_mib"`
	EphemeralDiskMib        *int64         `json:"ephemeral_disk_mib"`
	Slots                   int64          `json:"slots"`
	RequiredCapabilities    []string       `json:"required_capabilities"`
	PersistentHostForbidden *bool          `json:"persistent_host_forbidden"`
	Extra                   map[string]any `json:"-"`
}

// UnmarshalJSON fills the known fields and keeps the remainder in Extra.
func (p *Profile) UnmarshalJSON(data []byte) error {
	type plain Profile
	if err := json.Unmarshal(data, (*plain)(p)); err != nil {
		return err
	}
	extras, err := keepExtras(data, profileKnownFields)
	if err != nil {
		return err
	}
	p.Extra = extras
	return nil
}

// profileKnownFields must match Profile's json tags 1:1 so keepExtras preserves all unconsumed fields.
var profileKnownFields = map[string]bool{
	"cpu_m": true, "memory_mib": true, "ephemeral_disk_mib": true, "slots": true,
	"required_capabilities": true, "persistent_host_forbidden": true,
}

// RouteDefinition declares one source route kind with its runner group.
type RouteDefinition struct {
	Kind            string         `json:"kind"`
	Group           string         `json:"group"`
	Labels          []string       `json:"labels"`
	Role            string         `json:"role"`
	Authority       string         `json:"authority"`
	Selection       string         `json:"selection"`
	ResourceProfile *string        `json:"resource_profile"`
	Architecture    *string        `json:"architecture"`
	TrustClass      *string        `json:"trust_class"`
	Extra           map[string]any `json:"-"`
}

// UnmarshalJSON fills the known fields and keeps the remainder in Extra.
func (d *RouteDefinition) UnmarshalJSON(data []byte) error {
	type plain RouteDefinition
	if err := json.Unmarshal(data, (*plain)(d)); err != nil {
		return err
	}
	extras, err := keepExtras(data, routeDefinitionKnownFields)
	if err != nil {
		return err
	}
	d.Extra = extras
	return nil
}

// routeDefinitionKnownFields must match RouteDefinition's json tags 1:1 so keepExtras preserves all unconsumed fields.
var routeDefinitionKnownFields = map[string]bool{
	"kind": true, "group": true, "labels": true, "role": true,
	"authority": true, "selection": true, "resource_profile": true,
	"architecture": true, "trust_class": true,
}

// keepExtras decodes raw into a fresh map and removes the consumed keys,
// leaving a lossless capture of every field the typed struct does not consume.
func keepExtras(raw []byte, known map[string]bool) (map[string]any, error) {
	m := map[string]any{}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&m); err != nil {
		return nil, err
	}
	for key := range known {
		delete(m, key)
	}
	return m, nil
}

// ParseWorkflowRouting parses and structurally validates workflow-routing.json.
func ParseWorkflowRouting(data []byte) (WorkflowRouting, error) {
	var routing WorkflowRouting
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&routing); err != nil {
		return WorkflowRouting{}, importErr(fileRouting, "$", "", "invalid JSON: %v", err)
	}
	if err := eof(dec); err != nil {
		return WorkflowRouting{}, importErr(fileRouting, "$", "", "%v", err)
	}
	if err := routing.validate(); err != nil {
		return WorkflowRouting{}, err
	}
	return routing, nil
}

func (r WorkflowRouting) validate() error {
	if r.SchemaVersion != 1 {
		return importErr(fileRouting, "schema_version", "", "unsupported source schema_version %d", r.SchemaVersion)
	}
	if r.ObservedAt == "" {
		return importErr(fileRouting, "observed_at", "", "must not be empty")
	}
	if r.LatestPartialRefreshAt == "" {
		return importErr(fileRouting, "latest_partial_refresh_at", "", "must not be empty")
	}
	seen := make(map[string]bool, len(r.Routes))
	for i := range r.Routes {
		route := &r.Routes[i]
		path := fmt.Sprintf("routes[%d]", i)
		switch {
		case route.ID == "":
			return importErr(fileRouting, path, "id", "must not be empty")
		case seen[route.ID]:
			return importErr(fileRouting, path, "id", "duplicate route id %q", route.ID)
		case route.Status == "":
			return importErr(fileRouting, path, "status", "must not be empty")
		case route.TrustClass == "":
			return importErr(fileRouting, path, "trust_class", "must not be empty")
		case route.RunnerGroup == "":
			return importErr(fileRouting, path, "runner_group", "must not be empty")
		}
		seen[route.ID] = true
		for j, repo := range route.Repositories {
			if repo == "" {
				return importErr(fileRouting, fmt.Sprintf("%s.repositories[%d]", path, j), "", "must not be empty")
			}
		}
		for j, label := range route.Labels {
			if label == "" {
				return importErr(fileRouting, fmt.Sprintf("%s.labels[%d]", path, j), "", "must not be empty")
			}
		}
	}
	return nil
}

// ParseCapacityPolicy parses and structurally validates
// dynamic-ci-capacity-policy.json.
func ParseCapacityPolicy(data []byte) (CapacityPolicy, error) {
	var policy CapacityPolicy
	dec := json.NewDecoder(bytes.NewReader(data))
	if err := dec.Decode(&policy); err != nil {
		return CapacityPolicy{}, importErr(filePolicy, "$", "", "invalid JSON: %v", err)
	}
	if err := eof(dec); err != nil {
		return CapacityPolicy{}, importErr(filePolicy, "$", "", "%v", err)
	}
	if err := policy.validate(); err != nil {
		return CapacityPolicy{}, err
	}
	return policy, nil
}

func (p CapacityPolicy) validate() error {
	if p.SchemaVersion != 1 {
		return importErr(filePolicy, "schema_version", "", "unsupported source schema_version %d", p.SchemaVersion)
	}
	if p.AsOfUTC == "" {
		return importErr(filePolicy, "as_of_utc", "", "must not be empty")
	}
	if len(p.Profiles) == 0 {
		return importErr(filePolicy, "profiles", "", "at least one profile is required")
	}
	if err := p.validateProfiles(); err != nil {
		return err
	}
	return p.validateRouteDefinitions()
}

func (p CapacityPolicy) validateProfiles() error {
	names := make([]string, 0, len(p.Profiles))
	for name := range p.Profiles {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		profile := p.Profiles[name]
		path := fmt.Sprintf("profiles.%s", name)
		switch {
		case profile.CPUMillis < 1:
			return importErr(filePolicy, path, "cpu_m", "must be >= 1")
		case profile.MemoryMib < 1:
			return importErr(filePolicy, path, "memory_mib", "must be >= 1")
		case profile.EphemeralDiskMib != nil && *profile.EphemeralDiskMib < 0:
			return importErr(filePolicy, path, "ephemeral_disk_mib", "must be >= 0")
		case profile.Slots < 1:
			return importErr(filePolicy, path, "slots", "must be >= 1")
		}
		for j, capability := range profile.RequiredCapabilities {
			if capability == "" {
				return importErr(filePolicy, fmt.Sprintf("%s.required_capabilities[%d]", path, j), "", "must not be empty")
			}
		}
	}
	return nil
}

func (p CapacityPolicy) validateRouteDefinitions() error {
	seen := make(map[string]bool, len(p.RouteDefinitions))
	for i := range p.RouteDefinitions {
		def := &p.RouteDefinitions[i]
		path := fmt.Sprintf("route_definitions[%d]", i)
		switch {
		case def.Kind == "":
			return importErr(filePolicy, path, "kind", "must not be empty")
		case seen[def.Kind]:
			return importErr(filePolicy, path, "kind", "duplicate route kind %q", def.Kind)
		case def.Group == "":
			return importErr(filePolicy, path, "group", "must not be empty")
		}
		seen[def.Kind] = true
	}
	return nil
}

// eof rejects trailing garbage after the top-level JSON document.
func eof(dec *json.Decoder) error {
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("unexpected trailing data after JSON document")
	}
	return nil
}
