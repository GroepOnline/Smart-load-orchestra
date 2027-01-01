package svctpl

import (
	"maps"
	"slices"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// Clone returns a deep copy of tpl.
func Clone(tpl domain.ServiceTemplate) domain.ServiceTemplate {
	out := tpl
	if tpl.Env != nil {
		out.Env = maps.Clone(tpl.Env)
	}
	if tpl.Ports != nil {
		out.Ports = slices.Clone(tpl.Ports)
	}
	if tpl.Readiness != nil {
		r := *tpl.Readiness
		out.Readiness = &r
	}
	if tpl.Resources.DiskBytes != nil {
		d := *tpl.Resources.DiskBytes
		out.Resources.DiskBytes = &d
	}
	if tpl.Cmd != nil {
		out.Cmd = slices.Clone(tpl.Cmd)
	}
	if tpl.PidsLimit != nil {
		p := *tpl.PidsLimit
		out.PidsLimit = &p
	}
	return out
}

// CloneResources returns a deep copy of r.
func CloneResources(r domain.Resources) *domain.Resources {
	copied := r
	if r.DiskBytes != nil {
		d := *r.DiskBytes
		copied.DiskBytes = &d
	}
	return &copied
}

// NamedTemplate pairs a service reference name with its cloned template.
type NamedTemplate struct {
	Name     string
	Template domain.ServiceTemplate
}

// ResolveSelected validates refs against templates and returns deep copies of
// only the selected templates.
func ResolveSelected(refs []string, templates map[string]domain.ServiceTemplate) (map[string]domain.ServiceTemplate, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	if err := domain.ValidateJobServiceRefs(refs, templates); err != nil {
		return nil, err
	}
	resolved := make(map[string]domain.ServiceTemplate, len(refs))
	for _, ref := range refs {
		resolved[ref] = Clone(templates[ref])
	}
	return resolved, nil
}

// OrderedSelected validates refs against templates and returns them sorted by name.
func OrderedSelected(refs []string, templates map[string]domain.ServiceTemplate) ([]NamedTemplate, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	if err := domain.ValidateJobServiceRefs(refs, templates); err != nil {
		return nil, err
	}
	sorted := slices.Clone(refs)
	slices.Sort(sorted)
	out := make([]NamedTemplate, 0, len(sorted))
	for _, name := range sorted {
		out = append(out, NamedTemplate{Name: name, Template: Clone(templates[name])})
	}
	return out, nil
}
