package onboard

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// ReadFunc performs an authenticated GET request against a control-plane API
// path (starting with "/") and returns the response body.
type ReadFunc func(ctx context.Context, path string) ([]byte, error)

// JobDefaultInputs holds the operator-supplied flags before default resolution.
type JobDefaultInputs struct {
	TenantID         string
	PoolID           string
	SourceID         string
	ProfileID        string
	Priority         int64
	TrustTier        string
	TrustTierChanged bool
	HandoffMode      string
	EstimatedUnits   int64
	BudgetID         string
	DependsOn        []domain.JobDependency
	ServiceRefs      []string
	Services         []domain.ServiceContainer
}

// JobDefaults holds the resolved entity identifiers and defaults for a JobAdmission.
type JobDefaults struct {
	TenantID       string
	PoolID         string
	SourceID       string
	ProfileID      string
	Priority       int64
	TrustTier      string
	HandoffMode    string
	EstimatedUnits int64
	BudgetID       string
}

type listPage struct {
	Items      []listCandidate `json:"items"`
	NextCursor string          `json:"next_cursor"`
}

type listCandidate struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	TrustTier string `json:"trust_tier"`
}

type whoamiResponse struct {
	Subject string `json:"subject"`
}

const maxResolutionPages = 10

// ResolveJobDefaults resolves any omitted pool_id, profile_id, source_id, and
// tenant_id from live /v1/control/* endpoints. It fails closed whenever a
// required entity list returns zero or multiple ambiguous candidates.
func ResolveJobDefaults(ctx context.Context, read ReadFunc, in JobDefaultInputs) (JobDefaults, error) {
	out := JobDefaults{
		TenantID:       strings.TrimSpace(in.TenantID),
		PoolID:         strings.TrimSpace(in.PoolID),
		SourceID:       strings.TrimSpace(in.SourceID),
		ProfileID:      strings.TrimSpace(in.ProfileID),
		Priority:       in.Priority,
		TrustTier:      strings.TrimSpace(in.TrustTier),
		HandoffMode:    strings.TrimSpace(in.HandoffMode),
		EstimatedUnits: in.EstimatedUnits,
		BudgetID:       strings.TrimSpace(in.BudgetID),
	}
	if out.TenantID == "" {
		tenant, err := resolveDefaultTenant(ctx, read)
		if err != nil {
			return JobDefaults{}, err
		}
		out.TenantID = tenant
	}
	if out.PoolID == "" {
		cand, err := resolveSingleEntity(ctx, read, "/v1/control/pools", "pool", "--pool-id")
		if err != nil {
			return JobDefaults{}, err
		}
		out.PoolID = cand.ID
	}
	if out.ProfileID == "" {
		cand, err := resolveSingleEntity(ctx, read, "/v1/control/profiles", "execution profile", "--profile-id")
		if err != nil {
			return JobDefaults{}, err
		}
		out.ProfileID = cand.ID
	}
	if out.SourceID == "" {
		cand, err := resolveSingleEntity(ctx, read, "/v1/control/sources", "source", "--source-id")
		if err != nil {
			return JobDefaults{}, err
		}
		out.SourceID = cand.ID
		if !in.TrustTierChanged && strings.TrimSpace(cand.TrustTier) != "" {
			out.TrustTier = strings.TrimSpace(cand.TrustTier)
		}
	}
	return out, nil
}

// BuildJobTemplate resolves live defaults and renders a formatted JobAdmission
// JSON document suitable for `chef-cli job create --file`.
func BuildJobTemplate(ctx context.Context, read ReadFunc, in JobDefaultInputs) ([]byte, error) {
	resolved, err := ResolveJobDefaults(ctx, read, in)
	if err != nil {
		return nil, err
	}
	doc := map[string]any{
		"tenant_id":       resolved.TenantID,
		"pool_id":         resolved.PoolID,
		"source_id":       resolved.SourceID,
		"profile_id":      resolved.ProfileID,
		"priority":        resolved.Priority,
		"trust_tier":      resolved.TrustTier,
		"handoff_mode":    resolved.HandoffMode,
		"estimated_units": resolved.EstimatedUnits,
	}
	if resolved.BudgetID != "" {
		doc["budget_id"] = resolved.BudgetID
	}
	if len(in.DependsOn) > 0 {
		doc["depends_on"] = in.DependsOn
	}
	if len(in.ServiceRefs) > 0 {
		doc["service_refs"] = in.ServiceRefs
	}
	if len(in.Services) > 0 {
		doc["services"] = in.Services
	}
	encoded, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("encode job template: %w", err)
	}
	return append(encoded, '\n'), nil
}

func resolveDefaultTenant(ctx context.Context, read ReadFunc) (string, error) {
	raw, err := read(ctx, "/v1/control/whoami")
	if err != nil {
		return "", fmt.Errorf("resolve tenant_id via /v1/control/whoami (pass --tenant-id explicitly): %w", err)
	}
	var identity whoamiResponse
	if err := json.Unmarshal(raw, &identity); err != nil {
		return "", fmt.Errorf("decode /v1/control/whoami response: %w", err)
	}
	subject := strings.TrimSpace(identity.Subject)
	if subject == "" {
		return "", fmt.Errorf("resolve tenant_id: /v1/control/whoami returned empty subject; pass --tenant-id explicitly")
	}
	return subject, nil
}

func resolveSingleEntity(ctx context.Context, read ReadFunc, basePath, label, flagName string) (listCandidate, error) {
	candidates, truncated, err := listAllCandidates(ctx, read, basePath)
	if err != nil {
		return listCandidate{}, fmt.Errorf("resolve %s via %s: %w", label, basePath, err)
	}
	if len(candidates) == 0 {
		return listCandidate{}, fmt.Errorf("resolve %s: none found at %s; pass %s explicitly or run chef-server --bootstrap-write", label, basePath, flagName)
	}
	if len(candidates) > 1 {
		suffix := ""
		if truncated {
			suffix = ", ..."
		}
		return listCandidate{}, fmt.Errorf("resolve %s: found %d %ss at %s (ambiguous); pass %s explicitly. Candidates: %s%s",
			label, len(candidates), label, basePath, flagName, formatCandidates(candidates), suffix)
	}
	return candidates[0], nil
}

func listAllCandidates(ctx context.Context, read ReadFunc, basePath string) ([]listCandidate, bool, error) {
	var all []listCandidate
	cursor := ""
	for page := range maxResolutionPages {
		reqPath := basePath
		if cursor != "" {
			q := url.Values{}
			q.Set("cursor", cursor)
			reqPath += "?" + q.Encode()
		}
		raw, err := read(ctx, reqPath)
		if err != nil {
			return nil, false, err
		}
		var p listPage
		if err := json.Unmarshal(raw, &p); err != nil {
			return nil, false, fmt.Errorf("decode %s response: %w", basePath, err)
		}
		for _, item := range p.Items {
			item.ID = strings.TrimSpace(item.ID)
			if item.ID != "" {
				all = append(all, item)
			}
		}
		if strings.TrimSpace(p.NextCursor) == "" {
			return all, false, nil
		}
		if page == maxResolutionPages-1 {
			return all, true, nil
		}
		cursor = strings.TrimSpace(p.NextCursor)
	}
	return all, true, nil
}

func formatCandidates(candidates []listCandidate) string {
	parts := make([]string, 0, len(candidates))
	for _, c := range candidates {
		name := strings.TrimSpace(c.Name)
		if name != "" {
			parts = append(parts, fmt.Sprintf("%s (%s)", c.ID, name))
			continue
		}
		parts = append(parts, c.ID)
	}
	return strings.Join(parts, ", ")
}

type exportedBundle struct {
	Resources []struct {
		ID       string `json:"id"`
		Revision int64  `json:"revision"`
	} `json:"resources"`
}

// ExtractConfigExportETag extracts the active strong config revision ETag from
// a GET /v1/control/config/export response. It prefers the HTTP ETag header
// when present and falls back to the exported PlatformPolicy resource revision.
func ExtractConfigExportETag(etagHeader string, body []byte) (string, error) {
	if trimmed := strings.TrimSpace(etagHeader); trimmed != "" {
		return trimmed, nil
	}
	var bundle exportedBundle
	if err := json.Unmarshal(body, &bundle); err != nil {
		return "", fmt.Errorf("decode /v1/control/config/export response: %w", err)
	}
	for _, res := range bundle.Resources {
		if strings.HasPrefix(res.ID, "pol_") && res.Revision > 0 {
			return fmt.Sprintf(`"rev-%d"`, res.Revision), nil
		}
	}
	return "", fmt.Errorf("could not determine active config revision from /v1/control/config/export; pass --if-match <rev> explicitly")
}
