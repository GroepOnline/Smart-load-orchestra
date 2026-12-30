package policy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
)

const (
	CIRunnersRoutingSchemaVersion = 1
	maxRouteInventoryBytes        = 4 << 20
	RouteStatusActiveProven       = "active_proven"
)

// directRouteInventory is the read-only mirror of the ci-runners
// inventory/workflow-routing.json contract. Smart consumes the trust and
// admission evidence but does not own or extend the routing inventory.
type DirectRouteInventory struct {
	SchemaVersion int                `json:"schema_version"`
	ObservedAt    string             `json:"observed_at"`
	Routes        []DirectRouteEntry `json:"routes"`
}

type DirectRouteEntry struct {
	ID           string   `json:"id"`
	Status       string   `json:"status"`
	PlaneID      string   `json:"plane_id"`
	TrustClass   string   `json:"trust_class"`
	Repositories []string `json:"repositories"`
	RunnerGroup  string   `json:"runner_group"`
	Labels       []string `json:"labels"`
}

func LoadDirectRouteInventory(path string) (*DirectRouteInventory, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // reads validated or operator-configured file path
	if err != nil {
		return nil, fmt.Errorf("read ci-runners route inventory: %w", err)
	}
	if len(raw) == 0 {
		return nil, errors.New("ci-runners route inventory is empty")
	}
	if len(raw) > maxRouteInventoryBytes {
		return nil, fmt.Errorf("ci-runners route inventory exceeds %d bytes", maxRouteInventoryBytes)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	var inventory DirectRouteInventory
	if err := dec.Decode(&inventory); err != nil {
		return nil, fmt.Errorf("parse ci-runners route inventory %s: %w", path, err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, fmt.Errorf("ci-runners route inventory %s: trailing data after JSON document", path)
		}
		return nil, fmt.Errorf("ci-runners route inventory %s: %w", path, err)
	}
	if err := inventory.Validate(); err != nil {
		return nil, fmt.Errorf("invalid ci-runners route inventory %s: %w", path, err)
	}
	return &inventory, nil
}

func (inventory *DirectRouteInventory) Validate() error {
	if inventory.SchemaVersion != CIRunnersRoutingSchemaVersion {
		return fmt.Errorf("schema_version %d is not supported (want %d)", inventory.SchemaVersion, CIRunnersRoutingSchemaVersion)
	}
	observedAt, err := time.Parse("2006-01-02", inventory.ObservedAt)
	if err != nil || observedAt.Format("2006-01-02") != inventory.ObservedAt {
		return errors.New("observed_at must use exact YYYY-MM-DD")
	}
	seenIDs := map[string]bool{}
	for i := range inventory.Routes {
		route := &inventory.Routes[i]
		if seenIDs[route.ID] {
			return fmt.Errorf("routes[%d].id %q is duplicated", i, route.ID)
		}
		if err := route.validate(i); err != nil {
			return err
		}
		seenIDs[route.ID] = true
	}
	return nil
}

func (route *DirectRouteEntry) validate(index int) error {
	if route.ID == "" || strings.TrimSpace(route.ID) != route.ID {
		return fmt.Errorf("routes[%d].id must be exact non-empty", index)
	}
	if route.Status == "" || strings.TrimSpace(route.Status) != route.Status {
		return fmt.Errorf("routes[%d].status must be exact non-empty", index)
	}
	if route.TrustClass == "" || strings.TrimSpace(route.TrustClass) != route.TrustClass {
		return fmt.Errorf("routes[%d].trust_class must be exact non-empty", index)
	}
	if len(route.Repositories) == 0 {
		return fmt.Errorf("routes[%d].repositories must be non-empty", index)
	}
	seenRepos := map[string]bool{}
	for _, repo := range route.Repositories {
		normalized, err := normalizeInventoryRepo(repo)
		if err != nil {
			return fmt.Errorf("routes[%d].repositories: %w", index, err)
		}
		if seenRepos[normalized] {
			return fmt.Errorf("routes[%d].repositories contains duplicate %q", index, repo)
		}
		seenRepos[normalized] = true
	}
	return nil
}

func normalizeInventoryRepo(repo string) (string, error) {
	owner, name, err := SplitGitHubRepo(repo)
	if err != nil {
		return "", fmt.Errorf("repository %q must use owner/repo", repo)
	}
	return strings.ToLower(owner + "/" + name), nil
}

func routeContainsRepo(route *DirectRouteEntry, normalizedRepo string) bool {
	for _, repo := range route.Repositories {
		normalized, err := normalizeInventoryRepo(repo)
		if err == nil && normalized == normalizedRepo {
			return true
		}
	}
	return false
}

// directRouteForRepo mirrors the ci-runners direct-source adapter decision:
// a repository must have exactly one active_proven canonical route. Multiple
// active routes are ambiguous because push/pull_request source events do not
// carry workflow_job labels.
func (inventory *DirectRouteInventory) DirectRouteForRepo(repo string) (*DirectRouteEntry, string) {
	normalizedRepo, err := normalizeInventoryRepo(repo)
	if err != nil {
		return nil, "route_repo_invalid"
	}
	known := make([]*DirectRouteEntry, 0, 1)
	active := make([]*DirectRouteEntry, 0, 1)
	for i := range inventory.Routes {
		route := &inventory.Routes[i]
		if !routeContainsRepo(route, normalizedRepo) {
			continue
		}
		known = append(known, route)
		if route.Status == RouteStatusActiveProven {
			active = append(active, route)
		}
	}
	if len(known) == 0 {
		return nil, "route_not_in_inventory"
	}
	if len(active) == 0 {
		return nil, "route_not_active_proven"
	}
	if len(active) != 1 {
		return nil, "route_ambiguous"
	}
	return active[0], ""
}
