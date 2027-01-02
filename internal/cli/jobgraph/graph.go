// Package jobgraph formats and renders Control Plane job dependency graphs
// for CLI inspection in table, tree, Mermaid, and JSON formats.
package jobgraph

import (
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// TriggerSummary describes the trigger provenance attached to a graph node.
type TriggerSummary struct {
	Source     string `json:"source"`
	TriggerID  string `json:"trigger_id,omitempty"`
	ScheduleID string `json:"schedule_id,omitempty"`
	EventID    string `json:"event_id,omitempty"`
	EventType  string `json:"event_type,omitempty"`
	RawSource  string `json:"raw_source,omitempty"`
	Subject    string `json:"subject,omitempty"`
	Label      string `json:"label,omitempty"`
	HopDepth   int    `json:"hop_depth,omitempty"`
}

// Node represents one job vertex returned by GET /v1/control/jobs/{id}/graph.
type Node struct {
	ID             string          `json:"id"`
	TenantID       string          `json:"tenant_id"`
	Kind           string          `json:"kind"`
	State          string          `json:"state"`
	Depth          int             `json:"depth"`
	TriggerContext *TriggerSummary `json:"trigger_context,omitempty"`
}

// Edge represents one directed dependency edge in a job graph.
type Edge struct {
	FromJobID      string                 `json:"from_job_id"`
	ToJobID        string                 `json:"to_job_id"`
	AllowFailure   bool                   `json:"allow_failure"`
	ArtifactInputs []domain.ArtifactInput `json:"artifact_inputs,omitempty"`
	OutputInputs   []domain.OutputInput   `json:"output_inputs,omitempty"`
	Status         string                 `json:"status"`
}

// Graph is the wire payload returned by GET /v1/control/jobs/{id}/graph.
type Graph struct {
	RootJobID        string `json:"root_job_id"`
	Direction        string `json:"direction"`
	MaxDepth         int    `json:"max_depth"`
	MaxNodes         int    `json:"max_nodes"`
	IncludeTerminal  bool   `json:"include_terminal"`
	Nodes            []Node `json:"nodes"`
	Edges            []Edge `json:"edges"`
	Truncated        bool   `json:"truncated"`
	TruncationReason string `json:"truncation_reason,omitempty"`
}

// DepEdgeView is a 1-hop dependency entry in the backward-compatible report.
type DepEdgeView struct {
	JobID          string                 `json:"job_id"`
	Kind           string                 `json:"kind,omitempty"`
	State          string                 `json:"state"`
	AllowFailure   bool                   `json:"allow_failure"`
	Status         string                 `json:"status,omitempty"`
	ArtifactInputs []domain.ArtifactInput `json:"artifact_inputs,omitempty"`
	OutputInputs   []domain.OutputInput   `json:"output_inputs,omitempty"`
}

// DepsReport is the structured JSON/table view for chef-cli job deps.
type DepsReport struct {
	JobID            string          `json:"job_id"`
	Kind             string          `json:"kind,omitempty"`
	State            string          `json:"state"`
	TriggerContext   *TriggerSummary `json:"trigger_context,omitempty"`
	Upstream         []DepEdgeView   `json:"upstream"`
	Downstream       []DepEdgeView   `json:"downstream"`
	Nodes            []Node          `json:"nodes,omitempty"`
	Edges            []Edge          `json:"edges,omitempty"`
	Truncated        bool            `json:"truncated,omitempty"`
	TruncationReason string          `json:"truncation_reason,omitempty"`
}

// ResolveFormat validates and resolves --format and --json CLI flags.
func ResolveFormat(rawFormat string, formatChanged, asJSON bool) (string, error) {
	f := strings.TrimSpace(rawFormat)
	if asJSON {
		if formatChanged && f != "json" {
			return "", fmt.Errorf("cannot combine --json with --format %q", f)
		}
		f = "json"
	}
	switch f {
	case "table", "tree", "mermaid", "json":
		return f, nil
	default:
		return "", fmt.Errorf("invalid --format %q (want table, tree, mermaid, or json)", rawFormat)
	}
}

// ValidateDirection validates the --direction CLI flag.
func ValidateDirection(raw string) (string, error) {
	dir := strings.TrimSpace(raw)
	switch dir {
	case "both", "upstream", "downstream":
		return dir, nil
	default:
		return "", fmt.Errorf("invalid --direction %q (want both, upstream, or downstream)", raw)
	}
}

// IsNotFoundProblem reports whether an HTTP 404 response body is a structured
// Control Plane not-found problem rather than a missing route or proxy 404.
func IsNotFoundProblem(contentType string, body []byte) bool {
	var problem struct {
		Code   string `json:"code"`
		Status int    `json:"status"`
	}
	if err := json.Unmarshal(body, &problem); err != nil {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(problem.Code)) {
	case "err_not_found", "not_found":
		return true
	}
	return strings.Contains(strings.ToLower(contentType), "application/problem+json") && problem.Status == 404
}

// BuildPath builds the Control Plane graph API path with optional query params.
func BuildPath(jobID, direction string, depth int) string {
	q := url.Values{}
	if direction != "" {
		q.Set("direction", direction)
	}
	if depth > 0 {
		q.Set("max_depth", strconv.Itoa(depth))
	}
	path := "/v1/control/jobs/" + jobID + "/graph"
	if encoded := q.Encode(); encoded != "" {
		path += "?" + encoded
	}
	return path
}

// Render writes the graph in the requested output format (table, tree, mermaid, json).
func Render(w io.Writer, graph Graph, format string) error {
	switch format {
	case "json":
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(BuildReport(graph))
	case "tree":
		return writeTree(w, graph)
	case "mermaid":
		return writeMermaid(w, graph)
	default:
		return writeTable(w, BuildReport(graph))
	}
}

func lookupGraphNode(byID map[string]Node, id string, markMissing func()) Node {
	if n, ok := byID[id]; ok {
		return n
	}
	markMissing()
	return Node{ID: id, State: "missing"}
}

// BuildReport projects a Graph into a backward-compatible DepsReport.
func BuildReport(graph Graph) DepsReport {
	byID := indexNodes(graph.Nodes)
	truncated := graph.Truncated
	truncationReason := graph.TruncationReason
	markMissing := func() {
		truncated = true
		if truncationReason == "" {
			truncationReason = "missing_node"
		}
	}
	root := lookupGraphNode(byID, graph.RootJobID, markMissing)
	upstream := make([]DepEdgeView, 0)
	downstream := make([]DepEdgeView, 0)
	for _, edge := range graph.Edges {
		if edge.ToJobID == graph.RootJobID {
			upNode := lookupGraphNode(byID, edge.FromJobID, markMissing)
			upstream = append(upstream, DepEdgeView{
				JobID:          edge.FromJobID,
				Kind:           upNode.Kind,
				State:          upNode.State,
				AllowFailure:   edge.AllowFailure,
				Status:         displayEdgeStatus(edge.Status),
				ArtifactInputs: edge.ArtifactInputs,
				OutputInputs:   edge.OutputInputs,
			})
		}
		if edge.FromJobID == graph.RootJobID {
			downNode := lookupGraphNode(byID, edge.ToJobID, markMissing)
			downstream = append(downstream, DepEdgeView{
				JobID:          edge.ToJobID,
				Kind:           downNode.Kind,
				State:          downNode.State,
				AllowFailure:   edge.AllowFailure,
				Status:         displayEdgeStatus(edge.Status),
				ArtifactInputs: edge.ArtifactInputs,
				OutputInputs:   edge.OutputInputs,
			})
		}
	}
	return DepsReport{
		JobID:            graph.RootJobID,
		Kind:             root.Kind,
		State:            root.State,
		TriggerContext:   root.TriggerContext,
		Upstream:         upstream,
		Downstream:       downstream,
		Nodes:            graph.Nodes,
		Edges:            graph.Edges,
		Truncated:        truncated,
		TruncationReason: truncationReason,
	}
}

func displayEdgeStatus(status string) string {
	if status == "satisfied_allow_failure" {
		return "satisfied (allow_failure)"
	}
	return status
}

func formatArtifactInputsLabel(inputs []domain.ArtifactInput) string {
	if len(inputs) == 0 {
		return ""
	}
	parts := make([]string, 0, len(inputs))
	for _, in := range inputs {
		item := in.Path
		if in.Dest != "" {
			item += "->" + in.Dest
		}
		if in.Required {
			item += "*"
		}
		parts = append(parts, item)
	}
	return strings.Join(parts, ",")
}

func formatOutputInputsLabel(inputs []domain.OutputInput) string {
	if len(inputs) == 0 {
		return ""
	}
	parts := make([]string, 0, len(inputs))
	for _, in := range inputs {
		item := in.Key
		switch {
		case in.Env != "":
			item += "=" + in.Env
		case in.NeedsJobID != "":
			item += "->needs." + in.NeedsJobID
		}
		if in.Required {
			item += "*"
		}
		parts = append(parts, item)
	}
	return strings.Join(parts, ",")
}

func formatTriggerSummary(tc *TriggerSummary) string {
	if tc == nil {
		return ""
	}
	parts := []string{"source=" + tc.Source}
	if tc.EventType != "" {
		parts = append(parts, "event_type="+tc.EventType)
	}
	if tc.Subject != "" {
		parts = append(parts, "subject="+tc.Subject)
	}
	if tc.Label != "" {
		parts = append(parts, "label="+tc.Label)
	}
	if tc.TriggerID != "" {
		parts = append(parts, "trigger_id="+tc.TriggerID)
	}
	if tc.ScheduleID != "" {
		parts = append(parts, "schedule_id="+tc.ScheduleID)
	}
	return strings.Join(parts, " ")
}

func writeTable(w io.Writer, report DepsReport) error {
	header := fmt.Sprintf("Job: %s (state: %s", report.JobID, report.State)
	if report.Kind != "" {
		header += ", kind: " + report.Kind
	}
	if _, err := fmt.Fprintln(w, header+")"); err != nil {
		return err
	}
	if trig := formatTriggerSummary(report.TriggerContext); trig != "" {
		if _, err := fmt.Fprintf(w, "Trigger: %s\n", trig); err != nil {
			return err
		}
	}
	if err := writeDepEdgeSection(w, "Upstream dependencies", report.Upstream, true); err != nil {
		return err
	}
	if err := writeDepEdgeSection(w, "Downstream dependents", report.Downstream, false); err != nil {
		return err
	}
	if err := writeMultiHopSummary(w, report.Nodes); err != nil {
		return err
	}
	if report.Truncated {
		if _, err := fmt.Fprintf(w, "Warning: graph truncated (%s)\n", report.TruncationReason); err != nil {
			return err
		}
	}
	return nil
}

func writeDepEdgeSection(w io.Writer, title string, edges []DepEdgeView, includeStatus bool) error {
	if _, err := fmt.Fprintf(w, "%s (%d):\n", title, len(edges)); err != nil {
		return err
	}
	if len(edges) == 0 {
		_, err := fmt.Fprintln(w, "  (none)")
		return err
	}
	for _, edge := range edges {
		var b strings.Builder
		fmt.Fprintf(&b, "  - %s", edge.JobID)
		if edge.Kind != "" {
			fmt.Fprintf(&b, "  kind=%s", edge.Kind)
		}
		fmt.Fprintf(&b, "  state=%s  allow_failure=%t", edge.State, edge.AllowFailure)
		if includeStatus && edge.Status != "" {
			fmt.Fprintf(&b, "  status=%s", edge.Status)
		}
		if arts := formatArtifactInputsLabel(edge.ArtifactInputs); arts != "" {
			fmt.Fprintf(&b, "  artifacts=%s", arts)
		}
		if outs := formatOutputInputsLabel(edge.OutputInputs); outs != "" {
			fmt.Fprintf(&b, "  outputs=%s", outs)
		}
		if _, err := fmt.Fprintln(w, b.String()); err != nil {
			return err
		}
	}
	return nil
}

func writeMultiHopSummary(w io.Writer, nodes []Node) error {
	var extra []Node
	for _, n := range nodes {
		if n.Depth < -1 || n.Depth > 1 {
			extra = append(extra, n)
		}
	}
	if len(extra) == 0 {
		return nil
	}
	if _, err := fmt.Fprintf(w, "Multi-hop nodes (%d):\n", len(extra)); err != nil {
		return err
	}
	for _, n := range extra {
		if _, err := fmt.Fprintf(w, "  - %s  depth=%d  kind=%s  state=%s\n", n.ID, n.Depth, n.Kind, n.State); err != nil {
			return err
		}
	}
	return nil
}

func indexNodes(nodes []Node) map[string]Node {
	byID := make(map[string]Node, len(nodes))
	for _, n := range nodes {
		byID[n.ID] = n
	}
	return byID
}
