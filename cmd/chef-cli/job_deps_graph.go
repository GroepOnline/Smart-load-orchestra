package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/spf13/pflag"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type cliGraphTriggerSummary struct {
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

type cliJobGraphNode struct {
	ID             string                  `json:"id"`
	TenantID       string                  `json:"tenant_id"`
	Kind           string                  `json:"kind"`
	State          string                  `json:"state"`
	Depth          int                     `json:"depth"`
	TriggerContext *cliGraphTriggerSummary `json:"trigger_context,omitempty"`
}

type cliJobGraphEdge struct {
	FromJobID      string                 `json:"from_job_id"`
	ToJobID        string                 `json:"to_job_id"`
	AllowFailure   bool                   `json:"allow_failure"`
	ArtifactInputs []domain.ArtifactInput `json:"artifact_inputs,omitempty"`
	Status         string                 `json:"status"`
}

type cliJobGraph struct {
	RootJobID        string            `json:"root_job_id"`
	Direction        string            `json:"direction"`
	MaxDepth         int               `json:"max_depth"`
	MaxNodes         int               `json:"max_nodes"`
	IncludeTerminal  bool              `json:"include_terminal"`
	Nodes            []cliJobGraphNode `json:"nodes"`
	Edges            []cliJobGraphEdge `json:"edges"`
	Truncated        bool              `json:"truncated"`
	TruncationReason string            `json:"truncation_reason,omitempty"`
}

type jobDepEdgeView struct {
	JobID          string                 `json:"job_id"`
	Kind           string                 `json:"kind,omitempty"`
	State          string                 `json:"state"`
	AllowFailure   bool                   `json:"allow_failure"`
	Status         string                 `json:"status,omitempty"`
	ArtifactInputs []domain.ArtifactInput `json:"artifact_inputs,omitempty"`
}

type jobDepsReport struct {
	JobID            string                  `json:"job_id"`
	Kind             string                  `json:"kind,omitempty"`
	State            string                  `json:"state"`
	TriggerContext   *cliGraphTriggerSummary `json:"trigger_context,omitempty"`
	Upstream         []jobDepEdgeView        `json:"upstream"`
	Downstream       []jobDepEdgeView        `json:"downstream"`
	Nodes            []cliJobGraphNode       `json:"nodes,omitempty"`
	Edges            []cliJobGraphEdge       `json:"edges,omitempty"`
	Truncated        bool                    `json:"truncated,omitempty"`
	TruncationReason string                  `json:"truncation_reason,omitempty"`
}

func fetchJobGraph(ctx context.Context, ep, jobID, direction string, depth int) (cliJobGraph, bool, error) {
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
	res, err := apiDo(ctx, http.MethodGet, ep+path, nil, nil, false)
	if err != nil {
		return cliJobGraph{}, false, err
	}
	body, err := readBody(res)
	_ = res.Body.Close()
	if err != nil {
		return cliJobGraph{}, false, err
	}
	if res.StatusCode == http.StatusNotFound {
		return cliJobGraph{}, false, nil
	}
	if res.StatusCode < http.StatusOK || res.StatusCode >= http.StatusMultipleChoices {
		return cliJobGraph{}, false, responseError(http.MethodGet, "/v1/control/jobs/"+jobID+"/graph", res, body)
	}
	var graph cliJobGraph
	if err := json.Unmarshal(body, &graph); err != nil {
		return cliJobGraph{}, false, fmt.Errorf("decode job graph %s: %w", jobID, err)
	}
	return graph, true, nil
}

func jobDepsCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := pflag.NewFlagSet("job deps", pflag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "control plane base URL (env "+envControlEndpoint+")")
	format := fs.String("format", "table", "output format (table|tree|mermaid|json)")
	depth := fs.Int("depth", 0, "maximum hop depth in each direction (default: server default)")
	direction := fs.String("direction", "both", "traversal direction (both|upstream|downstream)")
	asJSON := fs.Bool("json", false, "emit dependency report as JSON (alias for --format json)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, pflag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 1 {
		return fmt.Errorf("job deps requires exactly one job id")
	}
	effectiveFormat, err := resolveJobDepsFormat(*format, fs.Changed("format"), *asJSON)
	if err != nil {
		return err
	}
	if *depth < 0 {
		return fmt.Errorf("invalid --depth %d: must be >= 0", *depth)
	}
	dir := strings.TrimSpace(*direction)
	switch dir {
	case "both", "upstream", "downstream":
	default:
		return fmt.Errorf("invalid --direction %q (want both, upstream, or downstream)", *direction)
	}
	jobID, err := resourceID(fs.Arg(0), "job id")
	if err != nil {
		return err
	}
	ep, err := resolveEndpoint(*endpoint)
	if err != nil {
		return err
	}
	graph, found, err := fetchJobGraph(ctx, ep, jobID, dir, *depth)
	if err != nil {
		return err
	}
	if !found {
		return fmt.Errorf("job %s not found", jobID)
	}
	return renderJobGraphOutput(stdout, graph, effectiveFormat)
}

func resolveJobDepsFormat(rawFormat string, formatChanged, asJSON bool) (string, error) {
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

func renderJobGraphOutput(w io.Writer, graph cliJobGraph, format string) error {
	switch format {
	case "json":
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		return enc.Encode(buildJobDepsReport(graph))
	case "tree":
		return writeJobDepsTree(w, graph)
	case "mermaid":
		return writeJobDepsMermaid(w, graph)
	default:
		return writeJobDepsTable(w, buildJobDepsReport(graph))
	}
}

func buildJobDepsReport(graph cliJobGraph) jobDepsReport {
	byID := indexGraphNodes(graph.Nodes)
	root := byID[graph.RootJobID]
	upstream := make([]jobDepEdgeView, 0)
	downstream := make([]jobDepEdgeView, 0)
	for _, edge := range graph.Edges {
		if edge.ToJobID == graph.RootJobID {
			upNode := byID[edge.FromJobID]
			upstream = append(upstream, jobDepEdgeView{
				JobID:          edge.FromJobID,
				Kind:           upNode.Kind,
				State:          upNode.State,
				AllowFailure:   edge.AllowFailure,
				Status:         displayEdgeStatus(edge.Status),
				ArtifactInputs: edge.ArtifactInputs,
			})
		}
		if edge.FromJobID == graph.RootJobID {
			downNode := byID[edge.ToJobID]
			downstream = append(downstream, jobDepEdgeView{
				JobID:          edge.ToJobID,
				Kind:           downNode.Kind,
				State:          downNode.State,
				AllowFailure:   edge.AllowFailure,
				Status:         displayEdgeStatus(edge.Status),
				ArtifactInputs: edge.ArtifactInputs,
			})
		}
	}
	return jobDepsReport{
		JobID:            graph.RootJobID,
		Kind:             root.Kind,
		State:            root.State,
		TriggerContext:   root.TriggerContext,
		Upstream:         upstream,
		Downstream:       downstream,
		Nodes:            graph.Nodes,
		Edges:            graph.Edges,
		Truncated:        graph.Truncated,
		TruncationReason: graph.TruncationReason,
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

func formatTriggerSummary(tc *cliGraphTriggerSummary) string {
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

func writeJobDepsTable(w io.Writer, report jobDepsReport) error {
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

func writeDepEdgeSection(w io.Writer, title string, edges []jobDepEdgeView, includeStatus bool) error {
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
		if _, err := fmt.Fprintln(w, b.String()); err != nil {
			return err
		}
	}
	return nil
}

func writeMultiHopSummary(w io.Writer, nodes []cliJobGraphNode) error {
	var extra []cliJobGraphNode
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

func indexGraphNodes(nodes []cliJobGraphNode) map[string]cliJobGraphNode {
	byID := make(map[string]cliJobGraphNode, len(nodes))
	for _, n := range nodes {
		byID[n.ID] = n
	}
	return byID
}
