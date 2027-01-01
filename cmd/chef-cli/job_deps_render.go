package main

import (
	"fmt"
	"io"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func writeJobDepsTree(w io.Writer, graph cliJobGraph) error {
	byID := indexGraphNodes(graph.Nodes)
	root := byID[graph.RootJobID]
	if _, err := fmt.Fprintln(w, formatTreeNodeLabel(root)); err != nil {
		return err
	}
	if trig := formatTriggerSummary(root.TriggerContext); trig != "" {
		if _, err := fmt.Fprintf(w, "  trigger: %s\n", trig); err != nil {
			return err
		}
	}
	upByTo := make(map[string][]cliJobGraphEdge)
	downByFrom := make(map[string][]cliJobGraphEdge)
	for _, e := range graph.Edges {
		upByTo[e.ToJobID] = append(upByTo[e.ToJobID], e)
		downByFrom[e.FromJobID] = append(downByFrom[e.FromJobID], e)
	}
	if err := writeTreeBranchSection(w, "Upstream:", graph.RootJobID, upByTo, byID, true); err != nil {
		return err
	}
	if err := writeTreeBranchSection(w, "Downstream:", graph.RootJobID, downByFrom, byID, false); err != nil {
		return err
	}
	if graph.Truncated {
		if _, err := fmt.Fprintf(w, "Warning: graph truncated (%s)\n", graph.TruncationReason); err != nil {
			return err
		}
	}
	return nil
}

func writeTreeBranchSection(w io.Writer, header, rootID string, adj map[string][]cliJobGraphEdge, byID map[string]cliJobGraphNode, upstream bool) error {
	edges := adj[rootID]
	if len(edges) == 0 {
		return nil
	}
	if _, err := fmt.Fprintln(w, header); err != nil {
		return err
	}
	return renderTreeChildren(w, edges, adj, byID, upstream, "", map[string]bool{rootID: true})
}

func renderTreeChildren(w io.Writer, edges []cliJobGraphEdge, adj map[string][]cliJobGraphEdge, byID map[string]cliJobGraphNode, upstream bool, prefix string, pathSeen map[string]bool) error {
	for i, edge := range edges {
		isLast := i == len(edges)-1
		connector := "├── "
		nextPrefix := prefix + "│   "
		if isLast {
			connector = "└── "
			nextPrefix = prefix + "    "
		}
		targetID := edge.ToJobID
		if upstream {
			targetID = edge.FromJobID
		}
		node := byID[targetID]
		line := prefix + connector + formatTreeNodeLabel(node) + formatTreeEdgeMeta(edge)
		if _, err := fmt.Fprintln(w, line); err != nil {
			return err
		}
		if pathSeen[targetID] {
			continue
		}
		if children := adj[targetID]; len(children) > 0 {
			pathSeen[targetID] = true
			if err := renderTreeChildren(w, children, adj, byID, upstream, nextPrefix, pathSeen); err != nil {
				return err
			}
			delete(pathSeen, targetID)
		}
	}
	return nil
}

func formatTreeNodeLabel(n cliJobGraphNode) string {
	label := fmt.Sprintf("%s (%s)", n.ID, n.State)
	if n.Kind == string(domain.JobKindApprovalGate) {
		label = "[approval_gate] " + label
	}
	return label
}

func formatTreeEdgeMeta(e cliJobGraphEdge) string {
	var tags []string
	if e.Status != "" {
		tags = append(tags, displayEdgeStatus(e.Status))
	}
	if e.AllowFailure {
		tags = append(tags, "allow_failure")
	}
	if arts := formatArtifactInputsLabel(e.ArtifactInputs); arts != "" {
		tags = append(tags, "artifacts="+arts)
	}
	if len(tags) == 0 {
		return ""
	}
	return " [" + strings.Join(tags, ", ") + "]"
}

func writeJobDepsMermaid(w io.Writer, graph cliJobGraph) error {
	if _, err := fmt.Fprintln(w, "flowchart TD"); err != nil {
		return err
	}
	for _, n := range graph.Nodes {
		if err := writeMermaidNode(w, n); err != nil {
			return err
		}
	}
	for _, e := range graph.Edges {
		if err := writeMermaidEdge(w, e); err != nil {
			return err
		}
	}
	if graph.RootJobID != "" {
		if _, err := fmt.Fprintf(w, "  style %s stroke-width:3px\n", graph.RootJobID); err != nil {
			return err
		}
	}
	if graph.Truncated {
		if _, err := fmt.Fprintf(w, "  %%%% Warning: graph truncated (%s)\n", graph.TruncationReason); err != nil {
			return err
		}
	}
	return nil
}

func writeMermaidNode(w io.Writer, n cliJobGraphNode) error {
	if n.Kind == string(domain.JobKindApprovalGate) {
		label := fmt.Sprintf("%s\\napproval_gate (%s)", n.ID, n.State)
		_, err := fmt.Fprintf(w, "  %s{\"%s\"}\n", n.ID, label)
		return err
	}
	label := fmt.Sprintf("%s\\n%s", n.ID, n.State)
	_, err := fmt.Fprintf(w, "  %s[\"%s\"]\n", n.ID, label)
	return err
}

func writeMermaidEdge(w io.Writer, e cliJobGraphEdge) error {
	arrow := "-->"
	if e.AllowFailure {
		arrow = "-.->"
	}
	var parts []string
	if e.Status != "" {
		parts = append(parts, displayEdgeStatus(e.Status))
	}
	if arts := formatArtifactInputsLabel(e.ArtifactInputs); arts != "" {
		parts = append(parts, "artifacts: "+arts)
	}
	if len(parts) > 0 {
		_, err := fmt.Fprintf(w, "  %s %s|\"%s\"| %s\n", e.FromJobID, arrow, strings.Join(parts, "; "), e.ToJobID)
		return err
	}
	_, err := fmt.Fprintf(w, "  %s %s %s\n", e.FromJobID, arrow, e.ToJobID)
	return err
}
