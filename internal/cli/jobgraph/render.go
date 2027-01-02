package jobgraph

import (
	"fmt"
	"io"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func writeTree(w io.Writer, graph Graph) error {
	byID := indexNodes(graph.Nodes)
	root, ok := byID[graph.RootJobID]
	if !ok {
		root = Node{ID: graph.RootJobID, State: "missing"}
	}
	if _, err := fmt.Fprintln(w, formatTreeNodeLabel(root)); err != nil {
		return err
	}
	if trig := formatTriggerSummary(root.TriggerContext); trig != "" {
		if _, err := fmt.Fprintf(w, "  trigger: %s\n", trig); err != nil {
			return err
		}
	}
	upByTo := make(map[string][]Edge)
	downByFrom := make(map[string][]Edge)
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

func writeTreeBranchSection(w io.Writer, header, rootID string, adj map[string][]Edge, byID map[string]Node, upstream bool) error {
	edges := adj[rootID]
	if len(edges) == 0 {
		return nil
	}
	if _, err := fmt.Fprintln(w, header); err != nil {
		return err
	}
	return renderTreeChildren(w, edges, adj, byID, upstream, "", map[string]bool{rootID: true})
}

func renderTreeChildren(w io.Writer, edges []Edge, adj map[string][]Edge, byID map[string]Node, upstream bool, prefix string, expanded map[string]bool) error {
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
		node, ok := byID[targetID]
		if !ok {
			node = Node{ID: targetID, State: "missing"}
		}
		line := prefix + connector + formatTreeNodeLabel(node) + formatTreeEdgeMeta(edge)
		if expanded[targetID] {
			line += " (already shown)"
		}
		if _, err := fmt.Fprintln(w, line); err != nil {
			return err
		}
		if expanded[targetID] {
			continue
		}
		if children := adj[targetID]; len(children) > 0 {
			expanded[targetID] = true
			if err := renderTreeChildren(w, children, adj, byID, upstream, nextPrefix, expanded); err != nil {
				return err
			}
		}
	}
	return nil
}

func formatTreeNodeLabel(n Node) string {
	label := fmt.Sprintf("%s (%s)", n.ID, n.State)
	if n.Kind == string(domain.JobKindApprovalGate) {
		label = "[approval_gate] " + label
	}
	return label
}

func formatTreeEdgeMeta(e Edge) string {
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
	if outs := formatOutputInputsLabel(e.OutputInputs); outs != "" {
		tags = append(tags, "outputs="+outs)
	}
	if len(tags) == 0 {
		return ""
	}
	return " [" + strings.Join(tags, ", ") + "]"
}

func writeMermaid(w io.Writer, graph Graph) error {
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

func escapeMermaidLabel(s string) string {
	r := strings.NewReplacer(
		"\r\n", " ",
		"\r", " ",
		"\n", " ",
		"\"", "&quot;",
		"|", "&#124;",
	)
	return r.Replace(s)
}

func writeMermaidNode(w io.Writer, n Node) error {
	id := escapeMermaidLabel(n.ID)
	state := escapeMermaidLabel(n.State)
	if n.Kind == string(domain.JobKindApprovalGate) {
		label := fmt.Sprintf("%s\\napproval_gate (%s)", id, state)
		_, err := fmt.Fprintf(w, "  %s{\"%s\"}\n", n.ID, label)
		return err
	}
	label := fmt.Sprintf("%s\\n%s", id, state)
	_, err := fmt.Fprintf(w, "  %s[\"%s\"]\n", n.ID, label)
	return err
}

func writeMermaidEdge(w io.Writer, e Edge) error {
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
	if outs := formatOutputInputsLabel(e.OutputInputs); outs != "" {
		parts = append(parts, "outputs: "+outs)
	}
	if len(parts) > 0 {
		label := escapeMermaidLabel(strings.Join(parts, "; "))
		_, err := fmt.Fprintf(w, "  %s %s|\"%s\"| %s\n", e.FromJobID, arrow, label, e.ToJobID)
		return err
	}
	_, err := fmt.Fprintf(w, "  %s %s %s\n", e.FromJobID, arrow, e.ToJobID)
	return err
}
