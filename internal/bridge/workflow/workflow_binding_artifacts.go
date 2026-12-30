package workflow

import (
	"fmt"
	"path"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

type PortableWorkflowArtifactUpload struct {
	Name  string
	Paths []string
}

type PortableWorkflowArtifactDownload struct {
	Name  string
	Input domain.ArtifactInput
}

type portableWorkflowArtifactStep struct {
	upload   *PortableWorkflowArtifactUpload
	download *PortableWorkflowArtifactDownload
}

func portableWorkflowArtifactActionStep(index int, step *yaml.Node, uses string) (*portableWorkflowArtifactStep, bool, error) {
	switch {
	case strings.HasPrefix(uses, "actions/upload-artifact@"):
		return portableWorkflowUploadArtifactStep(index, step, strings.TrimPrefix(uses, "actions/upload-artifact@"))
	case strings.HasPrefix(uses, "actions/download-artifact@"):
		return portableWorkflowDownloadArtifactStep(index, step, strings.TrimPrefix(uses, "actions/download-artifact@"))
	default:
		return nil, false, nil
	}
}

func portableWorkflowUploadArtifactStep(index int, step *yaml.Node, sha string) (*portableWorkflowArtifactStep, bool, error) {
	if !validSHA1Hex(sha) {
		return nil, true, fmt.Errorf("workflow upload-artifact step %d is not pinned to a full commit SHA", index)
	}
	withNode, ok := portableWorkflowArtifactStepWith(step)
	if !ok || withNode == nil {
		return nil, true, fmt.Errorf("workflow upload-artifact step %d has unsupported modifiers or missing with inputs", index)
	}
	name, paths, err := parsePortableUploadArtifactWith(index, withNode)
	if err != nil {
		return nil, true, err
	}
	if len(paths) == 0 {
		return nil, true, fmt.Errorf("workflow upload-artifact step %d requires path", index)
	}
	if name == "" {
		name = "artifact"
	}
	return &portableWorkflowArtifactStep{
		upload: &PortableWorkflowArtifactUpload{
			Name:  name,
			Paths: paths,
		},
	}, true, nil
}

func parsePortableUploadArtifactWith(index int, withNode *yaml.Node) (string, []string, error) {
	var name string
	var paths []string
	for i := 0; i+1 < len(withNode.Content); i += 2 {
		key := withNode.Content[i].Value
		val := withNode.Content[i+1]
		switch key {
		case "name":
			if !exactPortableArtifactScalar(val) {
				return "", nil, fmt.Errorf("workflow upload-artifact step %d name must be an exact scalar", index)
			}
			name = val.Value
		case "path":
			parsed, err := parsePortableUploadArtifactPaths(val)
			if err != nil {
				return "", nil, fmt.Errorf("workflow upload-artifact step %d path: %w", index, err)
			}
			paths = parsed
		case "if-no-files-found":
			if !exactPortableArtifactScalar(val) || (val.Value != "warn" && val.Value != "ignore" && val.Value != "error") {
				return "", nil, fmt.Errorf("workflow upload-artifact step %d if-no-files-found is unsupported", index)
			}
		case "retention-days", "overwrite":
			if val.Kind != yaml.ScalarNode || strings.Contains(val.Value, "${{") {
				return "", nil, fmt.Errorf("workflow upload-artifact step %d %s must be an exact scalar", index, key)
			}
		default:
			return "", nil, fmt.Errorf("workflow upload-artifact step %d has unsupported input %q", index, key)
		}
	}
	return name, paths, nil
}

func portableWorkflowDownloadArtifactStep(index int, step *yaml.Node, sha string) (*portableWorkflowArtifactStep, bool, error) {
	if !validSHA1Hex(sha) {
		return nil, true, fmt.Errorf("workflow download-artifact step %d is not pinned to a full commit SHA", index)
	}
	withNode, ok := portableWorkflowArtifactStepWith(step)
	if !ok {
		return nil, true, fmt.Errorf("workflow download-artifact step %d has unsupported modifiers", index)
	}
	name, dest, pattern, err := parsePortableDownloadArtifactWith(index, withNode)
	if err != nil {
		return nil, true, err
	}
	if name == "" && pattern == "" {
		pattern = "**"
	}
	return &portableWorkflowArtifactStep{
		download: &PortableWorkflowArtifactDownload{
			Name: name,
			Input: domain.ArtifactInput{
				Path:     pattern,
				Dest:     dest,
				Required: true,
			},
		},
	}, true, nil
}

func parsePortableDownloadArtifactWith(index int, withNode *yaml.Node) (name, dest, pattern string, err error) {
	if withNode == nil {
		return "", "", "", nil
	}
	for i := 0; i+1 < len(withNode.Content); i += 2 {
		key := withNode.Content[i].Value
		val := withNode.Content[i+1]
		switch key {
		case "name":
			if !exactPortableArtifactScalar(val) {
				return "", "", "", fmt.Errorf("workflow download-artifact step %d name must be an exact scalar", index)
			}
			name = val.Value
		case "path":
			if !exactPortableArtifactScalar(val) {
				return "", "", "", fmt.Errorf("workflow download-artifact step %d path must be an exact scalar", index)
			}
			if err := domain.ValidateArtifactDestPath(val.Value); err != nil {
				return "", "", "", fmt.Errorf("workflow download-artifact step %d path: %w", index, err)
			}
			dest = val.Value
		case "pattern":
			if !exactPortableArtifactScalar(val) {
				return "", "", "", fmt.Errorf("workflow download-artifact step %d pattern must be an exact scalar", index)
			}
			if err := domain.ValidateArtifactPathPattern(val.Value); err != nil {
				return "", "", "", fmt.Errorf("workflow download-artifact step %d pattern: %w", index, err)
			}
			pattern = val.Value
		default:
			// External/cross-run inputs such as run-id, repository, and github-token fail closed here.
			return "", "", "", fmt.Errorf("workflow download-artifact step %d has unsupported or external input %q", index, key)
		}
	}
	return name, dest, pattern, nil
}

func portableWorkflowArtifactStepWith(step *yaml.Node) (*yaml.Node, bool) {
	var withNode *yaml.Node
	for i := 0; i+1 < len(step.Content); i += 2 {
		switch step.Content[i].Value {
		case "name", "uses", "id":
		case "with":
			if step.Content[i+1] == nil || step.Content[i+1].Kind != yaml.MappingNode {
				return nil, false
			}
			withNode = step.Content[i+1]
		default:
			return nil, false
		}
	}
	return withNode, true
}

func exactPortableArtifactScalar(node *yaml.Node) bool {
	if node == nil || node.Kind != yaml.ScalarNode || node.Tag != "!!str" {
		return false
	}
	return node.Value != "" && !strings.Contains(node.Value, "${{") && !strings.ContainsRune(node.Value, '\x00')
}

func parsePortableUploadArtifactPaths(node *yaml.Node) ([]string, error) {
	if !exactPortableArtifactScalar(node) {
		return nil, fmt.Errorf("must be an exact non-empty string")
	}
	var out []string
	for rawLine := range strings.SplitSeq(node.Value, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "!") {
			return nil, fmt.Errorf("negated path %q is not supported", line)
		}
		if err := domain.ValidateArtifactPathPattern(line); err != nil {
			return nil, err
		}
		out = append(out, line)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("must declare at least one artifact path")
	}
	return out, nil
}

func (d *portableWorkflowDerivation) addArtifactStep(step *portableWorkflowArtifactStep, index int) error {
	if !d.checkoutSeen {
		return fmt.Errorf("workflow artifact step %d precedes pinned checkout materialization", index)
	}
	d.mappedArtifactSteps++
	if step.upload != nil {
		d.artifactUploads = append(d.artifactUploads, *step.upload)
		for _, p := range step.upload.Paths {
			if !d.artifactPathSeen[p] {
				d.artifactPathSeen[p] = true
				d.artifactPaths = append(d.artifactPaths, p)
			}
		}
	}
	if step.download != nil {
		d.artifactDownloads = append(d.artifactDownloads, *step.download)
		if step.download.Input.Path != "" {
			d.artifactInputs = append(d.artifactInputs, step.download.Input)
		}
	}
	return nil
}

// ResolveNamedWorkflowArtifactInputs maps workflow download-artifact steps
// against upstream upload-artifact declarations by artifact name, ensuring a
// named download selects only the named artifact's paths and fails closed if
// the named artifact is not produced upstream.
func ResolveNamedWorkflowArtifactInputs(downloads []PortableWorkflowArtifactDownload, upstreamUploads []PortableWorkflowArtifactUpload) ([]domain.ArtifactInput, error) {
	byName := make(map[string][]string, len(upstreamUploads))
	for _, up := range upstreamUploads {
		byName[up.Name] = append(byName[up.Name], up.Paths...)
	}
	out := make([]domain.ArtifactInput, 0, len(downloads))
	for _, dl := range downloads {
		if dl.Name == "" {
			pathPattern := dl.Input.Path
			if pathPattern == "" {
				pathPattern = "**"
			}
			out = append(out, domain.ArtifactInput{
				Path:     pathPattern,
				Dest:     dl.Input.Dest,
				Required: dl.Input.Required,
			})
			continue
		}
		paths := byName[dl.Name]
		if len(paths) == 0 {
			return nil, fmt.Errorf("download-artifact %q does not match any upstream upload-artifact", dl.Name)
		}
		matched, err := filterNamedUploadPaths(dl.Name, dl.Input.Path, paths)
		if err != nil {
			return nil, err
		}
		for _, p := range matched {
			out = append(out, domain.ArtifactInput{
				Path:     p,
				Dest:     dl.Input.Dest,
				Required: dl.Input.Required,
			})
		}
	}
	return out, nil
}

func filterNamedUploadPaths(name, pattern string, paths []string) ([]string, error) {
	seen := make(map[string]bool, len(paths))
	var matched []string
	add := func(p string) {
		if !seen[p] {
			seen[p] = true
			matched = append(matched, p)
		}
	}
	if pattern == "" {
		for _, p := range paths {
			add(p)
		}
		return matched, nil
	}
	for _, p := range paths {
		if matchWorkflowArtifactPattern(pattern, p) {
			add(p)
			continue
		}
		if strings.ContainsAny(p, "*?[") && (matchWorkflowArtifactPattern(p, pattern) || (strings.ContainsAny(pattern, "*?[") && workflowArtifactGlobsOverlap(p, pattern))) {
			add(pattern)
		}
	}
	if len(matched) == 0 {
		return nil, fmt.Errorf("download-artifact %q pattern %q does not match any path in upstream upload-artifact", name, pattern)
	}
	return matched, nil
}

func workflowArtifactGlobsOverlap(a, b string) bool {
	segsA, segsB := strings.Split(a, "/"), strings.Split(b, "/")
	lenA, lenB := len(segsA), len(segsB)
	dp := make([][]bool, lenA+1)
	for i := range dp {
		dp[i] = make([]bool, lenB+1)
	}
	dp[lenA][lenB] = true
	for i := lenA; i >= 0; i-- {
		for j := lenB; j >= 0; j-- {
			if i == lenA && j == lenB {
				continue
			}
			dp[i][j] = workflowGlobSegmentCellOverlap(segsA, segsB, i, j, dp)
		}
	}
	return dp[0][0]
}

func workflowGlobSegmentCellOverlap(segsA, segsB []string, i, j int, dp [][]bool) bool {
	lenA, lenB := len(segsA), len(segsB)
	if i < lenA && segsA[i] == "**" {
		return dp[i+1][j] || (j < lenB && dp[i][j+1])
	}
	if j < lenB && segsB[j] == "**" {
		return dp[i][j+1] || (i < lenA && dp[i+1][j])
	}
	if i == lenA || j == lenB {
		return false
	}
	return dp[i+1][j+1] && workflowGlobSingleSegmentOverlap(segsA[i], segsB[j])
}

func workflowGlobSingleSegmentOverlap(a, b string) bool {
	if a == b {
		return true
	}
	if ok, err := path.Match(a, b); err == nil && ok {
		return true
	}
	if ok, err := path.Match(b, a); err == nil && ok {
		return true
	}
	atomsA, okA := tokenizeGlobSegment(a)
	atomsB, okB := tokenizeGlobSegment(b)
	if !okA || !okB {
		return false
	}
	lenA, lenB := len(atomsA), len(atomsB)
	dp := make([][]bool, lenA+1)
	for i := range dp {
		dp[i] = make([]bool, lenB+1)
	}
	dp[lenA][lenB] = true
	for i := lenA; i >= 0; i-- {
		for j := lenB; j >= 0; j-- {
			if i == lenA && j == lenB {
				continue
			}
			dp[i][j] = workflowGlobAtomCellOverlap(atomsA, atomsB, i, j, dp)
		}
	}
	return dp[0][0]
}

func workflowGlobAtomCellOverlap(atomsA, atomsB []string, i, j int, dp [][]bool) bool {
	lenA, lenB := len(atomsA), len(atomsB)
	if i < lenA && atomsA[i] == "*" {
		return dp[i+1][j] || (j < lenB && dp[i][j+1])
	}
	if j < lenB && atomsB[j] == "*" {
		return dp[i][j+1] || (i < lenA && dp[i+1][j])
	}
	if i == lenA || j == lenB || !dp[i+1][j+1] {
		return false
	}
	return globAtomsIntersect(atomsA[i], atomsB[j])
}

func tokenizeGlobSegment(seg string) ([]string, bool) {
	var atoms []string
	for i := 0; i < len(seg); i++ {
		switch seg[i] {
		case '\\':
			if i+1 >= len(seg) {
				return nil, false
			}
			atoms = append(atoms, seg[i:i+2])
			i++
		case '[':
			end := strings.IndexByte(seg[i+1:], ']')
			if end < 0 {
				return nil, false
			}
			atoms = append(atoms, seg[i:i+end+2])
			i += end + 1
		default:
			atoms = append(atoms, seg[i:i+1])
		}
	}
	return atoms, true
}

func globAtomsIntersect(a, b string) bool {
	if a == "?" || b == "?" || a == b {
		return true
	}
	for ch := byte(0x20); ch <= 0x7e; ch++ {
		if ch == '/' {
			continue
		}
		s := string(ch)
		okA, errA := path.Match(a, s)
		okB, errB := path.Match(b, s)
		if errA == nil && okA && errB == nil && okB {
			return true
		}
	}
	return false
}

func matchWorkflowArtifactPattern(pattern, candidate string) bool {
	if pattern == candidate {
		return true
	}
	if !strings.Contains(pattern, "**") {
		ok, err := path.Match(pattern, candidate)
		return err == nil && ok
	}
	return matchWorkflowDoublestarSegments(strings.Split(pattern, "/"), strings.Split(candidate, "/"))
}

func matchWorkflowDoublestarSegments(patSegs, candSegs []string) bool {
	pLen, cLen := len(patSegs), len(candSegs)
	dp := make([]bool, cLen+1)
	next := make([]bool, cLen+1)
	dp[cLen] = true
	for i := pLen - 1; i >= 0; i-- {
		clear(next)
		if patSegs[i] == "**" {
			next[cLen] = dp[cLen]
			for j := cLen - 1; j >= 0; j-- {
				next[j] = dp[j] || next[j+1]
			}
		} else {
			for j := cLen - 1; j >= 0; j-- {
				if dp[j+1] {
					ok, err := path.Match(patSegs[i], candSegs[j])
					if err == nil && ok {
						next[j] = true
					}
				}
			}
		}
		dp, next = next, dp
	}
	return dp[0]
}
