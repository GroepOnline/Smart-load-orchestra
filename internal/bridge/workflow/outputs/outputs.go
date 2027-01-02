package outputs

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
	domainoutputs "github.com/GroepOnline/Smart-load-orchestra/internal/outputs"
)

// NeedsRef identifies a single needs.<id>.outputs.<key> reference.
type NeedsRef struct {
	NeedID string
	Key    string
}

func yamlMapVal(mapping *yaml.Node, key string) *yaml.Node {
	if mapping == nil || mapping.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(mapping.Content); i += 2 {
		if mapping.Content[i].Value == key {
			return mapping.Content[i+1]
		}
	}
	return nil
}

// ParseJobOutputs parses and validates a workflow job's outputs mapping.
func ParseJobOutputs(root *yaml.Node, jobID string) (map[string]string, error) {
	jobs := yamlMapVal(root, "jobs")
	job := yamlMapVal(jobs, jobID)
	outputsNode := yamlMapVal(job, "outputs")
	if outputsNode == nil {
		return nil, nil
	}
	if outputsNode.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("workflow job %q outputs must be a mapping", jobID)
	}
	if len(outputsNode.Content)/2 > domainoutputs.MaxKeys {
		return nil, fmt.Errorf("workflow job %q outputs exceeds maximum of %d keys", jobID, domainoutputs.MaxKeys)
	}
	out := make(map[string]string, len(outputsNode.Content)/2)
	for i := 0; i+1 < len(outputsNode.Content); i += 2 {
		keyNode := outputsNode.Content[i]
		valNode := outputsNode.Content[i+1]
		if keyNode.Kind != yaml.ScalarNode || keyNode.Tag != "!!str" {
			return nil, fmt.Errorf("workflow job %q outputs contains a non-string key", jobID)
		}
		if err := domainoutputs.ValidateKey(keyNode.Value); err != nil {
			return nil, fmt.Errorf("workflow job %q output key %q is invalid: %w", jobID, keyNode.Value, err)
		}
		if valNode.Kind != yaml.ScalarNode || valNode.Tag != "!!str" || valNode.Value == "" || strings.ContainsRune(valNode.Value, '\x00') {
			return nil, fmt.Errorf("workflow job %q output %q must be a non-empty string", jobID, keyNode.Value)
		}
		out[keyNode.Value] = valNode.Value
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// ParseNeedsExpr parses a needs.<id>.outputs.<key> expression.
func ParseNeedsExpr(expr string) (string, string, bool) {
	trimmed := strings.TrimSpace(expr)
	if !strings.HasPrefix(trimmed, "needs.") {
		return "", "", false
	}
	parts := strings.Split(trimmed, ".")
	if len(parts) != 4 || parts[0] != "needs" || parts[2] != "outputs" {
		return "", "", false
	}
	if parts[1] == "" || domainoutputs.ValidateKey(parts[3]) != nil {
		return "", "", false
	}
	return parts[1], parts[3], true
}

// ExtractNeedsRefs scans all ${{ ... }} expressions in s and returns them if
// and only if every expression is a valid needs.<id>.outputs.<key> reference.
func ExtractNeedsRefs(s string) ([]NeedsRef, bool) {
	if !strings.Contains(s, "${{") {
		return nil, true
	}
	var refs []NeedsRef
	rest := s
	for {
		start := strings.Index(rest, "${{")
		if start < 0 {
			break
		}
		afterOpen := rest[start+3:]
		before, after, ok0 := strings.Cut(afterOpen, "}}")
		if !ok0 {
			return nil, false
		}
		needID, key, ok := ParseNeedsExpr(before)
		if !ok {
			return nil, false
		}
		refs = append(refs, NeedsRef{NeedID: needID, Key: key})
		rest = after
	}
	return refs, true
}

func parseExactNeedsExprValue(val string) (string, string, bool) {
	trimmed := strings.TrimSpace(val)
	if !strings.HasPrefix(trimmed, "${{") || !strings.HasSuffix(trimmed, "}}") {
		return "", "", false
	}
	inner := trimmed[3 : len(trimmed)-2]
	if strings.Contains(inner, "${{") || strings.Contains(inner, "}}") {
		return "", "", false
	}
	return ParseNeedsExpr(inner)
}

// ParseEnvWithNeeds parses a workflow env mapping, separating literal values
// from ${{ needs.<id>.outputs.<key> }} bindings.
func ParseEnvWithNeeds(
	env *yaml.Node,
	scope string,
	allowedNeeds map[string]bool,
	validEnvName func(string) bool,
) (map[string]string, map[string][]domain.OutputInput, error) {
	values := map[string]string{}
	if env == nil {
		return values, nil, nil
	}
	if env.Kind != yaml.MappingNode {
		return nil, nil, fmt.Errorf("%s env must be a mapping", scope)
	}
	var byNeed map[string][]domain.OutputInput
	for i := 0; i+1 < len(env.Content); i += 2 {
		key := env.Content[i]
		value := env.Content[i+1]
		if key.Kind != yaml.ScalarNode || key.Tag != "!!str" || !validEnvName(key.Value) {
			return nil, nil, fmt.Errorf("%s env contains an unsupported variable name", scope)
		}
		if value.Kind != yaml.ScalarNode || value.Tag != "!!str" || strings.ContainsRune(value.Value, '\x00') {
			return nil, nil, fmt.Errorf("%s env variable %q is not an exact literal string", scope, key.Value)
		}
		if !strings.Contains(value.Value, "${{") {
			values[key.Value] = value.Value
			continue
		}
		needID, outKey, ok := parseExactNeedsExprValue(value.Value)
		if !ok {
			return nil, nil, fmt.Errorf("%s env variable %q is not an exact literal string", scope, key.Value)
		}
		if !allowedNeeds[needID] {
			return nil, nil, fmt.Errorf("%s env variable %q references undeclared need %q", scope, key.Value, needID)
		}
		if byNeed == nil {
			byNeed = make(map[string][]domain.OutputInput)
		}
		byNeed[needID] = appendUnique(byNeed[needID], domain.OutputInput{
			Key:        outKey,
			Env:        key.Value,
			NeedsJobID: needID,
			Required:   true,
		})
	}
	return values, byNeed, nil
}

// ExtractRunNeeds rejects inline ${{ ... }} expressions in run scripts.
// Upstream outputs must be bound explicitly through step or job env: mappings.
func ExtractRunNeeds(script string, _ map[string]bool) (map[string][]domain.OutputInput, error) {
	if !strings.Contains(script, "${{") {
		return nil, nil
	}
	if refs, ok := ExtractNeedsRefs(script); ok && len(refs) > 0 {
		return nil, errors.New("inline ${{ needs.<id>.outputs.<key> }} expressions in run scripts are not allowed; bind upstream outputs via env: instead")
	}
	return nil, errors.New("unsupported expression in run script")
}

// ContainsUnsupportedGitHubRef reports whether script references any $GITHUB_*
// or ${GITHUB_*} variable other than GITHUB_OUTPUT or GITHUB_STEP_SUMMARY.
func ContainsUnsupportedGitHubRef(script string) bool {
	for rest := script; ; {
		idx := strings.Index(rest, "$GITHUB_")
		if idx < 0 {
			break
		}
		after := rest[idx+len("$GITHUB_"):]
		next, ok := consumeAllowedGitHubRef(after, false)
		if !ok {
			return true
		}
		rest = next
	}
	for rest := script; ; {
		idx := strings.Index(rest, "${GITHUB_")
		if idx < 0 {
			break
		}
		after := rest[idx+len("${GITHUB_"):]
		next, ok := consumeAllowedGitHubRef(after, true)
		if !ok {
			return true
		}
		rest = next
	}
	return false
}

func consumeAllowedGitHubRef(after string, braced bool) (string, bool) {
	for _, allowed := range []string{"OUTPUT", "STEP_SUMMARY"} {
		if braced {
			suffix := allowed + "}"
			if strings.HasPrefix(after, suffix) {
				return after[len(suffix):], true
			}
			continue
		}
		if strings.HasPrefix(after, allowed) && (len(after) == len(allowed) || !isShellIdentChar(after[len(allowed)])) {
			return after[len(allowed):], true
		}
	}
	return "", false
}

func isShellIdentChar(b byte) bool {
	return b == '_' || (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9')
}

func appendUnique(existing []domain.OutputInput, candidate domain.OutputInput) []domain.OutputInput {
	if slices.Contains(existing, candidate) {
		return existing
	}
	return append(existing, candidate)
}

// MergeByNeed merges src output inputs into dst without duplicates.
func MergeByNeed(dst, src map[string][]domain.OutputInput) map[string][]domain.OutputInput {
	if len(src) == 0 {
		return dst
	}
	if dst == nil {
		dst = make(map[string][]domain.OutputInput, len(src))
	}
	for needID, items := range src {
		for _, item := range items {
			dst[needID] = appendUnique(dst[needID], item)
		}
	}
	return dst
}

// AllowedNeedsSet converts a slice of need IDs into a lookup set.
func AllowedNeedsSet(needs []string) map[string]bool {
	if len(needs) == 0 {
		return nil
	}
	set := make(map[string]bool, len(needs))
	for _, n := range needs {
		set[n] = true
	}
	return set
}

// BuildDependsOn translates workflow job needs and extracted output bindings
// into canonical domain.JobDependency entries.
func BuildDependsOn(
	needs []string,
	jobIDByNeed map[string]string,
	outputInputsByNeed map[string][]domain.OutputInput,
) ([]domain.JobDependency, error) {
	if len(needs) == 0 {
		return nil, nil
	}
	deps := make([]domain.JobDependency, 0, len(needs))
	for _, needID := range needs {
		upstreamJobID := jobIDByNeed[needID]
		if upstreamJobID == "" {
			return nil, fmt.Errorf("workflow need %q has no mapped upstream job id", needID)
		}
		deps = append(deps, domain.JobDependency{
			JobID:        upstreamJobID,
			OutputInputs: slices.Clone(outputInputsByNeed[needID]),
		})
	}
	return deps, nil
}
