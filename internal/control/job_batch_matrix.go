package control

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// JobBatchMatrix defines multi-dimensional matrix expansion and strategy
// controls for one JobBatchItem.
type JobBatchMatrix struct {
	Dimensions  map[string][]string `json:"dimensions,omitempty"`
	Include     []map[string]string `json:"include,omitempty"`
	Exclude     []map[string]string `json:"exclude,omitempty"`
	FailFast    *bool               `json:"fail_fast,omitempty"`
	MaxParallel *int64              `json:"max_parallel,omitempty"`
}

func expandJobBatchMatrices(rawItems []JobBatchItem) ([]JobBatchItem, error) {
	if len(rawItems) == 0 {
		return nil, unprocessable(ErrCodeUnprocessable, "job batch must contain at least one item", nil)
	}
	if len(rawItems) > MaxJobBatchSize {
		return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("job batch exceeds maximum of %d items", MaxJobBatchSize), nil)
	}

	seenSourceKeys := make(map[string]struct{}, len(rawItems))
	expandedKeysBySource := make(map[string][]string, len(rawItems))
	expandedItems := make([]JobBatchItem, 0, len(rawItems))
	seenExpandedKeys := make(map[string]struct{}, len(rawItems))

	for _, item := range rawItems {
		if err := validateBatchItemKey(item.Key); err != nil {
			return nil, err
		}
		if _, dup := seenSourceKeys[item.Key]; dup {
			return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("duplicate batch item key %q", item.Key), nil)
		}
		seenSourceKeys[item.Key] = struct{}{}

		if item.Matrix == nil {
			if _, dup := seenExpandedKeys[item.Key]; dup {
				return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("expanded matrix key collides with batch item key %q", item.Key), nil)
			}
			seenExpandedKeys[item.Key] = struct{}{}
			expandedKeysBySource[item.Key] = []string{item.Key}
			expandedItems = append(expandedItems, item)
			if len(expandedItems) > MaxJobBatchSize {
				return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("expanded job batch exceeds maximum of %d items", MaxJobBatchSize), nil)
			}
			continue
		}

		cells, err := expandSingleMatrixItem(item, seenExpandedKeys, len(expandedItems))
		if err != nil {
			return nil, err
		}
		cellKeys := make([]string, len(cells))
		for i, cell := range cells {
			cellKeys[i] = cell.Key
		}
		expandedKeysBySource[item.Key] = cellKeys
		expandedItems = append(expandedItems, cells...)
	}

	return rewriteExpandedBatchDependencies(expandedItems, expandedKeysBySource)
}

func expandSingleMatrixItem(item JobBatchItem, seenExpandedKeys map[string]struct{}, currentTotal int) ([]JobBatchItem, error) {
	if item.Job.ID != "" {
		return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("matrix batch item %q cannot specify an explicit job id", item.Key), nil)
	}
	spec := item.Matrix
	if err := validateJobBatchMatrix(item.Key, spec); err != nil {
		return nil, err
	}
	combos, err := evaluateMatrixCombinations(item.Key, spec)
	if err != nil {
		return nil, err
	}
	if currentTotal+len(combos) > MaxJobBatchSize {
		return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("expanded job batch exceeds maximum of %d items", MaxJobBatchSize), nil)
	}

	failFast := true
	if spec.FailFast != nil {
		failFast = *spec.FailFast
	}
	var maxParallel *int64
	if spec.MaxParallel != nil {
		v := *spec.MaxParallel
		maxParallel = &v
	}

	out := make([]JobBatchItem, 0, len(combos))
	for idx, combo := range combos {
		cellKey := formatMatrixCellKey(item.Key, combo, idx, seenExpandedKeys)
		if err := validateBatchItemKey(cellKey); err != nil {
			return nil, err
		}
		seenExpandedKeys[cellKey] = struct{}{}

		job := cloneBatchMatrixJob(item.Job, combo)
		ff := failFast
		job.FailFast = &ff
		if maxParallel != nil {
			mp := *maxParallel
			job.MaxParallel = &mp
		}
		out = append(out, JobBatchItem{
			Key:             cellKey,
			Job:             job,
			DependsOn:       item.DependsOn,
			matrixSourceKey: item.Key,
		})
	}
	return out, nil
}

func validateJobBatchMatrix(itemKey string, spec *JobBatchMatrix) error {
	if len(spec.Dimensions) == 0 && len(spec.Include) == 0 {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("matrix batch item %q must specify dimensions or include", itemKey), nil)
	}
	if spec.MaxParallel != nil && (*spec.MaxParallel < 1 || *spec.MaxParallel > MaxJobBatchSize) {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("matrix batch item %q max_parallel must be between 1 and %d", itemKey, MaxJobBatchSize), nil)
	}
	if err := validateMatrixDimensions(itemKey, spec.Dimensions); err != nil {
		return err
	}
	if err := validateMatrixRuleList(itemKey, "exclude", spec.Exclude); err != nil {
		return err
	}
	return validateMatrixRuleList(itemKey, "include", spec.Include)
}

func validateMatrixDimensions(itemKey string, dims map[string][]string) error {
	for dimKey, values := range dims {
		if err := validateMatrixDimensionKey(itemKey, dimKey); err != nil {
			return err
		}
		if len(values) == 0 {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("matrix batch item %q dimension %q must have at least one value", itemKey, dimKey), nil)
		}
		for _, v := range values {
			if strings.TrimSpace(v) == "" {
				return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("matrix batch item %q dimension %q contains an empty value", itemKey, dimKey), nil)
			}
		}
	}
	return nil
}

func validateMatrixRuleList(itemKey, field string, rules []map[string]string) error {
	for i, rule := range rules {
		if len(rule) == 0 {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("matrix batch item %q %s[%d] must not be empty", itemKey, field, i), nil)
		}
		for k := range rule {
			if err := validateMatrixDimensionKey(itemKey, k); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateMatrixDimensionKey(itemKey, dimKey string) error {
	if dimKey == "" || len(dimKey) > 64 {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("matrix batch item %q dimension key %q must be 1..64 characters", itemKey, dimKey), nil)
	}
	for _, r := range dimKey {
		if r < 0x21 || r == 0x7f || r == '=' || r == ',' || r == '[' || r == ']' {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("matrix batch item %q dimension key %q contains invalid characters", itemKey, dimKey), nil)
		}
	}
	return nil
}

func evaluateMatrixCombinations(itemKey string, spec *JobBatchMatrix) ([]map[string]string, error) {
	combos, err := expandMatrixDimensions(itemKey, spec.Dimensions)
	if err != nil {
		return nil, err
	}
	combos = filterExcludedMatrixCells(combos, spec.Exclude)
	combos = applyMatrixIncludes(combos, spec.Include, spec.Dimensions)
	if len(combos) == 0 {
		return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("matrix batch item %q expands to zero cells", itemKey), nil)
	}
	return combos, nil
}

func expandMatrixDimensions(itemKey string, dims map[string][]string) ([]map[string]string, error) {
	dimKeys := slices.Sorted(maps.Keys(dims))
	if len(dimKeys) == 0 {
		return nil, nil
	}
	combos := []map[string]string{{}}
	for _, dk := range dimKeys {
		vals := dims[dk]
		if len(combos)*len(vals) > MaxJobBatchSize*4 {
			return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("matrix batch item %q cartesian product exceeds maximum of %d cells", itemKey, MaxJobBatchSize), nil)
		}
		next := make([]map[string]string, 0, len(combos)*len(vals))
		for _, base := range combos {
			for _, val := range vals {
				cell := maps.Clone(base)
				cell[dk] = val
				next = append(next, cell)
			}
		}
		combos = next
	}
	return combos, nil
}

func filterExcludedMatrixCells(combos, excludes []map[string]string) []map[string]string {
	if len(excludes) == 0 || len(combos) == 0 {
		return combos
	}
	filtered := make([]map[string]string, 0, len(combos))
	for _, cell := range combos {
		if !matrixCellExcluded(cell, excludes) {
			filtered = append(filtered, cell)
		}
	}
	return filtered
}

func applyMatrixIncludes(combos, includes []map[string]string, dims map[string][]string) []map[string]string {
	for _, inc := range includes {
		if !mergeMatrixInclude(combos, inc, dims) {
			combos = append(combos, maps.Clone(inc))
		}
	}
	return combos
}

func mergeMatrixInclude(combos []map[string]string, inc map[string]string, dims map[string][]string) bool {
	if len(dims) == 0 {
		return false
	}
	matched := false
	for i := range combos {
		if !matrixIncludeMatchesDimensions(combos[i], inc, dims) {
			continue
		}
		matched = true
		for k, v := range inc {
			if _, isDim := dims[k]; !isDim {
				combos[i][k] = v
			}
		}
	}
	return matched
}

func matrixCellExcluded(cell map[string]string, excludes []map[string]string) bool {
	for _, rule := range excludes {
		match := true
		for k, want := range rule {
			if got, ok := cell[k]; !ok || got != want {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}

func matrixIncludeMatchesDimensions(cell, inc map[string]string, dims map[string][]string) bool {
	shared := 0
	for k, want := range inc {
		if _, isDim := dims[k]; !isDim {
			continue
		}
		shared++
		if got, ok := cell[k]; !ok || got != want {
			return false
		}
	}
	return shared > 0
}

func formatMatrixCellKey(baseKey string, combo map[string]string, idx int, seen map[string]struct{}) string {
	keys := slices.Sorted(maps.Keys(combo))
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = k + "=" + sanitizeMatrixKeyToken(combo[k])
	}
	candidate := fmt.Sprintf("%s[%s]", baseKey, strings.Join(parts, ","))
	if len(candidate) <= 128 {
		if _, dup := seen[candidate]; !dup {
			return candidate
		}
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d\x00%s", baseKey, idx, strings.Join(parts, ","))))
	suffix := hex.EncodeToString(sum[:6])
	prefix := baseKey
	if maxPrefix := 128 - len(suffix) - 2; len(prefix) > maxPrefix {
		prefix = prefix[:maxPrefix]
	}
	return fmt.Sprintf("%s[%s]", prefix, suffix)
}

func sanitizeMatrixKeyToken(raw string) string {
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		if r < 0x21 || r == 0x7f || r == ',' || r == '[' || r == ']' {
			b.WriteByte('_')
			continue
		}
		b.WriteRune(r)
	}
	if b.Len() == 0 {
		return "_"
	}
	return b.String()
}

func cloneBatchMatrixJob(src domain.Job, combo map[string]string) domain.Job {
	job := src
	if src.ResourcesOverride != nil {
		cp := *src.ResourcesOverride
		job.ResourcesOverride = &cp
	}
	if src.BudgetID != nil {
		cp := *src.BudgetID
		job.BudgetID = &cp
	}
	if len(src.DependsOn) > 0 {
		job.DependsOn = cloneJobDependencies(src.DependsOn)
	}
	if src.Impact != nil {
		imp := *src.Impact
		imp.Command = interpolateMatrixTemplate(imp.Command, combo)
		imp.Platform = interpolateMatrixTemplate(imp.Platform, combo)
		job.Impact = &imp
	}
	return job
}

func interpolateMatrixTemplate(s string, combo map[string]string) string {
	if !strings.Contains(s, "matrix.") {
		return s
	}
	out := s
	for _, k := range slices.Sorted(maps.Keys(combo)) {
		v := combo[k]
		out = strings.ReplaceAll(out, "${{ matrix."+k+" }}", v)
		out = strings.ReplaceAll(out, "${{matrix."+k+"}}", v)
	}
	return out
}

func rewriteExpandedBatchDependencies(items []JobBatchItem, expandedKeysBySource map[string][]string) ([]JobBatchItem, error) {
	out := make([]JobBatchItem, len(items))
	for i, item := range items {
		if len(item.DependsOn) == 0 {
			out[i] = item
			continue
		}
		rewritten := make([]JobBatchDependency, 0, len(item.DependsOn))
		seenTargetKeys := make(map[string]struct{}, len(item.DependsOn))
		for _, dep := range item.DependsOn {
			if dep.BatchKey == "" {
				rewritten = append(rewritten, dep)
				continue
			}
			targets, ok := expandedKeysBySource[dep.BatchKey]
			if !ok {
				rewritten = append(rewritten, dep)
				continue
			}
			for _, tk := range targets {
				if _, dup := seenTargetKeys[tk]; dup {
					return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q has duplicate batch_key dependency %q", item.Key, tk), nil)
				}
				seenTargetKeys[tk] = struct{}{}
				rewritten = append(rewritten, JobBatchDependency{
					BatchKey:       tk,
					AllowFailure:   dep.AllowFailure,
					ArtifactInputs: slices.Clone(dep.ArtifactInputs),
					OutputInputs:   slices.Clone(dep.OutputInputs),
				})
			}
		}
		if len(rewritten)+len(item.Job.DependsOn) > domain.MaxJobDependencies {
			return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q depends_on exceeds maximum of %d entries", item.Key, domain.MaxJobDependencies), nil)
		}
		item.DependsOn = rewritten
		out[i] = item
	}
	return out, nil
}

func matrixGroupID(assignedID, sourceKey string) string {
	sum := sha256.Sum256([]byte("job-batch-matrix-group-v1\x00" + assignedID + "\x00" + sourceKey))
	return "mgrp_" + hex.EncodeToString(sum[:16])
}

func validateJobMatrixImmutable(prev, next domain.Job) error {
	if !equalStringPtr(prev.MatrixGroupID, next.MatrixGroupID) ||
		!equalBoolPtr(prev.FailFast, next.FailFast) ||
		!equalInt64Ptr(prev.MaxParallel, next.MaxParallel) {
		return unprocessable(ErrCodeUnprocessable, "job matrix strategy metadata is immutable", nil)
	}
	return nil
}

func equalStringPtr(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func equalBoolPtr(a, b *bool) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func equalInt64Ptr(a, b *int64) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
