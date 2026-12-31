package control

import (
	"context"
	"encoding/json"
	"fmt"
	"unicode/utf8"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

func validateAndSortJobBatch(req JobBatchRequest, expectedTenant string) ([]JobBatchItem, string, error) {
	if len(req.Items) == 0 {
		return nil, "", unprocessable(ErrCodeUnprocessable, "job batch must contain at least one item", nil)
	}
	if len(req.Items) > MaxJobBatchSize {
		return nil, "", unprocessable(ErrCodeUnprocessable, fmt.Sprintf("job batch exceeds maximum of %d items", MaxJobBatchSize), nil)
	}
	indexByKey := make(map[string]int, len(req.Items))
	var tenantID string
	for i, item := range req.Items {
		if err := validateBatchItemKey(item.Key); err != nil {
			return nil, "", err
		}
		if err := validateBatchItemKind(item); err != nil {
			return nil, "", err
		}
		if _, dup := indexByKey[item.Key]; dup {
			return nil, "", unprocessable(ErrCodeUnprocessable, fmt.Sprintf("duplicate batch item key %q", item.Key), nil)
		}
		indexByKey[item.Key] = i
		if item.Job.TenantID == "" {
			return nil, "", unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q requires tenant_id", item.Key), nil)
		}
		if tenantID == "" {
			tenantID = item.Job.TenantID
		} else if item.Job.TenantID != tenantID {
			return nil, "", unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q belongs to tenant %q, expected %q", item.Key, item.Job.TenantID, tenantID), nil)
		}
		if expectedTenant != "" && item.Job.TenantID != expectedTenant {
			return nil, "", unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q tenant %q does not match request tenant %q", item.Key, item.Job.TenantID, expectedTenant), nil)
		}
	}
	ordered, err := topoSortJobBatchItems(req.Items, indexByKey)
	if err != nil {
		return nil, "", err
	}
	return ordered, tenantID, nil
}

func validateBatchItemKey(key string) error {
	if key == "" || utf8.RuneCountInString(key) > 128 {
		return unprocessable(ErrCodeUnprocessable, "batch item key must be 1..128 characters", nil)
	}
	for _, r := range key {
		if r < 0x21 || r == 0x7f {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item key %q contains whitespace or control characters", key), nil)
		}
	}
	return nil
}

func validateBatchItemKind(item JobBatchItem) error {
	if item.Kind != "" && !item.Kind.Valid() {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q has invalid kind %q", item.Key, item.Kind), nil)
	}
	if item.Job.Kind != "" && !item.Job.Kind.Valid() {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q job has invalid kind %q", item.Key, item.Job.Kind), nil)
	}
	if item.Kind != "" && item.Job.Kind != "" && item.Kind != item.Job.Kind {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q kind %q does not match job.kind %q", item.Key, item.Kind, item.Job.Kind), nil)
	}
	return nil
}

func topoSortJobBatchItems(items []JobBatchItem, indexByKey map[string]int) ([]JobBatchItem, error) {
	inDegree := make([]int, len(items))
	dependents := make([][]int, len(items))
	for i, item := range items {
		seenBatchKeys := make(map[string]struct{}, len(item.DependsOn))
		seenJobIDs := make(map[string]struct{}, len(item.DependsOn)+len(item.Job.DependsOn))
		for _, dep := range item.Job.DependsOn {
			seenJobIDs[dep.JobID] = struct{}{}
		}
		for _, dep := range item.DependsOn {
			if err := validateBatchDependencyEdge(item.Key, dep, indexByKey, seenBatchKeys, seenJobIDs); err != nil {
				return nil, err
			}
			if dep.BatchKey != "" {
				upIdx := indexByKey[dep.BatchKey]
				if items[upIdx].Job.TrustTier != item.Job.TrustTier {
					return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q trust_tier %q does not match upstream batch item %q trust_tier %q", item.Key, item.Job.TrustTier, dep.BatchKey, items[upIdx].Job.TrustTier), nil)
				}
				dependents[upIdx] = append(dependents[upIdx], i)
				inDegree[i]++
			}
		}
		if len(item.DependsOn)+len(item.Job.DependsOn) > domain.MaxJobDependencies {
			return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q depends_on exceeds maximum of %d entries", item.Key, domain.MaxJobDependencies), nil)
		}
	}
	queue := make([]int, 0, len(items))
	for i, deg := range inDegree {
		if deg == 0 {
			queue = append(queue, i)
		}
	}
	ordered := make([]JobBatchItem, 0, len(items))
	for head := 0; head < len(queue); head++ {
		cur := queue[head]
		ordered = append(ordered, items[cur])
		for _, next := range dependents[cur] {
			inDegree[next]--
			if inDegree[next] == 0 {
				queue = append(queue, next)
			}
		}
	}
	if len(ordered) != len(items) {
		return nil, unprocessable(ErrCodeUnprocessable, "job batch contains a dependency cycle", nil)
	}
	return ordered, nil
}

func validateBatchDependencyEdge(itemKey string, dep JobBatchDependency, indexByKey map[string]int, seenBatchKeys, seenJobIDs map[string]struct{}) error {
	hasKey := dep.BatchKey != ""
	hasID := dep.JobID != ""
	if hasKey == hasID {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q dependency must specify exactly one of batch_key or job_id", itemKey), nil)
	}
	if hasKey {
		if dep.BatchKey == itemKey {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q cannot depend on itself", itemKey), nil)
		}
		if _, exists := indexByKey[dep.BatchKey]; !exists {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q references unknown batch_key %q", itemKey, dep.BatchKey), nil)
		}
		if _, dup := seenBatchKeys[dep.BatchKey]; dup {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q has duplicate batch_key dependency %q", itemKey, dep.BatchKey), nil)
		}
		seenBatchKeys[dep.BatchKey] = struct{}{}
		return nil
	}
	if err := domain.ValidateEntityID(domain.KindJob, dep.JobID); err != nil {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q dependency job_id: %s", itemKey, err.Error()), err)
	}
	if _, dup := seenJobIDs[dep.JobID]; dup {
		return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("batch item %q has duplicate job_id dependency %q", itemKey, dep.JobID), nil)
	}
	seenJobIDs[dep.JobID] = struct{}{}
	return nil
}

func collectExternalBatchUpstreams(prepared []preparedBatchItem) ([]string, error) {
	internalTiers := make(map[string]string, len(prepared))
	for _, item := range prepared {
		internalTiers[item.job.ID] = item.job.TrustTier
	}
	var external []string
	seen := make(map[string]struct{})
	for _, item := range prepared {
		for _, upID := range item.upstreamJobIDs {
			if upTier, isInternal := internalTiers[upID]; isInternal {
				if upTier != item.job.TrustTier {
					return nil, unprocessable(ErrCodeUnprocessable, fmt.Sprintf("upstream dependency job %q has trust_tier %q, expected %q", upID, upTier, item.job.TrustTier), nil)
				}
				continue
			}
			if _, dup := seen[upID]; dup {
				continue
			}
			seen[upID] = struct{}{}
			external = append(external, upID)
		}
	}
	return external, nil
}

func verifyBatchUpstreamTrustTiers(prepared []preparedBatchItem, upstreamTiers map[string]string) error {
	for _, item := range prepared {
		for _, upID := range item.upstreamJobIDs {
			if upTier, ok := upstreamTiers[upID]; ok && upTier != item.job.TrustTier {
				return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("upstream dependency job %q has trust_tier %q, expected %q", upID, upTier, item.job.TrustTier), nil)
			}
		}
	}
	return nil
}

func (s *Service) validateExternalBatchUpstreams(ctx context.Context, tenantID string, prepared []preparedBatchItem) error {
	external, err := collectExternalBatchUpstreams(prepared)
	if err != nil || len(external) == 0 {
		return err
	}
	loaded, err := s.deps.Aux.LoadJobsBatch(ctx, external)
	if err != nil {
		return translateError(err)
	}
	if len(loaded) != len(external) {
		return fmt.Errorf("control: unexpected batch upstream load count %d for %d ids", len(loaded), len(external))
	}
	upstreamTiers := make(map[string]string, len(external))
	for i, entry := range loaded {
		upID := external[i]
		if !entry.Found {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("unknown upstream dependency job %q", upID), nil)
		}
		var upstream domain.Job
		if err := json.Unmarshal(entry.Payload, &upstream); err != nil {
			return fmt.Errorf("control: decode upstream job %q: %w", upID, err)
		}
		if upstream.TenantID != tenantID {
			return unprocessable(ErrCodeUnprocessable, fmt.Sprintf("upstream dependency job %q belongs to a different tenant", upID), nil)
		}
		upstreamTiers[upID] = upstream.TrustTier
	}
	return verifyBatchUpstreamTrustTiers(prepared, upstreamTiers)
}
