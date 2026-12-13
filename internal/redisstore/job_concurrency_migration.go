package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/GroepOnline/Smart-load-orchestra/internal/domain"
)

// JobConcurrencyMigrationReport summarizes one pre-activation legacy occupancy
// migration pass. Counts are exact evidence for the scanned store generation;
// they are not a live admission contract.
type JobConcurrencyMigrationReport struct {
	ScannedJobs        int
	OccupancyKeys      int
	MigratedGroups     int
	MigratedLegacyKeys int
}

type legacyConcurrencyMigrationGroup struct {
	exactKey      string
	repositoryID  int64
	group         string
	legacyKeys    map[string]struct{}
	validateExact bool
}

type legacyConcurrencyMigrationScan struct {
	groups       map[string]*legacyConcurrencyMigrationGroup
	exactKeys    map[string]string
	legacyOwners map[string]map[string]struct{}
	legacyRepos  map[string]string
}

type legacyConcurrencyMigrationIdentity struct {
	identityKey  string
	exactKey     string
	legacyKey    string
	repositoryID int64
	group        string
	repo         string
}

func workflowConcurrencyMigrationActive(state domain.JobState) bool {
	return state != domain.JobSucceeded && state != domain.JobFailed && state != domain.JobCancelled
}

func scanJobConcurrencyOccupancyKeys(ctx context.Context, s *EntityStore, base string, scanLimit int) ([]string, error) {
	c, err := s.pin.Cmdable(ctx, base)
	if err != nil {
		return nil, err
	}
	pattern := base + ":conc:*"
	keys := []string{}
	seen := map[string]struct{}{}
	var cursor uint64
	for {
		batch, next, err := c.Scan(ctx, cursor, pattern, int64(scanLimit)).Result()
		if err != nil {
			return nil, fmt.Errorf("redisstore: scan workflow concurrency occupancy: %w", err)
		}
		for _, key := range batch {
			if _, duplicate := seen[key]; duplicate {
				continue
			}
			seen[key] = struct{}{}
			keys = append(keys, key)
		}
		cursor = next
		if cursor == 0 {
			return keys, nil
		}
	}
}

func jobConcurrencyMigrationOccupantEntityKeys(ctx context.Context, s *EntityStore, base string, occupancyKeys []string) ([]string, error) {
	c, err := s.pin.Cmdable(ctx, base)
	if err != nil {
		return nil, err
	}
	seen := map[string]struct{}{}
	entityKeys := []string{}
	addOccupant := func(id string) error {
		if id == "" {
			return fmt.Errorf("%w: empty workflow-concurrency occupant identity", ErrConcurrencyConflict)
		}
		if _, duplicate := seen[id]; duplicate {
			return nil
		}
		entityKey, err := EntitySlotKey(domain.KindJob, id)
		if err != nil {
			return fmt.Errorf("%w: malformed workflow-concurrency occupant identity", ErrConcurrencyConflict)
		}
		seen[id] = struct{}{}
		entityKeys = append(entityKeys, entityKey)
		return nil
	}
	for _, key := range occupancyKeys {
		fields, err := c.HGetAll(ctx, key).Result()
		if err != nil {
			return nil, fmt.Errorf("redisstore: read workflow concurrency migration occupancy: %w", err)
		}
		if holder, exists := fields["holder"]; exists {
			if err := addOccupant(holder); err != nil {
				return nil, err
			}
		}
		rawPending, exists := fields["pending"]
		if !exists || rawPending == "" {
			continue
		}
		var pending []JobConcurrencyPendingEntry
		if err := json.Unmarshal([]byte(rawPending), &pending); err != nil {
			return nil, fmt.Errorf("%w: malformed workflow-concurrency pending evidence", ErrConcurrencyConflict)
		}
		for _, entry := range pending {
			if err := addOccupant(entry.ID); err != nil {
				return nil, err
			}
		}
	}
	sort.Strings(entityKeys)
	return entityKeys, nil
}

func jobConcurrencyMigrationCompleted(ctx context.Context, s *EntityStore, key string) (bool, error) {
	c, err := s.pin.Cmdable(ctx, key)
	if err != nil {
		return false, err
	}
	raw, err := c.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("redisstore: read workflow concurrency migration completion: %w", err)
	}
	if raw != "1" {
		return false, fmt.Errorf("%w: malformed workflow concurrency migration completion marker", ErrConcurrencyConflict)
	}
	return true, nil
}

func workflowConcurrencyMigrationJobIdentity(raw json.RawMessage) (legacyConcurrencyMigrationIdentity, bool, error) {
	var job domain.Job
	if err := json.Unmarshal(raw, &job); err != nil {
		return legacyConcurrencyMigrationIdentity{}, false, fmt.Errorf("%w: decode job during workflow concurrency migration: %v", ErrBadInput, err)
	}
	if job.Impact == nil || job.Impact.SourceEvent == nil || job.Impact.SourceEvent.Concurrency == nil {
		return legacyConcurrencyMigrationIdentity{}, false, nil
	}
	if !job.State.Valid() {
		return legacyConcurrencyMigrationIdentity{}, false, fmt.Errorf("%w: job %s has invalid state during workflow concurrency migration", ErrConcurrencyConflict, job.ID)
	}
	if !workflowConcurrencyMigrationActive(job.State) {
		return legacyConcurrencyMigrationIdentity{}, false, nil
	}
	repositoryID := job.Impact.RepositoryID
	group := job.Impact.SourceEvent.Concurrency.Group
	if repositoryID <= 0 || repositoryID > 9007199254740991 {
		return legacyConcurrencyMigrationIdentity{}, false, fmt.Errorf("%w: active legacy job %s lacks exact repository identity", ErrConcurrencyConflict, job.ID)
	}
	exactKey, err := jobConcurrencyKeyForIdentity(repositoryID, group)
	if err != nil {
		return legacyConcurrencyMigrationIdentity{}, false, err
	}
	legacyKey, err := legacyJobConcurrencyKeyForIdentity(job.Impact.Repo, group)
	if err != nil {
		return legacyConcurrencyMigrationIdentity{}, false, err
	}
	normalizedGroup := strings.ToLower(group)
	normalizedRepo := strings.ToLower(job.Impact.Repo)
	return legacyConcurrencyMigrationIdentity{
		identityKey:  strconv.FormatInt(repositoryID, 10) + "\x00" + normalizedGroup,
		exactKey:     exactKey,
		legacyKey:    legacyKey,
		repositoryID: repositoryID,
		group:        normalizedGroup,
		repo:         normalizedRepo,
	}, true, nil
}

func scanLegacyWorkflowConcurrencyJobs(ctx context.Context, s *EntityStore, scanLimit int, report *JobConcurrencyMigrationReport) (*legacyConcurrencyMigrationScan, error) {
	scan := &legacyConcurrencyMigrationScan{
		groups:       map[string]*legacyConcurrencyMigrationGroup{},
		exactKeys:    map[string]string{},
		legacyOwners: map[string]map[string]struct{}{},
		legacyRepos:  map[string]string{},
	}
	cursor := ""
	for {
		raws, next, err := s.Scan(ctx, domain.KindJob, cursor, scanLimit)
		if err != nil {
			return nil, err
		}
		for _, raw := range raws {
			report.ScannedJobs++
			identity, include, err := workflowConcurrencyMigrationJobIdentity(raw)
			if err != nil {
				return nil, err
			}
			if !include {
				continue
			}
			migrationGroup := scan.groups[identity.identityKey]
			if migrationGroup == nil {
				migrationGroup = &legacyConcurrencyMigrationGroup{exactKey: identity.exactKey, repositoryID: identity.repositoryID, group: identity.group, legacyKeys: map[string]struct{}{}}
				scan.groups[identity.identityKey] = migrationGroup
			}
			scan.exactKeys[identity.exactKey] = identity.identityKey
			if existingRepo, exists := scan.legacyRepos[identity.legacyKey]; exists && existingRepo != identity.repo {
				return nil, fmt.Errorf("%w: contradictory repository identity for legacy workflow-concurrency occupancy key", ErrConcurrencyConflict)
			}
			scan.legacyRepos[identity.legacyKey] = identity.repo
			owners := scan.legacyOwners[identity.legacyKey]
			if owners == nil {
				owners = map[string]struct{}{}
				scan.legacyOwners[identity.legacyKey] = owners
			}
			owners[identity.identityKey] = struct{}{}
		}
		if next == "" {
			break
		}
		cursor = next
	}
	return scan, nil
}

func classifyLegacyWorkflowConcurrencyOccupancy(scan *legacyConcurrencyMigrationScan, occupancyKeys []string, migrationCompleted bool, report *JobConcurrencyMigrationReport) error {
	for _, key := range occupancyKeys {
		report.OccupancyKeys++
		if identityKey, exact := scan.exactKeys[key]; exact {
			if !migrationCompleted {
				scan.groups[identityKey].validateExact = true
			}
			continue
		}
		owners := scan.legacyOwners[key]
		if len(owners) != 1 {
			return fmt.Errorf("%w: ambiguous legacy workflow-concurrency occupancy key", ErrConcurrencyConflict)
		}
		for identityKey := range owners {
			scan.groups[identityKey].legacyKeys[key] = struct{}{}
		}
	}
	return nil
}

func legacyWorkflowConcurrencyMigrationIdentities(scan *legacyConcurrencyMigrationScan, migrationCompleted bool) ([]string, error) {
	identityKeys := make([]string, 0, len(scan.groups))
	for identityKey, group := range scan.groups {
		if len(group.legacyKeys) > 0 {
			if migrationCompleted {
				return nil, fmt.Errorf("%w: legacy workflow-concurrency occupancy reappeared after durable migration completion", ErrConcurrencyConflict)
			}
			identityKeys = append(identityKeys, identityKey)
			continue
		}
		if group.validateExact {
			identityKeys = append(identityKeys, identityKey)
		}
	}
	sort.Strings(identityKeys)
	return identityKeys, nil
}

func legacyWorkflowConcurrencyMigrationInputs(ctx context.Context, s *EntityStore, base string, scan *legacyConcurrencyMigrationScan, group *legacyConcurrencyMigrationGroup) ([]string, []any, []string, error) {
	legacyKeys := make([]string, 0, len(group.legacyKeys))
	for key := range group.legacyKeys {
		legacyKeys = append(legacyKeys, key)
	}
	sort.Strings(legacyKeys)
	keys := append([]string{group.exactKey}, legacyKeys...)
	entityKeys, err := jobConcurrencyMigrationOccupantEntityKeys(ctx, s, base, keys)
	if err != nil {
		return nil, nil, nil, err
	}
	repos := make([]string, 0, len(legacyKeys))
	for _, key := range legacyKeys {
		repo, ok := scan.legacyRepos[key]
		if !ok {
			return nil, nil, nil, fmt.Errorf("%w: missing legacy repository identity during workflow concurrency migration", ErrConcurrencyConflict)
		}
		repos = append(repos, repo)
	}
	reposJSON, err := json.Marshal(repos)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("redisstore: encode workflow concurrency migration repositories: %w", err)
	}
	keys = append(keys, entityKeys...)
	args := []any{strconv.FormatInt(group.repositoryID, 10), group.group, string(reposJSON), strconv.Itoa(len(entityKeys))}
	return keys, args, legacyKeys, nil
}

func migrateLegacyWorkflowConcurrencyGroups(ctx context.Context, s *EntityStore, base string, scan *legacyConcurrencyMigrationScan, migrationCompleted bool, report *JobConcurrencyMigrationReport) error {
	identityKeys, err := legacyWorkflowConcurrencyMigrationIdentities(scan, migrationCompleted)
	if err != nil {
		return err
	}
	for _, identityKey := range identityKeys {
		group := scan.groups[identityKey]
		keys, args, legacyKeys, err := legacyWorkflowConcurrencyMigrationInputs(ctx, s, base, scan, group)
		if err != nil {
			return err
		}
		reply, err := s.pin.Run(ctx, ControlJobConcurrencyMigrateLegacy, keys, args, s.writePin)
		if err != nil {
			return translateControl(err)
		}
		raw, ok := reply.(string)
		if !ok {
			return fmt.Errorf("redisstore: malformed workflow concurrency migration reply %T %v", reply, reply)
		}
		var migrated struct {
			Migrated   int    `json:"migrated"`
			LegacyKeys int    `json:"legacy_keys"`
			Holder     string `json:"holder"`
			Pending    int    `json:"pending"`
		}
		if err := json.Unmarshal([]byte(raw), &migrated); err != nil {
			return fmt.Errorf("redisstore: decode workflow concurrency migration reply: %w", err)
		}
		if len(legacyKeys) != 0 && migrated.Migrated != 0 {
			report.MigratedGroups++
			report.MigratedLegacyKeys += migrated.LegacyKeys
		}
	}
	return nil
}

func verifyLegacyWorkflowConcurrencyMigration(scan *legacyConcurrencyMigrationScan, remaining []string) error {
	for _, key := range remaining {
		if _, exact := scan.exactKeys[key]; exact {
			continue
		}
		if owners := scan.legacyOwners[key]; len(owners) == 1 {
			return fmt.Errorf("%w: legacy workflow-concurrency occupancy reappeared during migration", ErrConcurrencyConflict)
		}
		return fmt.Errorf("%w: unknown workflow-concurrency occupancy key after migration", ErrConcurrencyConflict)
	}
	return nil
}

// MigrateLegacyJobConcurrency moves pre-activation repository-name-keyed
// workflow-concurrency occupancy into exact repository-ID keys. It is a
// startup boundary, not an online compatibility mode: callers must stop old
// writers before running it and must keep plane traffic and maintenance closed
// until it reports success.
func (s *EntityStore) MigrateLegacyJobConcurrency(ctx context.Context, scanLimit int) (JobConcurrencyMigrationReport, error) {
	var report JobConcurrencyMigrationReport
	if scanLimit < 1 {
		return report, ErrBadInput
	}
	base, err := TenantKey("ctl-job")
	if err != nil {
		return report, err
	}
	migrationCompleteKey := base + ":conc-id-migration-complete"
	activationKey := base + ":conc-id-activated"
	migrationCompleted, err := jobConcurrencyMigrationCompleted(ctx, s, migrationCompleteKey)
	if err != nil {
		return report, err
	}
	scan, err := scanLegacyWorkflowConcurrencyJobs(ctx, s, scanLimit, &report)
	if err != nil {
		return report, err
	}
	occupancyKeys, err := scanJobConcurrencyOccupancyKeys(ctx, s, base, scanLimit)
	if err != nil {
		return report, err
	}
	if err := classifyLegacyWorkflowConcurrencyOccupancy(scan, occupancyKeys, migrationCompleted, &report); err != nil {
		return report, err
	}
	if err := migrateLegacyWorkflowConcurrencyGroups(ctx, s, base, scan, migrationCompleted, &report); err != nil {
		return report, err
	}
	remaining, err := scanJobConcurrencyOccupancyKeys(ctx, s, base, scanLimit)
	if err != nil {
		return report, err
	}
	if err := verifyLegacyWorkflowConcurrencyMigration(scan, remaining); err != nil {
		return report, err
	}
	if !migrationCompleted {
		if _, err := s.pin.Run(ctx, ControlJobConcurrencyActivateMigration, []string{migrationCompleteKey, activationKey}, nil, s.writePin); err != nil {
			return report, translateControl(err)
		}
	}
	return report, nil
}
