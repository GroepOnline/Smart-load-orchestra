package redistest

import (
	"cmp"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
)

type migrationEntity struct {
	ID     string `json:"id"`
	State  string `json:"state"`
	Impact struct {
		RepositoryID int64  `json:"repository_id"`
		Repo         string `json:"repo"`
		SourceEvent  *struct {
			Concurrency *struct {
				Group            string `json:"group"`
				CancelInProgress *bool  `json:"cancel_in_progress"`
			} `json:"concurrency"`
		} `json:"source_event"`
	} `json:"impact"`
}

type migrationState struct {
	holder       string
	holderExists bool
	pending      []jobConcurrencyPendingEntry
	exists       bool
	empty        bool
}

type migrationInput struct {
	repositoryID int64
	group        string
	legacyRepos  []string
	base         string
}

func migrationConcurrencyKeyParts(key string) (string, bool) {
	base, digest, ok := strings.CutLast(key, ":conc:")
	if !ok || !validLowerHexSHA256(digest) {
		return "", false
	}
	return base, true
}

func migrationConcurrencyState(f *Server, key string) (migrationState, bool) {
	fields, exists := f.DB[key]
	if !exists {
		return migrationState{pending: []jobConcurrencyPendingEntry{}}, true
	}
	if !validMigrationFields(fields) {
		return migrationState{}, false
	}
	holder, holderExists, pending, valid := concurrencyState(f, key)
	if !valid {
		return migrationState{}, false
	}
	return migrationState{
		holder: holder, holderExists: holderExists, pending: pending,
		exists: true, empty: !holderExists && len(pending) == 0,
	}, true
}

func validMigrationFields(fields map[string]string) bool {
	for field := range fields {
		if field != "holder" && field != "pending" {
			return false
		}
	}
	raw := fields["pending"]
	if raw == "" {
		return true
	}
	var entries []map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &entries); err != nil {
		return false
	}
	for _, entry := range entries {
		_, hasID := entry["id"]
		_, hasSince := entry["since_ms"]
		if len(entry) != 2 || !hasID || !hasSince {
			return false
		}
	}
	return true
}

func mirrorControlJobConcurrencyActivateMigration(f *Server, keys, args []string) (any, *ReplyError) {
	if len(keys) != 2 || len(args) != 0 {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	const completeSuffix = ":conc-id-migration-complete"
	const activatedSuffix = ":conc-id-activated"
	if !strings.HasSuffix(keys[0], completeSuffix) || !strings.HasSuffix(keys[1], activatedSuffix) {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	completeBase := strings.TrimSuffix(keys[0], completeSuffix)
	activatedBase := strings.TrimSuffix(keys[1], activatedSuffix)
	if completeBase == "" || completeBase != activatedBase {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	f.Hash(keys[0])["__str__"] = "1"
	f.Hash(keys[1])["__str__"] = "1"
	return int64(1), nil
}

func validPrintableLower(value string) bool {
	if value == "" || len(value) > 256 || value[0] == ' ' || value[len(value)-1] == ' ' || value != strings.ToLower(value) {
		return false
	}
	for _, r := range value {
		if r < 32 || r > 126 {
			return false
		}
	}
	return true
}

func parseMigrationInput(keys, args []string) (migrationInput, *ReplyError) {
	if len(keys) < 2 || len(args) != 4 {
		return migrationInput{}, ErrReply("ERR_BAD_INPUT")
	}
	repositoryID, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil || repositoryID < 1 || repositoryID > 9007199254740991 || !validPrintableLower(args[1]) {
		return migrationInput{}, ErrReply("ERR_BAD_INPUT")
	}
	var legacyRepos []string
	if err := json.Unmarshal([]byte(args[2]), &legacyRepos); err != nil {
		return migrationInput{}, ErrReply("ERR_BAD_INPUT")
	}
	entityCount, err := strconv.Atoi(args[3])
	if err != nil || entityCount < 0 || len(keys) != 1+len(legacyRepos)+entityCount {
		return migrationInput{}, ErrReply("ERR_BAD_INPUT")
	}
	for _, repo := range legacyRepos {
		if !validPrintableLower(repo) {
			return migrationInput{}, ErrReply("ERR_BAD_INPUT")
		}
	}
	base, rerr := validateMigrationConcurrencyKeys(keys, len(legacyRepos))
	if rerr != nil {
		return migrationInput{}, rerr
	}
	return migrationInput{repositoryID: repositoryID, group: args[1], legacyRepos: legacyRepos, base: base}, nil
}

func validateMigrationConcurrencyKeys(keys []string, legacyCount int) (string, *ReplyError) {
	base, ok := migrationConcurrencyKeyParts(keys[0])
	if !ok {
		return "", ErrReply("ERR_BAD_INPUT")
	}
	seen := map[string]struct{}{keys[0]: {}}
	for i := 1; i <= legacyCount; i++ {
		legacyBase, valid := migrationConcurrencyKeyParts(keys[i])
		if !valid || legacyBase != base {
			return "", ErrReply("ERR_BAD_INPUT")
		}
		if _, dup := seen[keys[i]]; dup {
			return "", ErrReply("ERR_BAD_INPUT")
		}
		seen[keys[i]] = struct{}{}
	}
	return base, nil
}

func loadMigrationEntities(f *Server, base string, entityKeys []string) (map[string]migrationEntity, *ReplyError) {
	entities := make(map[string]migrationEntity, len(entityKeys))
	seen := make(map[string]struct{}, len(entityKeys))
	prefix := base + ":ent:"
	for _, key := range entityKeys {
		if !strings.HasPrefix(key, prefix) || len(key) == len(prefix) {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
		if _, dup := seen[key]; dup {
			return nil, ErrReply("ERR_BAD_INPUT")
		}
		seen[key] = struct{}{}
		entityID := strings.TrimPrefix(key, prefix)
		raw, exists := fakeGet(f, key, "payload")
		if !exists {
			return nil, ErrReply("ERR_CONCURRENCY_CONFLICT")
		}
		var decoded migrationEntity
		if err := json.Unmarshal([]byte(raw), &decoded); err != nil || decoded.ID != entityID {
			return nil, ErrReply("ERR_CONCURRENCY_CONFLICT")
		}
		entities[entityID] = decoded
	}
	return entities, nil
}

func validMigrationOccupant(entities map[string]migrationEntity, in migrationInput, id, expectedRepo string, checkRepo bool) bool {
	decoded, exists := entities[id]
	if id == "" || !exists || decoded.Impact.RepositoryID != in.repositoryID {
		return false
	}
	if decoded.State != "queued" && decoded.State != "dispatching" && decoded.State != "running" && decoded.State != "reconciling" {
		return false
	}
	if checkRepo && strings.ToLower(decoded.Impact.Repo) != expectedRepo {
		return false
	}
	if decoded.Impact.SourceEvent == nil || decoded.Impact.SourceEvent.Concurrency == nil {
		return false
	}
	c := decoded.Impact.SourceEvent.Concurrency
	return c.Group != "" && strings.ToLower(c.Group) == in.group && c.CancelInProgress != nil
}

func validMigrationStateOccupants(entities map[string]migrationEntity, in migrationInput, st migrationState, expectedRepo string, checkRepo bool) bool {
	if st.holderExists && !validMigrationOccupant(entities, in, st.holder, expectedRepo, checkRepo) {
		return false
	}
	for _, entry := range st.pending {
		if !validMigrationOccupant(entities, in, entry.ID, expectedRepo, checkRepo) {
			return false
		}
	}
	return true
}

func mergeMigrationStates(exact migrationState, exactOccupied bool, legacyStates []migrationState) (string, bool, []jobConcurrencyPendingEntry, *ReplyError) {
	var mergedHolder string
	var mergedHolderExists bool
	mergedPending := []jobConcurrencyPendingEntry{}
	if exactOccupied {
		mergedHolder = exact.holder
		mergedHolderExists = exact.holderExists
		mergedPending = append(mergedPending, exact.pending...)
	}
	for _, state := range legacyStates {
		if state.exists && state.empty {
			return "", false, nil, ErrReply("ERR_CONCURRENCY_CONFLICT")
		}
		if state.holderExists {
			if mergedHolderExists {
				return "", false, nil, ErrReply("ERR_CONCURRENCY_CONFLICT")
			}
			mergedHolder = state.holder
			mergedHolderExists = true
		}
		mergedPending = append(mergedPending, state.pending...)
	}
	slices.SortStableFunc(mergedPending, func(a, b jobConcurrencyPendingEntry) int {
		return cmp.Compare(a.SinceMS, b.SinceMS)
	})
	seen := make(map[string]struct{}, len(mergedPending))
	for _, entry := range mergedPending {
		if _, dup := seen[entry.ID]; dup || entry.ID == mergedHolder {
			return "", false, nil, ErrReply("ERR_CONCURRENCY_CONFLICT")
		}
		seen[entry.ID] = struct{}{}
	}
	return mergedHolder, mergedHolderExists, mergedPending, nil
}

func mirrorControlJobConcurrencyMigrateLegacy(f *Server, keys, args []string) (any, *ReplyError) {
	in, rerr := parseMigrationInput(keys, args)
	if rerr != nil {
		return nil, rerr
	}
	entities, rerr := loadMigrationEntities(f, in.base, keys[1+len(in.legacyRepos):])
	if rerr != nil {
		return nil, rerr
	}
	exact, valid := migrationConcurrencyState(f, keys[0])
	if !valid || (exact.exists && exact.empty) || !validMigrationStateOccupants(entities, in, exact, "", false) {
		return nil, ErrReply("ERR_CONCURRENCY_CONFLICT")
	}
	exactOccupied := exact.holderExists || len(exact.pending) > 0
	legacyStates, legacyOccupied, rerr := loadLegacyMigrationStates(f, keys, entities, in)
	if rerr != nil {
		return nil, rerr
	}
	if exactOccupied && legacyOccupied {
		return nil, ErrReply("ERR_CONCURRENCY_CONFLICT")
	}
	mergedHolder, mergedHolderExists, mergedPending, rerr := mergeMigrationStates(exact, exactOccupied, legacyStates)
	if rerr != nil {
		return nil, rerr
	}
	return commitMigrationResult(f, keys, len(in.legacyRepos), legacyOccupied, mergedHolder, mergedHolderExists, mergedPending), nil
}

func loadLegacyMigrationStates(f *Server, keys []string, entities map[string]migrationEntity, in migrationInput) ([]migrationState, bool, *ReplyError) {
	legacyStates := make([]migrationState, 0, len(in.legacyRepos))
	legacyOccupied := false
	for index, repo := range in.legacyRepos {
		state, stateValid := migrationConcurrencyState(f, keys[1+index])
		if !stateValid || !validMigrationStateOccupants(entities, in, state, repo, true) {
			return nil, false, ErrReply("ERR_CONCURRENCY_CONFLICT")
		}
		legacyStates = append(legacyStates, state)
		if state.exists && (state.holderExists || len(state.pending) > 0) {
			legacyOccupied = true
		}
	}
	return legacyStates, legacyOccupied, nil
}

func commitMigrationResult(f *Server, keys []string, legacyCount int, legacyOccupied bool, holder string, holderExists bool, pending []jobConcurrencyPendingEntry) string {
	deleted := 0
	for _, key := range keys[1 : 1+legacyCount] {
		if _, exists := f.DB[key]; exists {
			delete(f.DB, key)
			deleted++
		}
	}
	if holderExists || len(pending) > 0 {
		writeConcurrencyState(f, keys[0], holder, holderExists, pending)
	}
	migrated := 0
	if legacyOccupied {
		migrated = 1
	}
	reply, err := json.Marshal(map[string]any{
		"migrated":    migrated,
		"legacy_keys": deleted,
		"holder":      holder,
		"pending":     len(pending),
	})
	if err != nil {
		panic(err)
	}
	return string(reply)
}

func mirrorControlJobIndexBackfillEntry(f *Server, keys, args []string) (any, *ReplyError) {
	base, expectedRepoID, rerr := validateJobBackfillInput(keys, args)
	if rerr != nil {
		return nil, rerr
	}
	raw, exists := fakeGet(f, keys[0], "payload")
	if !exists || raw == "" {
		return []any{int64(0), int64(0), int64(0), int64(0), int64(0)}, nil
	}
	return applyJobIndexBackfill(f, base, keys, args, raw, expectedRepoID)
}

func validateJobBackfillInput(keys, args []string) (string, int64, *ReplyError) {
	if len(keys) != 8 || len(args) != 6 {
		return "", 0, ErrReply("ERR_BAD_INPUT")
	}
	expectedRepoID, repoErr := strconv.ParseInt(args[4], 10, 64)
	if args[0] == "" || repoErr != nil || expectedRepoID < 0 || expectedRepoID > 9007199254740991 {
		return "", 0, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := poolShapeBase(keys[3], ":idx:conc_queued")
	if !ok || keys[0] != base+":ent:"+args[0] ||
		!validSHA256OrNoneKey(base+":idx:pr:", keys[1]) || !validSHA256OrNoneKey(base+":idx:dedupe:", keys[2]) ||
		!validJobStateOrNoneKey(base+":idx:state:", keys[4]) || !validSHA256OrNoneKey(base+":idx:tenant:", keys[5]) ||
		!validJobRepoOrNoneKey(base+":idx:repo:", keys[6]) || !validSHA256OrNoneKey(base+":idx:pool:", keys[7]) {
		return "", 0, ErrReply("ERR_BAD_INPUT")
	}
	return base, expectedRepoID, nil
}

func applyJobIndexBackfill(f *Server, base string, keys, args []string, raw string, expectedRepoID int64) (any, *ReplyError) {
	var decoded struct {
		ID       string `json:"id"`
		State    string `json:"state"`
		TenantID string `json:"tenant_id"`
		PoolID   string `json:"pool_id"`
		Impact   *struct {
			RepositoryID int64 `json:"repository_id"`
		} `json:"impact"`
	}
	jobID := args[0]
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil || decoded.ID != jobID {
		return nil, ErrReply("ERR_BAD_INPUT")
	}
	var liveRepoID int64
	if decoded.Impact != nil && decoded.Impact.RepositoryID >= 1 {
		liveRepoID = decoded.Impact.RepositoryID
	}
	if decoded.State != args[2] || decoded.TenantID != args[3] || decoded.PoolID != args[5] || liveRepoID != expectedRepoID {
		return []any{int64(0), int64(0), int64(0), int64(0), int64(1)}, nil
	}
	var filterIndexed int64
	for _, key := range keys[4:8] {
		if !strings.HasSuffix(key, ":none") {
			f.ZSet(key)[jobID] = 0
			filterIndexed = 1
		}
	}
	prIndexed, dedupeIndexed, concIndexed := backfillJobActiveIndexes(f, base, keys, jobID, args[1], decoded.State)
	return []any{prIndexed, dedupeIndexed, concIndexed, filterIndexed, int64(0)}, nil
}

func backfillJobActiveIndexes(f *Server, base string, keys []string, jobID, concGroupMember, state string) (prIdx, dedupeIdx, concIdx int64) {
	if state != "queued" && state != "dispatching" && state != "running" && state != "reconciling" {
		return 0, 0, 0
	}
	if keys[1] != base+":idx:pr:none" {
		f.ZSet(keys[1])[jobID] = 0
		prIdx = 1
	}
	if state == "queued" {
		if keys[2] != base+":idx:dedupe:none" {
			f.ZSet(keys[2])[jobID] = 0
			dedupeIdx = 1
		}
		if concGroupMember != "" {
			f.ZSet(keys[3])[concGroupMember] = 0
			concIdx = 1
		}
	}
	return prIdx, dedupeIdx, concIdx
}

func mirrorControlJobIndexBackfillComplete(f *Server, keys, args []string) (any, *ReplyError) {
	return mirrorBackfillMarker(f, keys, args, ":idx-backfill-complete", "2")
}
