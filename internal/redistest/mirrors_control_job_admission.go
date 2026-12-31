package redistest

import (
	"encoding/json"
	"strconv"
	"strings"
)

type supersedeMutation struct {
	ID              string `json:"id"`
	IfMatch         int64  `json:"if_match"`
	TenantID        string `json:"tenant_id"`
	Payload         string `json:"payload"`
	ConcGroupMember string `json:"conc_group_member"`
}

type admissionJobPayload struct {
	ID       string `json:"id"`
	TenantID string `json:"tenant_id"`
	State    string `json:"state"`
	Revision int64  `json:"revision"`
	Impact   *struct {
		Repo         string `json:"repo"`
		RepositoryID int64  `json:"repository_id"`
		SourceEvent  *struct {
			Concurrency *struct {
				Group            string `json:"group"`
				CancelInProgress bool   `json:"cancel_in_progress"`
			} `json:"concurrency"`
		} `json:"source_event"`
	} `json:"impact"`
}

type validatedSupersedeMutation struct {
	mutation  supersedeMutation
	entKey    string
	concKey   string
	prKey     string
	dedupeKey string
	stateKey  string
	oldClass  string
}

type jobAdmissionContext struct {
	base               string
	barrierKey         string
	tenantKey          string
	nowMs              int64
	id                 string
	payload            string
	tenant             string
	class              string
	maxQueued          int64
	maxActive          int64
	concurrencyEnabled bool
	concGroupMember    string
	newCancel          bool
	superseded         []supersedeMutation
}

func mirrorControlJobAdmissionCreate(f *Server, keys, args []string) (any, *ReplyError) {
	ctx, rerr := parseJobAdmissionContext(keys, args)
	if rerr != nil {
		return nil, rerr
	}
	if rerr := checkAdmissionPreconditions(f, keys, ctx); rerr != nil {
		return nil, rerr
	}
	initialHolder, initialHolderExists, initialPending, rerr := loadInitialConcurrency(f, keys[5], ctx.concurrencyEnabled)
	if rerr != nil {
		return nil, rerr
	}
	mutations, mutationByID, supQueued, supActive, rerr := validateSupersedeMutations(f, keys, ctx)
	if rerr != nil {
		return nil, rerr
	}
	if rerr := verifyConcurrencyCoverage(ctx, initialHolder, initialHolderExists, initialPending, mutationByID); rerr != nil {
		return nil, rerr
	}
	if rerr := checkAdmissionQuotas(f, keys[2], ctx, supQueued, supActive); rerr != nil {
		return nil, rerr
	}
	if rerr := applySupersedeMutations(f, keys, ctx, mutations); rerr != nil {
		return nil, rerr
	}
	writeAdmittedJob(f, keys, ctx)
	if rerr := updateAdmittedConcurrency(f, keys, ctx, initialHolderExists || len(initialPending) > 0); rerr != nil {
		return nil, rerr
	}
	return int64(1), nil
}

func parseJobAdmissionContext(keys, args []string) (jobAdmissionContext, *ReplyError) {
	if len(args) < 10 {
		return jobAdmissionContext{}, ErrReply("ERR_BAD_INPUT")
	}
	var superseded []supersedeMutation
	if err := json.Unmarshal([]byte(args[7]), &superseded); err != nil {
		return jobAdmissionContext{}, ErrReply("ERR_BAD_INPUT")
	}
	base, ok := controlJobBase(keys)
	if !ok || len(keys) != 15+len(superseded)*5 {
		return jobAdmissionContext{}, ErrReply("ERR_BAD_INPUT")
	}
	ctx := jobAdmissionContext{
		base: base, barrierKey: keys[len(keys)-1],
		nowMs: atoi(args[0]), id: args[1], payload: args[2], tenant: args[3], class: args[4],
		maxQueued: atoi(args[5]), maxActive: atoi(args[6]),
		concurrencyEnabled: args[8] == "1", concGroupMember: args[9], superseded: superseded,
	}
	if !validJobAdmissionArgs(keys, args[8], ctx) {
		return jobAdmissionContext{}, ErrReply("ERR_BAD_INPUT")
	}
	tenantKey, ok := controlTenantField(ctx.tenant)
	if !ok {
		return jobAdmissionContext{}, ErrReply("ERR_BAD_INPUT")
	}
	ctx.tenantKey = tenantKey
	if rerr := parseAdmittedJobIdentity(&ctx); rerr != nil {
		return jobAdmissionContext{}, rerr
	}
	return ctx, nil
}

func validJobAdmissionArgs(keys []string, concFlag string, ctx jobAdmissionContext) bool {
	if ctx.id == "" || ctx.payload == "" || keys[0] != ctx.base+":ent:"+ctx.id || keys[4] != ctx.base+":life:"+ctx.id {
		return false
	}
	if (ctx.class != "queued" && ctx.class != "active") || ctx.maxQueued < 0 || ctx.maxActive < 0 {
		return false
	}
	if (concFlag != "" && concFlag != "1") || !validControlJobConcurrencyKey(ctx.base, keys[5], ctx.concurrencyEnabled) {
		return false
	}
	if ctx.concurrencyEnabled != (ctx.concGroupMember != "") || keys[6] != ctx.base+":idx:conc_queued" {
		return false
	}
	return validJobAdmissionIndexKeys(ctx.base, keys, ctx.barrierKey)
}

func validJobAdmissionIndexKeys(base string, keys []string, barrierKey string) bool {
	return validSHA256OrNoneKey(base+":idx:pr:", keys[7]) &&
		validSHA256OrNoneKey(base+":idx:dedupe:", keys[8]) &&
		validJobStateOrNoneKey(base+":idx:state:", keys[9]) &&
		validSHA256OrNoneKey(base+":idx:tenant:", keys[10]) &&
		validJobRepoOrNoneKey(base+":idx:repo:", keys[11]) &&
		validSHA256OrNoneKey(base+":idx:pool:", keys[12]) &&
		keys[13] == base+":idx:state:cancelled" &&
		validPullRequestAdmissionBarrierKey(base, barrierKey)
}

func parseAdmittedJobIdentity(ctx *jobAdmissionContext) *ReplyError {
	var admitted admissionJobPayload
	if err := json.Unmarshal([]byte(ctx.payload), &admitted); err != nil {
		return ErrReply("ERR_BAD_INPUT")
	}
	repoID, group, cancel, hasConc := jobConcurrencyIdentity(admitted)
	if hasConc && (repoID <= 0 || repoID > 9007199254740991 || group == "") {
		return ErrReply("ERR_BAD_INPUT")
	}
	ctx.newCancel = cancel
	return nil
}

func jobConcurrencyIdentity(job admissionJobPayload) (int64, string, bool, bool) {
	if job.Impact == nil || job.Impact.SourceEvent == nil || job.Impact.SourceEvent.Concurrency == nil {
		return 0, "", false, false
	}
	c := job.Impact.SourceEvent.Concurrency
	return job.Impact.RepositoryID, c.Group, c.CancelInProgress, true
}

func jobRepositoryKey(job admissionJobPayload) (string, bool) {
	if job.Impact == nil {
		return "", true
	}
	if job.Impact.RepositoryID < 0 || job.Impact.RepositoryID > 9007199254740991 {
		return "", false
	}
	if job.Impact.RepositoryID > 0 {
		return "repository-id:" + strconv.FormatInt(job.Impact.RepositoryID, 10), true
	}
	if job.Impact.Repo == "" {
		return "", false
	}
	return "repository-name:" + job.Impact.Repo, true
}

func checkAdmissionPreconditions(f *Server, keys []string, ctx jobAdmissionContext) *ReplyError {
	if ctx.barrierKey != ctx.base+":pr-cancel:none" {
		if barrier, exists := f.DB[ctx.barrierKey]; exists && atoi(barrier["expires_at_ms"]) > ctx.nowMs {
			return ErrReply("ERR_PR_ADMISSION_BARRIER")
		}
	}
	if _, exists := f.DB[keys[0]]; exists {
		return ErrReply("ERR_ALREADY_EXISTS")
	}
	return nil
}

func loadInitialConcurrency(f *Server, concKey string, enabled bool) (string, bool, []jobConcurrencyPendingEntry, *ReplyError) {
	if !enabled {
		return "", false, []jobConcurrencyPendingEntry{}, nil
	}
	holder, holderExists, pending, valid := concurrencyState(f, concKey)
	if !valid {
		return "", false, nil, ErrReply("ERR_CONCURRENCY_CONFLICT")
	}
	return holder, holderExists, pending, nil
}

func validateSupersedeMutations(f *Server, keys []string, ctx jobAdmissionContext) ([]validatedSupersedeMutation, map[string]validatedSupersedeMutation, int64, int64, *ReplyError) {
	mutations := make([]validatedSupersedeMutation, 0, len(ctx.superseded))
	mutationByID := make(map[string]validatedSupersedeMutation, len(ctx.superseded))
	seen := make(map[string]struct{}, len(ctx.superseded))
	var supQueued, supActive int64
	for i, mutation := range ctx.superseded {
		if _, duplicate := seen[mutation.ID]; duplicate {
			return nil, nil, 0, 0, ErrReply("ERR_BAD_INPUT")
		}
		seen[mutation.ID] = struct{}{}
		item, rerr := validateOneSupersedeMutation(f, keys, ctx, i, mutation)
		if rerr != nil {
			return nil, nil, 0, 0, rerr
		}
		switch item.oldClass {
		case "queued":
			supQueued++
		case "active":
			supActive++
		}
		mutations = append(mutations, item)
		mutationByID[mutation.ID] = item
	}
	return mutations, mutationByID, supQueued, supActive, nil
}

func validateOneSupersedeMutation(f *Server, keys []string, ctx jobAdmissionContext, idx int, m supersedeMutation) (validatedSupersedeMutation, *ReplyError) {
	if m.ID == "" || m.ID == ctx.id || m.TenantID != ctx.tenant || m.IfMatch < 1 || m.Payload == "" {
		return validatedSupersedeMutation{}, ErrReply("ERR_BAD_INPUT")
	}
	entKey, concKey, supPRKey, supDedupeKey, supStateKey := keys[14+idx*5], keys[15+idx*5], keys[16+idx*5], keys[17+idx*5], keys[18+idx*5]
	if !validSupersedeKeys(ctx.base, m.ID, entKey, concKey, supPRKey, supDedupeKey, supStateKey) {
		return validatedSupersedeMutation{}, ErrReply("ERR_BAD_INPUT")
	}
	oldClass, rerr := validateSupersedePayloads(f, entKey, ctx.tenant, m)
	if rerr != nil {
		return validatedSupersedeMutation{}, rerr
	}
	if rerr := validateSupersedeConcurrency(f, ctx.base, keys[5], concKey, m.ID, ctx.newCancel); rerr != nil {
		return validatedSupersedeMutation{}, rerr
	}
	return validatedSupersedeMutation{
		mutation: m, entKey: entKey, concKey: concKey,
		prKey: supPRKey, dedupeKey: supDedupeKey, stateKey: supStateKey, oldClass: oldClass,
	}, nil
}

func validSupersedeKeys(base, id, entKey, concKey, prKey, dedupeKey, stateKey string) bool {
	return entKey == base+":ent:"+id &&
		(concKey == base+":conc:none" || strings.HasPrefix(concKey, base+":conc:")) &&
		validSHA256OrNoneKey(base+":idx:pr:", prKey) &&
		validSHA256OrNoneKey(base+":idx:dedupe:", dedupeKey) &&
		validJobStateOrNoneKey(base+":idx:state:", stateKey)
}

func validateSupersedePayloads(f *Server, entKey, tenant string, m supersedeMutation) (string, *ReplyError) {
	currentRev, exists := fakeGet(f, entKey, "rev")
	if !exists {
		return "", ErrReply("ERR_NOT_FOUND")
	}
	if atoi(currentRev) != m.IfMatch {
		return "", ErrReply("ERR_REVISION_MISMATCH")
	}
	oldRaw, _ := fakeGet(f, entKey, "payload")
	var oldJob, newJob admissionJobPayload
	if json.Unmarshal([]byte(oldRaw), &oldJob) != nil || json.Unmarshal([]byte(m.Payload), &newJob) != nil {
		return "", ErrReply("ERR_REVISION_MISMATCH")
	}
	if !validSupersedeStateTransition(oldJob, newJob, tenant, m) {
		return "", ErrReply("ERR_REVISION_MISMATCH")
	}
	if rerr := verifySupersedeIdentityMatch(oldJob, newJob); rerr != nil {
		return "", rerr
	}
	return jobAdmissionClass(oldJob.State), nil
}

func validSupersedeStateTransition(oldJob, newJob admissionJobPayload, tenant string, m supersedeMutation) bool {
	activeOld := oldJob.State == "queued" || oldJob.State == "dispatching" || oldJob.State == "running" || oldJob.State == "reconciling"
	return oldJob.ID == m.ID && oldJob.TenantID == tenant && activeOld &&
		newJob.ID == m.ID && newJob.TenantID == tenant && newJob.State == "cancelled" && newJob.Revision == m.IfMatch+1
}

func validJobConcurrencyIdentity(repoID int64, group string, hasConc bool) bool {
	return !hasConc || (repoID >= 0 && repoID <= 9007199254740991 && group != "")
}

func verifySupersedeIdentityMatch(oldJob, newJob admissionJobPayload) *ReplyError {
	oldRepoID, oldGroup, oldCancel, oldHasConc := jobConcurrencyIdentity(oldJob)
	newRepoID, newGroup, newCancel, newHasConc := jobConcurrencyIdentity(newJob)
	oldRepoKey, oldRepoValid := jobRepositoryKey(oldJob)
	newRepoKey, newRepoValid := jobRepositoryKey(newJob)
	if !oldRepoValid || !newRepoValid ||
		!validJobConcurrencyIdentity(oldRepoID, oldGroup, oldHasConc) ||
		!validJobConcurrencyIdentity(newRepoID, newGroup, newHasConc) {
		return ErrReply("ERR_BAD_INPUT")
	}
	if oldHasConc != newHasConc || oldRepoKey != newRepoKey || oldRepoID != newRepoID || oldGroup != newGroup || oldCancel != newCancel {
		return ErrReply("ERR_REVISION_MISMATCH")
	}
	return nil
}

func validateSupersedeConcurrency(f *Server, base, targetConcKey, concKey, id string, newCancel bool) *ReplyError {
	if concKey == base+":conc:none" {
		return nil
	}
	holder, holderExists, pending, valid := concurrencyState(f, concKey)
	if !valid {
		return ErrReply("ERR_CONCURRENCY_CONFLICT")
	}
	isHolder := holderExists && holder == id
	if !isHolder && !pendingHas(pending, id) {
		return ErrReply("ERR_CONCURRENCY_CONFLICT")
	}
	if concKey == targetConcKey && isHolder && !newCancel {
		return ErrReply("ERR_CONCURRENCY_CONFLICT")
	}
	return nil
}

func verifyConcurrencyCoverage(ctx jobAdmissionContext, holder string, holderExists bool, pending []jobConcurrencyPendingEntry, mutationByID map[string]validatedSupersedeMutation) *ReplyError {
	if !ctx.concurrencyEnabled {
		return nil
	}
	for _, entry := range pending {
		if _, ok := mutationByID[entry.ID]; !ok {
			return ErrReply("ERR_CONCURRENCY_CONFLICT")
		}
	}
	if holderExists && ctx.newCancel {
		if _, ok := mutationByID[holder]; !ok {
			return ErrReply("ERR_CONCURRENCY_CONFLICT")
		}
	}
	return nil
}

func checkAdmissionQuotas(f *Server, admKey string, ctx jobAdmissionContext, supQueued, supActive int64) *ReplyError {
	queued, _ := fakeGet(f, admKey, ctx.tenantKey+":queued")
	active, _ := fakeGet(f, admKey, ctx.tenantKey+":active")
	effectiveQueued := max(atoi(queued)-supQueued, 0)
	effectiveActive := max(atoi(active)-supActive, 0)
	if ctx.maxActive > 0 && effectiveActive >= ctx.maxActive {
		return ErrReply("ERR_QUOTA_EXCEEDED")
	}
	if ctx.class == "queued" && ctx.maxQueued > 0 && effectiveQueued+1 > ctx.maxQueued {
		return ErrReply("ERR_QUOTA_EXCEEDED")
	}
	return nil
}

func applySupersedeMutations(f *Server, keys []string, ctx jobAdmissionContext, mutations []validatedSupersedeMutation) *ReplyError {
	for _, item := range mutations {
		h := f.Hash(item.entKey)
		h["rev"] = strconv.FormatInt(item.mutation.IfMatch+1, 10)
		h["payload"] = item.mutation.Payload
		h["updated_ms"] = strconv.FormatInt(ctx.nowMs, 10)
		if item.oldClass != "none" {
			field := ctx.tenantKey + ":" + item.oldClass
			if n := atoi(f.Hash(keys[2])[field]); n > 0 {
				f.Hash(keys[2])[field] = strconv.FormatInt(n-1, 10)
			}
		}
		delete(f.Hash(keys[3]), ctx.tenantKey+":"+item.mutation.ID)
		clearSupersededIndexes(f, keys[13], ctx.base, item)
		if rerr := releaseSupersededConcurrency(f, keys, ctx.base, item); rerr != nil {
			return rerr
		}
	}
	return nil
}

func clearSupersededIndexes(f *Server, cancelledKey, base string, item validatedSupersedeMutation) {
	if item.prKey != base+":idx:pr:none" {
		delete(f.ZSets[item.prKey], item.mutation.ID)
	}
	if item.dedupeKey != base+":idx:dedupe:none" {
		delete(f.ZSets[item.dedupeKey], item.mutation.ID)
	}
	if item.stateKey != base+":idx:state:none" && item.stateKey != cancelledKey {
		delete(f.ZSets[item.stateKey], item.mutation.ID)
	}
	f.ZSet(cancelledKey)[item.mutation.ID] = 0
}

func releaseSupersededConcurrency(f *Server, keys []string, base string, item validatedSupersedeMutation) *ReplyError {
	if item.concKey == base+":conc:none" {
		return nil
	}
	if !releaseConcurrencyJob(f, item.concKey, item.mutation.ID) {
		return ErrReply("ERR_CONCURRENCY_CONFLICT")
	}
	if item.concKey != keys[5] && item.mutation.ConcGroupMember != "" {
		_, holderExists, pending, _ := concurrencyState(f, item.concKey)
		if !holderExists && len(pending) == 0 {
			delete(f.ZSets[keys[6]], item.mutation.ConcGroupMember)
		} else {
			f.ZSet(keys[6])[item.mutation.ConcGroupMember] = 0
		}
	}
	return nil
}

func writeAdmittedJob(f *Server, keys []string, ctx jobAdmissionContext) {
	generation := atoi(f.Hash(keys[4])["value"]) + 1
	f.Hash(keys[4])["value"] = strconv.FormatInt(generation, 10)
	h := f.Hash(keys[0])
	h["id"] = ctx.id
	h["rev"] = "1"
	h["generation"] = strconv.FormatInt(generation, 10)
	h["payload"] = ctx.payload
	h["created_ms"] = strconv.FormatInt(ctx.nowMs, 10)
	h["updated_ms"] = strconv.FormatInt(ctx.nowMs, 10)
	f.ZSet(keys[1])[ctx.id] = 0
	f.Hash(keys[2])[ctx.tenantKey+":"+ctx.class] = strconv.FormatInt(atoi(f.Hash(keys[2])[ctx.tenantKey+":"+ctx.class])+1, 10)
	f.Hash(keys[3])[ctx.tenantKey+":"+ctx.id] = ctx.class
	for idx, key := range keys[7:13] {
		if idx == 1 && ctx.class != "queued" {
			continue
		}
		if !strings.HasSuffix(key, ":none") {
			f.ZSet(key)[ctx.id] = 0
		}
	}
}

func updateAdmittedConcurrency(f *Server, keys []string, ctx jobAdmissionContext, initialWaiting bool) *ReplyError {
	if !ctx.concurrencyEnabled {
		return nil
	}
	holder, holderExists, pending, valid := concurrencyState(f, keys[5])
	if !valid {
		return ErrReply("ERR_CONCURRENCY_CONFLICT")
	}
	if initialWaiting {
		pending = append(pending, jobConcurrencyPendingEntry{ID: ctx.id, SinceMS: ctx.nowMs})
	} else {
		holder = ctx.id
		holderExists = true
	}
	writeConcurrencyState(f, keys[5], holder, holderExists, pending)
	if ctx.class == "queued" || len(pending) > 0 {
		f.ZSet(keys[6])[ctx.concGroupMember] = 0
	}
	return nil
}
