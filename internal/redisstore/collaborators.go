package redisstore

type controlAuxStore struct {
	store *EntityStore
}

type jobAdmissionStore struct {
	store *EntityStore
}

type jobIndexStore struct {
	store *EntityStore
}

type approvalIndexStore struct {
	store *EntityStore
}

type poolQuotaIndexStore struct {
	store *EntityStore
}

type attemptIndexStore struct {
	store *EntityStore
}

type eventIndexStore struct {
	store *EntityStore
}

type journalStore struct {
	store *EntityStore
}

type budgetActionStore struct {
	store *Store
}
