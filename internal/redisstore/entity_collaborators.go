package redisstore

type approvalIndexStore struct{ store *EntityStore }
type attemptIndexStore struct{ store *EntityStore }
type decisionTraceIndexStore struct{ store *EntityStore }
type eventIndexStore struct{ store *EntityStore }
type eventTriggerIndexStore struct{ store *EntityStore }
type jobIndexStore struct{ store *EntityStore }
type jobDependencyStore struct{ store *EntityStore }
type jobRetryIndexStore struct{ store *EntityStore }
type jobAdmissionStore struct{ store *EntityStore }
type controlAuxStore struct{ store *EntityStore }
type journalProjectionStore struct{ store *EntityStore }
type poolScheduleIndexStore struct{ store *EntityStore }
type systemDrainingIndexStore struct{ store *EntityStore }
type poolBacklogStore struct{ store *EntityStore }
type tenantQuotaIndexStore struct{ store *EntityStore }

func (s *EntityStore) initCollaborators() {
	s.approvalIndexStore = approvalIndexStore{store: s}
	s.attemptIndexStore = attemptIndexStore{store: s}
	s.decisionTraceIndexStore = decisionTraceIndexStore{store: s}
	s.eventIndexStore = eventIndexStore{store: s}
	s.eventTriggerIndexStore = eventTriggerIndexStore{store: s}
	s.jobIndexStore = jobIndexStore{store: s}
	s.jobDependencyStore = jobDependencyStore{store: s}
	s.jobRetryIndexStore = jobRetryIndexStore{store: s}
	s.jobAdmissionStore = jobAdmissionStore{store: s}
	s.controlAuxStore = controlAuxStore{store: s}
	s.journalProjectionStore = journalProjectionStore{store: s}
	s.poolScheduleIndexStore = poolScheduleIndexStore{store: s}
	s.systemDrainingIndexStore = systemDrainingIndexStore{store: s}
	s.poolBacklogStore = poolBacklogStore{store: s}
	s.tenantQuotaIndexStore = tenantQuotaIndexStore{store: s}
	s.ilbPolicyStore = ilbPolicyStore{store: s}
}
