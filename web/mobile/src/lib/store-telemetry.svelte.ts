import { describeApiError, isAuthError, type MobileApiClient } from "./api";
import type { AttemptRecord, JobDiagnostics, LogRecordItem } from "./types";

export function createAttemptTelemetryStore(api: MobileApiClient, onAuthError: () => void) {
  let attemptsByJob = $state<Record<string, AttemptRecord[]>>({});
  let attemptsLoading = $state<Record<string, boolean>>({});
  let attemptsError = $state<Record<string, string>>({});
  let logsByAttempt = $state<Record<string, LogRecordItem[]>>({});
  let logsLoading = $state<Record<string, boolean>>({});
  let logsError = $state<Record<string, string>>({});

  return {
    get attemptsByJob() {
      return attemptsByJob;
    },
    get attemptsLoading() {
      return attemptsLoading;
    },
    get attemptsError() {
      return attemptsError;
    },
    get logsByAttempt() {
      return logsByAttempt;
    },
    get logsLoading() {
      return logsLoading;
    },
    get logsError() {
      return logsError;
    },

    reset() {
      attemptsByJob = {};
      attemptsLoading = {};
      attemptsError = {};
      logsByAttempt = {};
      logsLoading = {};
      logsError = {};
    },

    async getJobDiagnostics(id: string, logTailLines = 100): Promise<JobDiagnostics> {
      try {
        return await api.getJobDiagnostics(id, logTailLines);
      } catch (err) {
        if (isAuthError(err)) {
          onAuthError();
        }
        throw err;
      }
    },

    async loadJobAttempts(jobId: string, force = false): Promise<AttemptRecord[]> {
      if (!api.hasAuth() || !jobId) return [];
      if (!force && attemptsByJob[jobId] !== undefined) {
        return attemptsByJob[jobId];
      }
      if (attemptsLoading[jobId]) {
        return attemptsByJob[jobId] ?? [];
      }
      attemptsLoading = { ...attemptsLoading, [jobId]: true };
      attemptsError = { ...attemptsError, [jobId]: "" };
      try {
        const res = await api.listJobAttempts(jobId);
        attemptsByJob = { ...attemptsByJob, [jobId]: res.items };
        return res.items;
      } catch (err) {
        const msg = describeApiError(err);
        attemptsError = { ...attemptsError, [jobId]: msg };
        if (isAuthError(err)) {
          onAuthError();
        }
        return attemptsByJob[jobId] ?? [];
      } finally {
        attemptsLoading = { ...attemptsLoading, [jobId]: false };
      }
    },

    async loadAttemptLogs(attemptId: string, force = false): Promise<LogRecordItem[]> {
      if (!api.hasAuth() || !attemptId) return [];
      if (!force && logsByAttempt[attemptId] !== undefined) {
        return logsByAttempt[attemptId];
      }
      if (logsLoading[attemptId]) {
        return logsByAttempt[attemptId] ?? [];
      }
      logsLoading = { ...logsLoading, [attemptId]: true };
      logsError = { ...logsError, [attemptId]: "" };
      try {
        const res = await api.getAttemptLogs(attemptId);
        logsByAttempt = { ...logsByAttempt, [attemptId]: res.items };
        return res.items;
      } catch (err) {
        const msg = describeApiError(err);
        logsError = { ...logsError, [attemptId]: msg };
        if (isAuthError(err)) {
          onAuthError();
        }
        return logsByAttempt[attemptId] ?? [];
      } finally {
        logsLoading = { ...logsLoading, [attemptId]: false };
      }
    },
  };
}
