import { DEFAULT_BROWSER_CALLBACK_PATH } from "@groeponline/orchestra-sdk";
import { createMobileApiClient, describeApiError, isAuthError, isConflictError } from "./api";
import { createTelemetryStream, type TelemetryStreamController } from "./stream";
import type {
  ApprovalRecord,
  AttemptRecord,
  CachedSnapshot,
  ExclusiveLeaseRecord,
  JobFilter,
  JobRecord,
  LogRecordItem,
  MobileAuthState,
  RunnerFilter,
  SheetTarget,
  StreamMode,
  SystemRecord,
  TabId,
  TelemetryOverview,
  ToastMessage,
} from "./types";

const SNAPSHOT_CACHE_KEY = "orchestra_mobile_snapshot_v1";
const RENEW_TTL_MS = 15 * 60 * 1000;

function readCachedSnapshot(): CachedSnapshot | null {
  try {
    const raw = globalThis.localStorage?.getItem(SNAPSHOT_CACHE_KEY);
    if (!raw) return null;
    return JSON.parse(raw) as CachedSnapshot;
  } catch {
    return null;
  }
}

function writeCachedSnapshot(snapshot: CachedSnapshot): void {
  try {
    globalThis.localStorage?.setItem(SNAPSHOT_CACHE_KEY, JSON.stringify(snapshot));
  } catch {
    // Ignore storage quota errors in private mode.
  }
}

function clearCachedSnapshot(): void {
  try {
    globalThis.localStorage?.removeItem(SNAPSHOT_CACHE_KEY);
  } catch {
    // Ignore restricted storage contexts.
  }
}

function isAuthCallbackLocation(callbackPath: string): boolean {
  const loc = globalThis.location;
  if (!loc) return false;
  return loc.pathname === callbackPath || loc.pathname === `${callbackPath}/`;
}

function stripCallbackQueryFromUrl(): void {
  try {
    globalThis.history?.replaceState({}, "", "/app");
  } catch {
    // Ignore restricted history APIs.
  }
}

export function createOrchestraStore() {
  const api = createMobileApiClient();
  const cached = readCachedSnapshot();

  let activeTab = $state<TabId>("runners");
  let runnerFilter = $state<RunnerFilter>("all");
  let jobFilter = $state<JobFilter>("all");
  let streamMode = $state<StreamMode>(api.hasAuth() ? "reconnecting" : "offline");
  let overview = $state<TelemetryOverview | null>(cached?.overview ?? null);
  let systems = $state<SystemRecord[]>(cached?.systems ?? []);
  let jobs = $state<JobRecord[]>(cached?.jobs ?? []);
  let approvals = $state<ApprovalRecord[]>(cached?.approvals ?? []);
  let leases = $state<ExclusiveLeaseRecord[]>(cached?.leases ?? []);
  let lastUpdatedAt = $state<string>(cached?.updatedAt ?? "");
  let loading = $state(false);
  let mutating = $state(false);
  let authRequired = $state(!api.hasAuth());
  let authBusy = $state(false);
  let authReady = $state(false);
  let authState = $state<MobileAuthState>(api.getAuthState());
  let sheet = $state<SheetTarget>(null);
  let toast = $state<ToastMessage | null>(null);
  let attemptsByJob = $state<Record<string, AttemptRecord[]>>({});
  let attemptsLoading = $state<Record<string, boolean>>({});
  let attemptsError = $state<Record<string, string>>({});
  let logsByAttempt = $state<Record<string, LogRecordItem[]>>({});
  let logsLoading = $state<Record<string, boolean>>({});
  let logsError = $state<Record<string, string>>({});
  let toastCounter = 0;
  let streamCtrl: TelemetryStreamController | null = null;
  let refreshDebounce: ReturnType<typeof setTimeout> | null = null;

  function syncAuthState() {
    authState = api.getAuthState();
    authRequired = !authState.isAuthenticated;
  }

  function showToast(tone: ToastMessage["tone"], text: string) {
    const id = ++toastCounter;
    toast = { id, tone, text };
    setTimeout(() => {
      if (toast?.id === id) toast = null;
    }, 3600);
  }

  function persistSnapshot() {
    const updatedAt = new Date().toISOString();
    lastUpdatedAt = updatedAt;
    writeCachedSnapshot({ updatedAt, overview, systems, jobs, approvals, leases });
  }

  async function refresh(): Promise<void> {
    if (!api.hasAuth()) {
      syncAuthState();
      streamMode = "offline";
      return;
    }
    loading = true;
    try {
      const snap = await api.fetchClusterSnapshot();
      overview = snap.overview;
      systems = snap.systems;
      jobs = snap.jobs;
      approvals = snap.approvals;
      leases = snap.leases;
      syncAuthState();
      persistSnapshot();
    } catch (err) {
      if (isAuthError(err)) {
        syncAuthState();
        authRequired = true;
        streamMode = "offline";
      } else {
        streamMode = "reconnecting";
      }
      showToast("error", describeApiError(err));
    } finally {
      loading = false;
    }
  }

  function startStream() {
    streamCtrl?.stop();
    streamCtrl = createTelemetryStream(api, {
      onModeChange: (mode) => {
        streamMode = mode;
      },
      onEvent: () => {
        if (refreshDebounce) return;
        refreshDebounce = setTimeout(() => {
          refreshDebounce = null;
          void refresh();
        }, 500);
      },
      onOverviewResync: (nextOverview) => {
        overview = nextOverview;
        persistSnapshot();
        void refresh();
      },
    });
    streamCtrl.start();
  }

  async function bootstrapAuth(): Promise<void> {
    authBusy = true;
    try {
      const cfg = await api.initAuthConfig();
      const callbackPath = cfg.redirect_path || DEFAULT_BROWSER_CALLBACK_PATH;
      if (isAuthCallbackLocation(callbackPath)) {
        try {
          await api.handleAuthCallback(globalThis.location?.href);
          showToast("success", "Signed in");
        } catch (err) {
          showToast("error", describeApiError(err));
        } finally {
          stripCallbackQueryFromUrl();
        }
      }
      syncAuthState();
      if (api.hasAuth()) {
        await refresh();
        startStream();
      } else {
        streamMode = "offline";
      }
    } finally {
      authBusy = false;
      authReady = true;
    }
  }

  async function runMutation(label: string, action: () => Promise<void>, rollback?: () => void) {
    mutating = true;
    try {
      await action();
      persistSnapshot();
      showToast("success", label);
    } catch (err) {
      rollback?.();
      if (isConflictError(err)) {
        showToast("warning", describeApiError(err));
        await refresh();
      } else if (isAuthError(err)) {
        syncAuthState();
        authRequired = true;
        sheet = { kind: "auth" };
        showToast("error", describeApiError(err));
      } else {
        showToast("error", describeApiError(err));
      }
    } finally {
      mutating = false;
    }
  }

  return {
    get activeTab() { return activeTab; },
    set activeTab(v: TabId) { activeTab = v; },
    get runnerFilter() { return runnerFilter; },
    set runnerFilter(v: RunnerFilter) { runnerFilter = v; },
    get jobFilter() { return jobFilter; },
    set jobFilter(v: JobFilter) { jobFilter = v; },
    get streamMode() { return streamMode; },
    get overview() { return overview; },
    get systems() { return systems; },
    get jobs() { return jobs; },
    get approvals() { return approvals; },
    get leases() { return leases; },
    get lastUpdatedAt() { return lastUpdatedAt; },
    get loading() { return loading; },
    get mutating() { return mutating; },
    get authRequired() { return authRequired; },
    get authBusy() { return authBusy; },
    get authReady() { return authReady; },
    get authState() { return authState; },
    get hasToken() { return authState.isAuthenticated; },
    get token() { return api.getToken(); },
    get sheet() { return sheet; },
    set sheet(v: SheetTarget) { sheet = v; },
    get toast() { return toast; },
    get attemptsByJob() { return attemptsByJob; },
    get attemptsLoading() { return attemptsLoading; },
    get attemptsError() { return attemptsError; },
    get logsByAttempt() { return logsByAttempt; },
    get logsLoading() { return logsLoading; },
    get logsError() { return logsError; },

    get pendingApprovalsCount() {
      return approvals.filter((a) => a.status === "pending").length;
    },
    get onlineSystemsCount() {
      return systems.filter((s) => s.status === "online").length;
    },
    get queuedJobsCount() {
      return overview?.queued_jobs ?? jobs.filter((j) => j.state === "queued").length;
    },

    init() {
      void bootstrapAuth();
      return () => {
        streamCtrl?.stop();
        if (refreshDebounce) clearTimeout(refreshDebounce);
      };
    },

    refresh,

    async signInWithOAuth() {
      authBusy = true;
      try {
        await api.login();
      } catch (err) {
        authBusy = false;
        showToast("error", describeApiError(err));
      }
    },

    async signOut() {
      authBusy = true;
      streamCtrl?.stop();
      streamMode = "offline";
      let revokeWarning = false;
      try {
        await api.signOut();
      } catch {
        revokeWarning = true;
      } finally {
        clearCachedSnapshot();
        overview = null;
        systems = [];
        jobs = [];
        approvals = [];
        leases = [];
        attemptsByJob = {};
        attemptsLoading = {};
        attemptsError = {};
        logsByAttempt = {};
        logsLoading = {};
        logsError = {};
        lastUpdatedAt = "";
        syncAuthState();
        sheet = null;
        authBusy = false;
      }
      showToast(
        revokeWarning ? "warning" : "info",
        revokeWarning ? "Signed out locally; server revocation could not be reached." : "Signed out",
      );
    },

    async saveToken(nextToken: string) {
      api.setToken(nextToken);
      syncAuthState();
      sheet = null;
      if (api.hasAuth()) {
        await refresh();
        startStream();
      } else {
        streamCtrl?.stop();
        streamMode = "offline";
      }
    },

    async mutateRunner(id: string, action: "pause" | "resume" | "drain") {
      const prev = systems.find((s) => s.id === id);
      if (!prev) return;
      const nextStatus: SystemRecord["status"] =
        action === "pause" ? "paused" : action === "drain" ? "draining" : "online";
      const snapshot = [...systems];
      systems = systems.map((s) => (s.id === id ? { ...s, status: nextStatus } : s));
      await runMutation(
        `Runner ${action}d`,
        async () => {
          if (action === "pause") await api.pauseSystem(id, "Paused via mobile PWA");
          if (action === "resume") await api.resumeSystem(id);
          if (action === "drain") await api.drainSystem(id, "Drained via mobile PWA");
          await refresh();
        },
        () => { systems = snapshot; },
      );
    },

    async mutateJob(id: string, action: "cancel" | "retry") {
      const snapshot = [...jobs];
      if (action === "cancel") {
        jobs = jobs.map((j) => (j.id === id ? { ...j, state: "cancelled" } : j));
      }
      await runMutation(
        action === "cancel" ? "Job cancelled" : "Job retried",
        async () => {
          const updated = action === "cancel" ? await api.cancelJob(id) : await api.retryJob(id);
          jobs = action === "cancel"
            ? jobs.map((j) => (j.id === id ? updated : j))
            : [updated, ...jobs];
          await refresh();
        },
        () => { jobs = snapshot; },
      );
    },

    async mutateApproval(id: string, action: "approve" | "reject") {
      const item = approvals.find((a) => a.id === id);
      if (!item) return;
      const snapshot = [...approvals];
      const nextStatus: ApprovalRecord["status"] = action === "approve" ? "approved" : "rejected";
      approvals = approvals.map((a) => (a.id === id ? { ...a, status: nextStatus } : a));
      await runMutation(
        action === "approve" ? "Approval granted" : "Approval rejected",
        async () => {
          const updated =
            action === "approve"
              ? await api.approveApproval(id, item.revision)
              : await api.rejectApproval(id, item.revision);
          approvals = approvals.map((a) => (a.id === id ? updated : a));
          sheet = null;
          await refresh();
        },
        () => { approvals = snapshot; },
      );
    },

    async renewLease(id: string) {
      const lease = leases.find((l) => l.id === id);
      if (!lease) return;
      const snapshot = [...leases];
      const optimisticExpiry = new Date(Date.now() + RENEW_TTL_MS).toISOString();
      leases = leases.map((l) => (l.id === id ? { ...l, expires_at: optimisticExpiry } : l));
      await runMutation(
        "Lease renewed (+15m)",
        async () => {
          const updated = await api.renewExclusiveLease(id, lease.revision, RENEW_TTL_MS);
          leases = leases.map((l) => (l.id === id ? updated : l));
        },
        () => { leases = snapshot; },
      );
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
          syncAuthState();
          authRequired = true;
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
          syncAuthState();
          authRequired = true;
        }
        return logsByAttempt[attemptId] ?? [];
      } finally {
        logsLoading = { ...logsLoading, [attemptId]: false };
      }
    },

    async releaseLease(id: string) {
      const lease = leases.find((l) => l.id === id);
      if (!lease) return;
      const snapshot = [...leases];
      leases = leases.filter((l) => l.id !== id);
      await runMutation(
        "Lease released",
        async () => {
          await api.releaseExclusiveLease(id, lease.revision);
        },
        () => { leases = snapshot; },
      );
    },
  };
}

export type OrchestraStore = ReturnType<typeof createOrchestraStore>;
