import { DEFAULT_BROWSER_CALLBACK_PATH } from "@groeponline/orchestra-sdk";
import { createMobileApiClient, describeApiError, isAuthError, isConflictError } from "./api";
import { clearCachedSnapshot, readCachedSnapshot, writeCachedSnapshot } from "./api-helpers";
import { createApiSliceFetcher, createRefreshCoordinator } from "./store-invalidation";
import { createAttemptTelemetryStore } from "./store-telemetry.svelte";
import { createTelemetryStream, type TelemetryStreamController } from "./stream";
import { createMobileTelemetry, type MobileTelemetryController } from "./telemetry";
import type {
  ApprovalRecord,
  ExclusiveLeaseRecord,
  JobFilter,
  JobRecord,
  MobileAuthState,
  OnboardingStatus,
  RunnerFilter,
  SheetTarget,
  StreamMode,
  SystemRecord,
  TabId,
  TelemetryOverview,
  ToastMessage,
} from "./types";

const RENEW_TTL_MS = 15 * 60 * 1000;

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
  let onboardingStatus = $state<OnboardingStatus | null>(cached?.onboardingStatus ?? null);
  let onboardingError = $state<string | null>(null);
  let lastUpdatedAt = $state<string>(cached?.updatedAt ?? "");
  let loading = $state(false);
  let mutating = $state(false);
  let authRequired = $state(!api.hasAuth());
  let authBusy = $state(false);
  let authReady = $state(false);
  let authState = $state<MobileAuthState>(api.getAuthState());
  let sheet = $state<SheetTarget>(null);
  let toast = $state<ToastMessage | null>(null);
  let toastCounter = 0;
  let streamCtrl: TelemetryStreamController | null = null;
  let telemetry: MobileTelemetryController = createMobileTelemetry();
  let detachTelemetryListeners: (() => void) | null = null;

  function syncAuthState() {
    authState = api.getAuthState();
    authRequired = !authState.isAuthenticated;
  }

  const attemptTelemetry = createAttemptTelemetryStore(api, () => {
    syncAuthState();
    authRequired = true;
    streamMode = "offline";
  });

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
    writeCachedSnapshot({ updatedAt, overview, systems, jobs, approvals, leases, onboardingStatus });
  }

  const fetchAndApplySlice = createApiSliceFetcher(api, {
    setOverview: (v) => (overview = v),
    setSystems: (v) => (systems = v),
    setJobs: (v) => (jobs = v),
    setApprovals: (v) => (approvals = v),
    setLeases: (v) => (leases = v),
    getOnboardingStatus: () => onboardingStatus,
    setOnboarding: (status, error) => {
      onboardingStatus = status;
      onboardingError = error;
    },
  });

  const refreshCoordinator = createRefreshCoordinator({
    hasAuth: () => api.hasAuth(),
    getActiveTab: () => activeTab,
    fetchSlice: fetchAndApplySlice,
    applyOverview: (nextOverview) => {
      overview = nextOverview;
    },
    setLoading: (next) => {
      loading = next;
    },
    syncAuthState,
    persistSnapshot,
    onUnauthenticated: () => {
      syncAuthState();
      streamMode = "offline";
    },
    onError: (err) => {
      if (isAuthError(err)) {
        refreshCoordinator.clearPending();
        syncAuthState();
        authRequired = true;
        streamMode = "offline";
      } else {
        streamMode = "reconnecting";
        telemetry.captureException(err, { action: "refresh_snapshot" });
      }
      showToast("error", describeApiError(err));
    },
  });

  function refresh(): Promise<void> {
    return refreshCoordinator.refreshAll();
  }

  function startStream() {
    streamCtrl?.stop();
    streamCtrl = createTelemetryStream(api, {
      onModeChange: (mode) => {
        streamMode = mode;
      },
      onEvent: (event) => {
        refreshCoordinator.handleEvent(event);
      },
      onOverviewResync: (nextOverview) => {
        void refreshCoordinator.handleOverviewResync(nextOverview);
      },
    });
    streamCtrl.start();
  }

  async function bootstrapAuth(): Promise<void> {
    authBusy = true;
    try {
      const cfg = await api.initAuthConfig();
      detachTelemetryListeners?.();
      telemetry = createMobileTelemetry(cfg.telemetry);
      detachTelemetryListeners = telemetry.attachWindowListeners();
      telemetry.captureEvent("pwa_session_started");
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
        telemetry.captureException(err, { action: label });
        showToast("error", describeApiError(err));
      }
    } finally {
      mutating = false;
    }
  }

  return {
    get activeTab() {
      return activeTab;
    },
    set activeTab(v: TabId) {
      activeTab = v;
    },
    get runnerFilter() {
      return runnerFilter;
    },
    set runnerFilter(v: RunnerFilter) {
      runnerFilter = v;
    },
    get jobFilter() {
      return jobFilter;
    },
    set jobFilter(v: JobFilter) {
      jobFilter = v;
    },
    get streamMode() {
      return streamMode;
    },
    get overview() {
      return overview;
    },
    get systems() {
      return systems;
    },
    get jobs() {
      return jobs;
    },
    get approvals() {
      return approvals;
    },
    get leases() {
      return leases;
    },
    get onboardingStatus() {
      return onboardingStatus;
    },
    get onboardingError() {
      return onboardingError;
    },
    get lastUpdatedAt() {
      return lastUpdatedAt;
    },
    get loading() {
      return loading;
    },
    get mutating() {
      return mutating;
    },
    get authRequired() {
      return authRequired;
    },
    get authBusy() {
      return authBusy;
    },
    get authReady() {
      return authReady;
    },
    get authState() {
      return authState;
    },
    get hasToken() {
      return authState.isAuthenticated;
    },
    get token() {
      return api.getToken();
    },
    get sheet() {
      return sheet;
    },
    set sheet(v: SheetTarget) {
      sheet = v;
    },
    get toast() {
      return toast;
    },
    get attemptsByJob() {
      return attemptTelemetry.attemptsByJob;
    },
    get attemptsLoading() {
      return attemptTelemetry.attemptsLoading;
    },
    get attemptsError() {
      return attemptTelemetry.attemptsError;
    },
    get logsByAttempt() {
      return attemptTelemetry.logsByAttempt;
    },
    get logsLoading() {
      return attemptTelemetry.logsLoading;
    },
    get logsError() {
      return attemptTelemetry.logsError;
    },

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
        detachTelemetryListeners?.();
        detachTelemetryListeners = null;
        streamCtrl?.stop();
        refreshCoordinator.clearPending();
      };
    },

    refresh,

    getJobDiagnostics: attemptTelemetry.getJobDiagnostics,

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
      refreshCoordinator.clearPending();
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
        onboardingStatus = null;
        onboardingError = null;
        attemptTelemetry.reset();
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
      telemetry.captureEvent("mobile_quick_action", { action: `runner_${action}` });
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
        () => {
          systems = snapshot;
        },
      );
    },

    async mutateJob(id: string, action: "cancel" | "retry") {
      telemetry.captureEvent("mobile_quick_action", { action: `job_${action}` });
      const snapshot = [...jobs];
      if (action === "cancel") {
        jobs = jobs.map((j) => (j.id === id ? { ...j, state: "cancelled" } : j));
      }
      await runMutation(
        action === "cancel" ? "Job cancelled" : "Job retried",
        async () => {
          const updated = action === "cancel" ? await api.cancelJob(id) : await api.retryJob(id);
          jobs = action === "cancel" ? jobs.map((j) => (j.id === id ? updated : j)) : [updated, ...jobs];
          await refresh();
        },
        () => {
          jobs = snapshot;
        },
      );
    },

    async mutateApproval(id: string, action: "approve" | "reject") {
      const item = approvals.find((a) => a.id === id);
      if (!item) return;
      telemetry.captureEvent("mobile_quick_action", { action: `approval_${action}` });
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
        () => {
          approvals = snapshot;
        },
      );
    },

    async renewLease(id: string) {
      const lease = leases.find((l) => l.id === id);
      if (!lease) return;
      telemetry.captureEvent("mobile_quick_action", { action: "lease_renew" });
      const snapshot = [...leases];
      const optimisticExpiry = new Date(Date.now() + RENEW_TTL_MS).toISOString();
      leases = leases.map((l) => (l.id === id ? { ...l, expires_at: optimisticExpiry } : l));
      await runMutation(
        "Lease renewed (+15m)",
        async () => {
          const updated = await api.renewExclusiveLease(id, lease.revision, RENEW_TTL_MS);
          leases = leases.map((l) => (l.id === id ? updated : l));
        },
        () => {
          leases = snapshot;
        },
      );
    },

    loadJobAttempts: attemptTelemetry.loadJobAttempts,

    loadAttemptLogs: attemptTelemetry.loadAttemptLogs,

    async releaseLease(id: string) {
      const lease = leases.find((l) => l.id === id);
      if (!lease) return;
      telemetry.captureEvent("mobile_quick_action", { action: "lease_release" });
      const snapshot = [...leases];
      leases = leases.filter((l) => l.id !== id);
      await runMutation(
        "Lease released",
        async () => {
          await api.releaseExclusiveLease(id, lease.revision);
        },
        () => {
          leases = snapshot;
        },
      );
    },
  };
}

export type OrchestraStore = ReturnType<typeof createOrchestraStore>;
