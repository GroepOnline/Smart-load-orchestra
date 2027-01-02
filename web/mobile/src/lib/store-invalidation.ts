import type { MobileApiClient } from "./api";
import type {
  ApprovalRecord,
  ExclusiveLeaseRecord,
  JobRecord,
  OnboardingStatus,
  SystemRecord,
  TabId,
  TelemetryEvent,
  TelemetryOverview,
} from "./types";

export type RefreshSlice = "overview" | "systems" | "jobs" | "approvals" | "leases" | "onboardingStatus";

export interface SliceStateTarget {
  setOverview: (v: TelemetryOverview) => void;
  setSystems: (v: SystemRecord[]) => void;
  setJobs: (v: JobRecord[]) => void;
  setApprovals: (v: ApprovalRecord[]) => void;
  setLeases: (v: ExclusiveLeaseRecord[]) => void;
  getOnboardingStatus: () => OnboardingStatus | null;
  setOnboarding: (status: OnboardingStatus | null, error: string | null) => void;
}

export function createApiSliceFetcher(api: MobileApiClient, target: SliceStateTarget) {
  return async function fetchAndApplySlice(slice: RefreshSlice): Promise<void> {
    switch (slice) {
      case "overview":
        target.setOverview(await api.fetchOverview());
        return;
      case "systems":
        target.setSystems(await api.fetchSystems());
        return;
      case "jobs":
        target.setJobs(await api.fetchJobs());
        return;
      case "approvals":
        target.setApprovals(await api.fetchApprovals());
        return;
      case "leases":
        target.setLeases(await api.fetchLeases());
        return;
      case "onboardingStatus": {
        const res = await api.fetchOnboardingStatus(target.getOnboardingStatus());
        target.setOnboarding(res.status, res.error);
        return;
      }
    }
  };
}

export const ALL_REFRESH_SLICES: readonly RefreshSlice[] = [
  "overview",
  "systems",
  "jobs",
  "approvals",
  "leases",
  "onboardingStatus",
];

export const NON_OVERVIEW_SLICES: readonly RefreshSlice[] = [
  "systems",
  "jobs",
  "approvals",
  "leases",
  "onboardingStatus",
];

export const REFRESH_DEBOUNCE_MS = 500;

const CONFIG_ONBOARDING_PREFIXES = [
  "config.",
  "onboarding.",
  "platform_policy.",
  "pool.",
  "execution_profile.",
  "source.",
  "rule.",
  "rules.",
] as const;

export function activeTabSlices(tab: TabId): RefreshSlice[] {
  switch (tab) {
    case "runners":
      return ["overview", "systems", "leases"];
    case "queue":
      return ["overview", "jobs"];
    case "approvals":
      return ["overview", "approvals"];
    default:
      return ["overview", "systems", "jobs", "approvals"];
  }
}

export function slicesForTelemetryEvent(eventType: string | undefined, activeTab: TabId): RefreshSlice[] {
  const normalized = (eventType ?? "").trim().toLowerCase();
  if (normalized === "telemetry.ping") {
    return [];
  }
  if (normalized.startsWith("job.") || normalized.startsWith("attempt.") || normalized.startsWith("dlq.")) {
    return ["jobs", "overview"];
  }
  if (normalized.startsWith("system.") || normalized.startsWith("registration.")) {
    return ["systems", "overview"];
  }
  if (normalized.startsWith("approval.")) {
    return ["approvals", "jobs"];
  }
  if (normalized.startsWith("lease.") || normalized.startsWith("exclusive_lease.")) {
    return ["leases"];
  }
  if (CONFIG_ONBOARDING_PREFIXES.some((prefix) => normalized.startsWith(prefix))) {
    return ["onboardingStatus"];
  }
  return activeTabSlices(activeTab);
}

export interface RefreshCoordinatorOptions {
  debounceMs?: number;
  hasAuth: () => boolean;
  getActiveTab: () => TabId;
  fetchSlice: (slice: RefreshSlice) => Promise<void>;
  applyOverview: (overview: TelemetryOverview) => void;
  setLoading: (loading: boolean) => void;
  syncAuthState: () => void;
  persistSnapshot: () => void;
  onUnauthenticated: () => void;
  onError: (err: unknown) => void;
}

export interface RefreshCoordinator {
  refreshAll(): Promise<void>;
  refreshSlices(
    slices: readonly RefreshSlice[],
    opts?: { showLoading?: boolean; persistOnSettle?: boolean },
  ): Promise<void>;
  handleEvent(event: TelemetryEvent): void;
  handleOverviewResync(nextOverview: TelemetryOverview): Promise<void>;
  clearPending(): void;
}

export function createRefreshCoordinator(options: RefreshCoordinatorOptions): RefreshCoordinator {
  const debounceMs = options.debounceMs ?? REFRESH_DEBOUNCE_MS;
  const dirtySlices = new Set<RefreshSlice>();
  const inFlightSlices = new Set<RefreshSlice>();
  let debounceTimer: ReturnType<typeof setTimeout> | null = null;

  function clearTimer() {
    if (debounceTimer) {
      clearTimeout(debounceTimer);
      debounceTimer = null;
    }
  }

  function scheduleFlush() {
    if (debounceTimer || dirtySlices.size === 0) return;
    debounceTimer = setTimeout(() => {
      debounceTimer = null;
      const batch = [...dirtySlices];
      dirtySlices.clear();
      if (batch.length > 0) {
        void refreshSlices(batch, { showLoading: false });
      }
    }, debounceMs);
  }

  async function refreshSlices(
    slices: readonly RefreshSlice[],
    opts?: { showLoading?: boolean; persistOnSettle?: boolean },
  ): Promise<void> {
    if (!options.hasAuth()) {
      clearPending();
      options.onUnauthenticated();
      return;
    }
    const toFetch: RefreshSlice[] = [];
    const seen = new Set<RefreshSlice>();
    for (const slice of slices) {
      if (seen.has(slice)) continue;
      seen.add(slice);
      if (inFlightSlices.has(slice)) {
        dirtySlices.add(slice);
      } else {
        dirtySlices.delete(slice);
        inFlightSlices.add(slice);
        toFetch.push(slice);
      }
    }
    if (toFetch.length === 0) {
      if (opts?.persistOnSettle) {
        options.persistSnapshot();
      }
      return;
    }
    const showLoading = Boolean(opts?.showLoading);
    if (showLoading) {
      options.setLoading(true);
    }
    let persisted = false;
    try {
      await Promise.all(toFetch.map((slice) => options.fetchSlice(slice)));
      options.syncAuthState();
      options.persistSnapshot();
      persisted = true;
    } catch (err) {
      options.onError(err);
      if (opts?.persistOnSettle && !persisted) {
        options.persistSnapshot();
      }
    } finally {
      for (const slice of toFetch) {
        inFlightSlices.delete(slice);
      }
      if (showLoading) {
        options.setLoading(false);
      }
      if (dirtySlices.size > 0 && options.hasAuth()) {
        scheduleFlush();
      }
    }
  }

  function clearPending() {
    clearTimer();
    dirtySlices.clear();
  }

  return {
    refreshAll() {
      return refreshSlices(ALL_REFRESH_SLICES, { showLoading: true });
    },
    refreshSlices,
    handleEvent(event: TelemetryEvent) {
      const slices = slicesForTelemetryEvent(event.type, options.getActiveTab());
      if (slices.length === 0) return;
      for (const slice of slices) {
        dirtySlices.add(slice);
      }
      scheduleFlush();
    },
    handleOverviewResync(nextOverview: TelemetryOverview) {
      options.applyOverview(nextOverview);
      dirtySlices.delete("overview");
      return refreshSlices(NON_OVERVIEW_SLICES, { showLoading: false, persistOnSettle: true });
    },
    clearPending,
  };
}
