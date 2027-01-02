<script lang="ts">
  import { needsOnboarding } from "../lib/api";
  import { formatRemaining, formatRelativeTime } from "../lib/format";
  import { formatBytes, formatHitRate, hasOverviewCacheTelemetry } from "../lib/telemetry-format";
  import type { OrchestraStore } from "../lib/store.svelte";
  import OnboardingCard from "./OnboardingCard.svelte";

  interface Props {
    store: OrchestraStore;
  }

  let { store }: Props = $props();

  let totalCapacity = $derived(store.systems.reduce((sum, s) => sum + (s.max_concurrency ?? 0), 0));
  let runningJobs = $derived(store.jobs.filter((j) => j.state === "running" || j.state === "dispatching").length);
  let drainingCount = $derived(store.systems.filter((s) => s.status === "draining").length);
  let cacheTelemetry = $derived(store.overview?.cache_telemetry);
  let hasCacheData = $derived(hasOverviewCacheTelemetry(cacheTelemetry));
  let activeSidecars = $derived(store.overview?.active_sidecars ?? 0);
</script>

<section aria-label="Cluster Readiness" class="stack">
  {#if store.onboardingStatus && needsOnboarding(store.onboardingStatus)}
    <OnboardingCard status={store.onboardingStatus} />
  {/if}

  <div class="stat-grid">
    <button type="button" class="card-interactive stat-card" onclick={() => (store.activeTab = "runners")}>
      <div class="stat-head">
        <span class="stat-label">Runners Online</span>
        <span class="dot ok-dot" aria-hidden="true"></span>
      </div>
      <div class="stat-value mono tabular-nums ok-text">
        {store.onlineSystemsCount}
        <span class="stat-sub">/ {store.systems.length}</span>
      </div>
    </button>

    <button type="button" class="card-interactive stat-card" onclick={() => (store.activeTab = "queue")}>
      <div class="stat-head">
        <span class="stat-label">Queued Jobs</span>
      </div>
      <div class="stat-value mono tabular-nums">
        {store.queuedJobsCount}
        <span class="stat-sub">{runningJobs} running</span>
      </div>
    </button>

    <button type="button" class="card-interactive stat-card" onclick={() => (store.activeTab = "approvals")}>
      <div class="stat-head">
        <span class="stat-label">Pending Approvals</span>
      </div>
      <div class="stat-value mono tabular-nums" class:warn-text={store.pendingApprovalsCount > 0}>
        {store.pendingApprovalsCount}
      </div>
    </button>

    <div class="card stat-card">
      <div class="stat-head">
        <span class="stat-label">Total Slots</span>
      </div>
      <div class="stat-value mono tabular-nums">
        {totalCapacity}
        <span class="stat-sub">{drainingCount} draining</span>
      </div>
    </div>
  </div>

  <div class="card" aria-label="Build Cache and Sidecars">
    <div class="section-head">
      <h2 class="section-title">Build Cache &amp; Sidecars</h2>
      <span class="mono section-meta tabular-nums">{activeSidecars} active sidecar{activeSidecars === 1 ? "" : "s"}</span>
    </div>
    {#if !hasCacheData}
      <p class="muted-copy">No cache telemetry recorded yet.</p>
    {:else if cacheTelemetry}
      <div class="cache-grid">
        <div class="cache-metric">
          <span class="stat-label">Hit Rate</span>
          <span class="mono tabular-nums cache-value ok-text">{formatHitRate(cacheTelemetry.hit_rate)}</span>
        </div>
        <div class="cache-metric">
          <span class="stat-label">Hits / Misses</span>
          <span class="mono tabular-nums cache-value">
            {(cacheTelemetry.hits ?? 0) + (cacheTelemetry.remote_hits ?? 0)} / {(cacheTelemetry.misses ?? 0) + (cacheTelemetry.remote_misses ?? 0)}
          </span>
        </div>
        <div class="cache-metric">
          <span class="stat-label">Remote Download</span>
          <span class="mono tabular-nums cache-value">{formatBytes(cacheTelemetry.remote_download_bytes)}</span>
        </div>
        <div class="cache-metric">
          <span class="stat-label">Remote Upload</span>
          <span class="mono tabular-nums cache-value">{formatBytes(cacheTelemetry.remote_upload_bytes)}</span>
        </div>
      </div>
    {/if}
  </div>

  <div class="card">
    <div class="section-head">
      <h2 class="section-title">Active Exclusive Leases</h2>
      <span class="mono section-meta">{store.leases.length} held</span>
    </div>
    {#if store.leases.length === 0}
      <p class="muted-copy">No active exclusive leases.</p>
    {:else}
      <div class="lease-list">
        {#each store.leases as lease (lease.id)}
          {@const rem = formatRemaining(lease.expires_at)}
          <div class="lease-row">
            <div class="min-w-0">
              <div class="mono lease-key truncate">{lease.key}</div>
              <div class="lease-meta truncate">Holder: {lease.holder_id} · fence #{lease.fence_token}</div>
            </div>
            <span class="mono lease-rem tabular-nums">{rem.shortLabel}</span>
          </div>
        {/each}
      </div>
    {/if}
  </div>

  <div class="card">
    <div class="section-head">
      <h2 class="section-title">Telemetry Snapshot</h2>
      <span class="mono section-meta">{store.overview?.snapshot_cursor || "—"}</span>
    </div>
    <p class="muted-copy">
      Last synced: {store.lastUpdatedAt ? formatRelativeTime(store.lastUpdatedAt) : "not yet synced"}
    </p>
  </div>
</section>

<style>
  .stack {
    display: flex;
    flex-direction: column;
    gap: 12px;
  }
  .stat-grid {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 12px;
  }
  .stat-card {
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    min-height: 92px;
  }
  .stat-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
  }
  .stat-label {
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .ok-dot {
    color: var(--secondary);
    width: 8px;
    height: 8px;
  }
  .stat-value {
    margin-top: 8px;
    font-size: 22px;
    line-height: 28px;
    font-weight: 700;
    display: flex;
    align-items: baseline;
    gap: 6px;
    flex-wrap: wrap;
  }
  .ok-text {
    color: var(--secondary);
  }
  .warn-text {
    color: var(--tertiary);
  }
  .stat-sub {
    font-family: var(--font-sans);
    font-size: 12px;
    font-weight: 400;
    color: var(--on-surface-variant);
  }
  .section-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-bottom: 10px;
  }
  .section-title {
    margin: 0;
    font-size: 14px;
    font-weight: 600;
  }
  .section-meta {
    font-size: 11px;
    color: var(--on-surface-variant);
  }
  .muted-copy {
    margin: 0;
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .lease-list {
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .lease-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    padding-top: 10px;
    border-top: 1px solid rgba(191, 199, 210, 0.4);
  }
  .lease-row:first-child {
    padding-top: 0;
    border-top: none;
  }
  .min-w-0 {
    min-width: 0;
  }
  .lease-key {
    font-size: 12px;
    font-weight: 600;
  }
  .lease-meta {
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .lease-rem {
    font-size: 12px;
    font-weight: 600;
    color: var(--primary);
    flex-shrink: 0;
  }
  .cache-grid {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 10px;
  }
  .cache-metric {
    display: flex;
    flex-direction: column;
    gap: 2px;
    padding: 8px 10px;
    border-radius: 8px;
    background: var(--surface-low);
  }
  .cache-value {
    font-size: 15px;
    font-weight: 600;
  }
</style>
