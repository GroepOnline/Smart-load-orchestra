<script lang="ts">
  import { needsOnboarding } from "../lib/api";
  import {
    capitalize,
    findLeaseForRunner,
    formatRelativeTime,
    formatRemaining,
    runnerActiveSlots,
    runnerArchSummary,
    runnerDisplayName,
    runnerSlotPercent,
    statusTone,
  } from "../lib/format";
  import type { OrchestraStore } from "../lib/store.svelte";
  import type { RunnerFilter } from "../lib/types";
  import OnboardingCard from "./OnboardingCard.svelte";

  interface Props {
    store: OrchestraStore;
  }

  let { store }: Props = $props();

  let counts = $derived({
    all: store.systems.length,
    online: store.systems.filter((s) => s.status === "online").length,
    draining: store.systems.filter((s) => s.status === "draining").length,
    paused: store.systems.filter((s) => s.status === "paused").length,
  });

  let filteredSystems = $derived(
    store.runnerFilter === "all"
      ? store.systems
      : store.systems.filter((s) => s.status === store.runnerFilter),
  );

  const filters: Array<{ id: RunnerFilter; label: string }> = [
    { id: "all", label: "All" },
    { id: "online", label: "Online" },
    { id: "draining", label: "Draining" },
    { id: "paused", label: "Paused" },
  ];
</script>

<section aria-label="Cluster Summary" class="summary-grid">
  <div class="card summary-card">
    <div class="summary-head">
      <span class="summary-label">Runners Online</span>
      <span class="dot ok-dot" aria-hidden="true"></span>
    </div>
    <div class="summary-num mono tabular-nums ok-text">
      {counts.online} <span class="summary-denom">/ {counts.all}</span>
    </div>
  </div>

  <button type="button" class="card-interactive summary-card" onclick={() => (store.activeTab = "approvals")}>
    <div class="summary-head">
      <span class="summary-label">Queued Jobs</span>
    </div>
    <div class="summary-row">
      <span class="summary-num mono tabular-nums">{store.queuedJobsCount}</span>
      <span class="summary-aside truncate">{store.pendingApprovalsCount} Approvals</span>
    </div>
  </button>
</section>

<section aria-label="Runner Filters" class="filter-strip">
  {#each filters as f}
    <button
      type="button"
      class="filter-pill"
      class:active={store.runnerFilter === f.id}
      onclick={() => (store.runnerFilter = f.id)}
    >
      {f.label} ({counts[f.id]})
    </button>
  {/each}
</section>

<section aria-label="Runner Status List" class="runner-list">
  {#if store.onboardingStatus && needsOnboarding(store.onboardingStatus)}
    <OnboardingCard status={store.onboardingStatus} />
  {/if}
  {#if filteredSystems.length === 0}
    <div class="card empty-state">
      No runners match the <strong>{store.runnerFilter}</strong> filter.
    </div>
  {:else}
    {#each filteredSystems as sys (sys.id)}
      {@const runningForSys = store.jobs.filter((j) => j.system_id === sys.id && j.state === "running").length}
      {@const usedSlots = runnerActiveSlots(sys, runningForSys)}
      {@const slotPct = runnerSlotPercent(usedSlots, sys.max_concurrency)}
      {@const tone = statusTone(sys.status)}
      {@const lease = findLeaseForRunner(sys, store.leases)}
      <button
        type="button"
        class="card-interactive runner-card"
        onclick={() => (store.sheet = { kind: "runner", id: sys.id })}
      >
        <div class="card-top">
          <div class="min-w-0">
            <div class="title-row">
              <h2 class="runner-name mono truncate">{runnerDisplayName(sys)}</h2>
              <span class="badge badge-{tone}">{capitalize(sys.status)}</span>
            </div>
            <p class="runner-meta truncate">{runnerArchSummary(sys)}</p>
          </div>
          <div class="slot-col">
            <span class="slot-text mono tabular-nums" class:muted={sys.status === "paused"}>
              {usedSlots} / {sys.max_concurrency} slots
            </span>
            <div class="progress-track slot-bar">
              <div class="progress-fill {tone}" style="width: {slotPct}%"></div>
            </div>
          </div>
        </div>
        <div class="card-foot">
          {#if lease}
            {@const rem = formatRemaining(lease.expires_at)}
            <span>
              Active lease: <strong class="mono foot-strong">{lease.key}</strong> · {rem.shortLabel}
            </span>
          {:else if sys.status === "draining"}
            <span>
              {sys.maintenance_reason || `Completing ${usedSlots} running job${usedSlots === 1 ? "" : "s"} before idle`}
            </span>
          {:else if sys.status === "paused"}
            <span>{sys.maintenance_reason || "Paused by operator"} · {formatRelativeTime(sys.updated_at)}</span>
          {:else}
            <span>Heartbeat {formatRelativeTime(sys.last_heartbeat_at ?? sys.updated_at)} · rev {sys.revision}</span>
          {/if}
        </div>
      </button>
    {/each}
  {/if}
</section>

<style>
  .summary-grid {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 12px;
  }
  .summary-card {
    display: flex;
    flex-direction: column;
    justify-content: space-between;
  }
  .summary-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
  }
  .summary-label {
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .ok-dot {
    width: 8px;
    height: 8px;
    color: var(--secondary);
  }
  .summary-num {
    margin-top: 8px;
    font-size: 22px;
    line-height: 28px;
    font-weight: 700;
  }
  .ok-text {
    color: var(--secondary);
  }
  .summary-denom {
    font-family: var(--font-sans);
    font-size: 14px;
    font-weight: 400;
    color: rgba(63, 72, 80, 0.65);
  }
  .summary-row {
    margin-top: 8px;
    display: flex;
    align-items: baseline;
    justify-content: space-between;
    gap: 8px;
  }
  .summary-row .summary-num {
    margin-top: 0;
  }
  .summary-aside {
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .runner-list {
    display: flex;
    flex-direction: column;
    gap: 12px;
  }
  .card-top {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 12px;
  }
  .min-w-0 {
    min-width: 0;
  }
  .title-row {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
  }
  .runner-name {
    margin: 0;
    font-size: 16px;
    line-height: 22px;
    font-weight: 700;
    color: var(--on-surface);
  }
  .runner-meta {
    margin: 4px 0 0;
    font-size: 12px;
    line-height: 16px;
    color: var(--on-surface-variant);
  }
  .slot-col {
    text-align: right;
    flex-shrink: 0;
  }
  .slot-text {
    font-size: 12px;
    font-weight: 600;
    color: var(--on-surface);
  }
  .slot-text.muted {
    color: var(--on-surface-variant);
  }
  .slot-bar {
    width: 80px;
    margin-top: 6px;
    margin-left: auto;
  }
  .card-foot {
    margin-top: 12px;
    padding-top: 12px;
    border-top: 1px solid rgba(191, 199, 210, 0.4);
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .foot-strong {
    color: var(--on-surface);
    font-weight: 500;
  }
</style>
