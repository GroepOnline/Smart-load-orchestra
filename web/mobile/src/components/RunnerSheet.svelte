<script lang="ts">
  import { canMutateWorkerLeases } from "../lib/api";
  import {
    capitalize,
    findLeaseForRunner,
    formatRelativeTime,
    formatRemaining,
    runnerActiveSlots,
    runnerArchSummary,
    runnerDisplayName,
    statusTone,
  } from "../lib/format";
  import type { OrchestraStore } from "../lib/store.svelte";
  import type { SystemRecord } from "../lib/types";
  import BottomSheet from "./BottomSheet.svelte";
  import Icon from "./Icon.svelte";

  interface Props {
    store: OrchestraStore;
    system: SystemRecord;
    onclose: () => void;
  }

  let { store, system, onclose }: Props = $props();

  let activeJobs = $derived(store.jobs.filter((j) => j.system_id === system.id && j.state === "running"));
  let usedSlots = $derived(runnerActiveSlots(system, activeJobs.length));
  let lease = $derived(findLeaseForRunner(system, store.leases));
  let canMutateLease = $derived(canMutateWorkerLeases(store.authState));
  let leaseRem = $derived(lease ? formatRemaining(lease.expires_at) : null);
  let activeAttempt = $derived(activeJobs[0] ?? null);
  let cpuLabel = $derived(
    typeof system.cpu_percent === "number"
      ? `${Math.round(system.cpu_percent)}%`
      : `${Math.max(1, Math.round(system.resources.cpu_millis / 1000))}c`,
  );
</script>

<BottomSheet
  title={runnerDisplayName(system)}
  subtitle={`${runnerArchSummary(system)} · rev ${system.revision}`}
  badgeLabel={capitalize(system.status)}
  badgeTone={statusTone(system.status)}
  closeLabel="Close runner inspector"
  {onclose}
>
  <div class="metrics-strip">
    <div class="metric">
      <span class="metric-label">Slots</span>
      <span class="metric-val mono tabular-nums">{usedSlots} / {system.max_concurrency}</span>
    </div>
    <div class="metric metric-mid">
      <span class="metric-label">CPU</span>
      <span class="metric-val mono tabular-nums">{cpuLabel}</span>
    </div>
    <div class="metric metric-end">
      <span class="metric-label">Heartbeat</span>
      <span class="metric-val mono tabular-nums ok-text">
        {formatRelativeTime(system.last_heartbeat_at ?? system.updated_at)}
      </span>
    </div>
  </div>

  {#if lease && leaseRem}
    <div class="card lease-card">
      <div class="row-between">
        <span class="card-title">Exclusive Lease</span>
        <span class="lease-id mono">{lease.id}</span>
      </div>
      <div class="row-between">
        <span class="muted">Owner</span>
        <span class="mono owner-val truncate">{lease.holder_id}</span>
      </div>
      <div class="lease-meter">
        <div class="row-between">
          <span class="mono rem-text tabular-nums">{leaseRem.label}</span>
          <span class="mono pct-text tabular-nums">{leaseRem.percent}%</span>
        </div>
        <div class="progress-track">
          <div class="progress-fill primary" style="width: {leaseRem.percent}%"></div>
        </div>
      </div>
    </div>
  {/if}

  {#if activeAttempt}
    <button
      type="button"
      class="card-interactive attempt-card"
      onclick={() => (store.sheet = { kind: "job", id: activeAttempt.id })}
    >
      <div class="row-between">
        <div class="min-w-0">
          <span class="muted block">Active Attempt</span>
          <p class="attempt-title truncate">{activeAttempt.display_name || activeAttempt.id}</p>
          <div class="attempt-meta mono">
            <span>{activeAttempt.id}</span>
            <span>·</span>
            <span>{formatRelativeTime(activeAttempt.updated_at)}</span>
          </div>
        </div>
        <Icon name="chevron" size={20} />
      </div>
    </button>
  {/if}

  {#snippet footer()}
    <div class="btn-grid">
      <button
        type="button"
        class="action-btn btn-drain"
        disabled={store.mutating || system.status === "draining"}
        onclick={() => void store.mutateRunner(system.id, "drain")}
      >
        <Icon name="drain" size={18} />
        <span>Drain Runner</span>
      </button>

      {#if system.status === "paused" || system.status === "draining"}
        <button
          type="button"
          class="action-btn btn-secondary"
          disabled={store.mutating}
          onclick={() => void store.mutateRunner(system.id, "resume")}
        >
          <Icon name="resume" size={18} />
          <span>Resume Runner</span>
        </button>
      {:else}
        <button
          type="button"
          class="action-btn btn-secondary"
          disabled={store.mutating}
          onclick={() => void store.mutateRunner(system.id, "pause")}
        >
          <Icon name="pause" size={18} />
          <span>Pause Runner</span>
        </button>
      {/if}
    </div>

    {#if lease && canMutateLease}
      <button
        type="button"
        class="action-btn btn-primary-outline"
        disabled={store.mutating}
        onclick={() => void store.renewLease(lease.id)}
      >
        <Icon name="renew" size={18} />
        <span>Renew Lease (+15m)</span>
      </button>
      <div class="release-wrap">
        <button
          type="button"
          class="release-btn"
          disabled={store.mutating}
          onclick={() => void store.releaseLease(lease.id)}
        >
          Release Lease
        </button>
      </div>
    {/if}
  {/snippet}
</BottomSheet>

<style>
  .metrics-strip {
    background: var(--surface-low);
    border-radius: 12px;
    padding: 12px 16px;
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
  }
  .metric {
    display: flex;
    flex-direction: column;
    gap: 2px;
  }
  .metric-mid {
    padding: 0 12px;
    border-left: 1px solid rgba(191, 199, 210, 0.5);
    border-right: 1px solid rgba(191, 199, 210, 0.5);
  }
  .metric-end {
    padding-left: 12px;
  }
  .metric-label {
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .metric-val {
    font-size: 14px;
    font-weight: 600;
  }
  .ok-text {
    color: var(--secondary);
  }
  .lease-card {
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .row-between {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }
  .card-title {
    font-size: 14px;
    font-weight: 600;
  }
  .lease-id {
    font-size: 12px;
    background: var(--surface-low);
    color: var(--on-surface-variant);
    padding: 2px 8px;
    border-radius: 6px;
  }
  .muted {
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .block {
    display: block;
  }
  .owner-val {
    font-size: 12px;
    color: var(--on-surface);
  }
  .lease-meter {
    display: flex;
    flex-direction: column;
    gap: 6px;
  }
  .rem-text {
    font-size: 14px;
    font-weight: 700;
    color: var(--primary);
  }
  .pct-text {
    font-size: 11px;
    color: var(--on-surface-variant);
  }
  .min-w-0 {
    min-width: 0;
  }
  .attempt-title {
    margin: 2px 0 0;
    font-size: 14px;
    font-weight: 600;
  }
  .attempt-meta {
    margin-top: 6px;
    display: flex;
    align-items: center;
    gap: 6px;
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .btn-grid {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 12px;
  }
  .action-btn {
    min-height: 48px;
    border-radius: 10px;
    font-size: 14px;
    font-weight: 600;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    gap: 6px;
    padding: 0 12px;
    transition: transform 0.15s ease;
  }
  .action-btn:active {
    transform: scale(0.97);
  }
  .action-btn:disabled {
    opacity: 0.55;
    cursor: not-allowed;
  }
  .btn-drain {
    background: var(--tertiary-fixed);
    color: var(--on-tertiary-fixed-variant);
    border: 1px solid var(--tertiary-fixed-dim);
  }
  .btn-secondary {
    background: var(--surface-lowest);
    color: var(--on-surface);
    border: 1px solid var(--outline-variant);
  }
  .btn-primary-outline {
    width: 100%;
    background: var(--surface-lowest);
    color: var(--primary);
    border: 1px solid var(--primary);
  }
  .release-wrap {
    display: flex;
    justify-content: center;
  }
  .release-btn {
    min-height: 44px;
    padding: 0 16px;
    border: none;
    border-radius: 8px;
    background: transparent;
    color: var(--error);
    font-size: 14px;
    font-weight: 600;
  }
  .release-btn:hover {
    background: rgba(255, 218, 214, 0.4);
  }
</style>
