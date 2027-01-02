<script lang="ts">
  import type { OnboardingStatus } from "../lib/types";

  interface Props {
    status: OnboardingStatus;
  }

  let { status }: Props = $props();

  let hints = $derived(Array.isArray(status.readiness_hints) ? status.readiness_hints : []);
</script>

<section class="card onboarding-card" aria-label="Cluster Onboarding" data-testid="onboarding-card">
  <div class="onboarding-head">
    <div class="title-row">
      <h2 class="onboarding-title">First-Run Setup</h2>
      <span class="badge onboarding-badge {status.bootstrapped ? 'badge-ok' : 'badge-warn'}">
        {status.bootstrapped ? "Bootstrapped" : "Not bootstrapped"}
      </span>
    </div>
    <p class="onboarding-subtitle">Complete these steps to start dispatching workloads on this cluster.</p>
  </div>

  <div class="onboarding-metrics">
    <div class="metric-tile">
      <span class="metric-label">Runners Online</span>
      <span class="metric-value mono tabular-nums">
        {status.online_system_count}
        <span class="metric-sub">/ {status.system_count}</span>
      </span>
    </div>
    <div class="metric-tile">
      <span class="metric-label">CI Sources</span>
      <span class="metric-value mono tabular-nums">{status.source_count}</span>
    </div>
    <div class="metric-tile">
      <span class="metric-label">Dispatch Mode</span>
      <span class="metric-value mono">{status.dispatch_mode}</span>
    </div>
    <div class="metric-tile">
      <span class="metric-label">Config Revision</span>
      <span class="metric-value mono tabular-nums">rev-{status.config_revision}</span>
    </div>
  </div>

  {#if hints.length > 0}
    <div class="hints-block">
      <h3 class="hints-title">Next steps</h3>
      <ul class="hint-list">
        {#each hints as hint (hint)}
          <li class="hint-item">{hint}</li>
        {/each}
      </ul>
    </div>
  {/if}
</section>

<style>
  .onboarding-card {
    display: flex;
    flex-direction: column;
    gap: 12px;
    border-color: rgba(0, 97, 148, 0.35);
    background: var(--surface-lowest);
  }
  .onboarding-head {
    display: flex;
    flex-direction: column;
    gap: 4px;
  }
  .title-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    flex-wrap: wrap;
  }
  .onboarding-badge {
    flex-shrink: 0;
    white-space: nowrap;
  }
  .onboarding-title {
    margin: 0;
    font-size: 15px;
    line-height: 20px;
    font-weight: 700;
    color: var(--on-surface);
  }
  .onboarding-subtitle {
    margin: 0;
    font-size: 12px;
    line-height: 17px;
    color: var(--on-surface-variant);
  }
  .onboarding-metrics {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 10px;
  }
  .metric-tile {
    display: flex;
    flex-direction: column;
    gap: 2px;
    padding: 8px 10px;
    border-radius: 8px;
    background: var(--surface-low);
  }
  .metric-label {
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .metric-value {
    font-size: 15px;
    font-weight: 600;
    color: var(--on-surface);
  }
  .metric-sub {
    font-family: var(--font-sans);
    font-size: 12px;
    font-weight: 400;
    color: var(--on-surface-variant);
  }
  .hints-block {
    padding-top: 10px;
    border-top: 1px solid rgba(191, 199, 210, 0.45);
  }
  .hints-title {
    margin: 0 0 6px;
    font-size: 12px;
    font-weight: 600;
    color: var(--on-surface);
  }
  .hint-list {
    margin: 0;
    padding-left: 18px;
    display: flex;
    flex-direction: column;
    gap: 6px;
  }
  .hint-item {
    font-size: 12px;
    line-height: 17px;
    color: var(--on-surface-variant);
    overflow-wrap: break-word;
  }
</style>
