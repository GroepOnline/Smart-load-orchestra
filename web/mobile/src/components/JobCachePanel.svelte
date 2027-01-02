<script lang="ts">
  import type { OrchestraStore } from "../lib/store.svelte";
  import {
    computeAttemptHitRate,
    formatBytes,
    formatDurationMs,
    formatHitRate,
  } from "../lib/telemetry-format";
  import type { AttemptRecord } from "../lib/types";

  interface Props {
    store: OrchestraStore;
    jobId: string;
  }

  let { store, jobId }: Props = $props();

  $effect(() => {
    void store.loadJobAttempts(jobId);
  });

  let attempts = $derived<AttemptRecord[]>(store.attemptsByJob[jobId] ?? []);
  let loading = $derived(Boolean(store.attemptsLoading[jobId]));
  let withCache = $derived(attempts.filter((a) => Boolean(a.cache_telemetry)));

  let aggregate = $derived.by(() => {
    let hits = 0;
    let misses = 0;
    let remoteHits = 0;
    let remoteMisses = 0;
    let dlBytes = 0;
    let ulBytes = 0;
    let maxLatencyMs = 0;
    for (const att of withCache) {
      const ct = att.cache_telemetry;
      if (!ct) continue;
      hits += ct.hits ?? 0;
      misses += ct.misses ?? 0;
      remoteHits += ct.remote_hits ?? 0;
      remoteMisses += ct.remote_misses ?? 0;
      dlBytes += ct.remote_download_bytes ?? 0;
      ulBytes += ct.remote_upload_bytes ?? 0;
      if ((ct.remote_latency_ms ?? 0) > maxLatencyMs) {
        maxLatencyMs = ct.remote_latency_ms ?? 0;
      }
    }
    const denom = hits + misses + remoteHits + remoteMisses;
    return {
      hits,
      misses,
      remoteHits,
      remoteMisses,
      dlBytes,
      ulBytes,
      maxLatencyMs,
      hitRate: denom > 0 ? (hits + remoteHits) / denom : undefined,
    };
  });
</script>

<div class="panel-stack">
  {#if loading && attempts.length === 0}
    <p class="muted-copy">Loading cache telemetry…</p>
  {:else if withCache.length === 0}
    <div class="card">
      <p class="muted-copy">No cache telemetry reported by attempts for this job yet.</p>
    </div>
  {:else}
    <div class="card section-card">
      <div class="section-head">
        <h3 class="section-title">Job Cache Summary</h3>
        <span class="mono section-meta tabular-nums">{withCache.length} attempt{withCache.length === 1 ? "" : "s"}</span>
      </div>
      <div class="metric-grid">
        <div class="metric">
          <span class="metric-label">Hit Rate</span>
          <span class="mono tabular-nums metric-val ok-text">{formatHitRate(aggregate.hitRate)}</span>
        </div>
        <div class="metric">
          <span class="metric-label">Peak Remote Latency</span>
          <span class="mono tabular-nums metric-val">{formatDurationMs(aggregate.maxLatencyMs)}</span>
        </div>
        <div class="metric">
          <span class="metric-label">Local Hits / Misses</span>
          <span class="mono tabular-nums metric-val">{aggregate.hits} / {aggregate.misses}</span>
        </div>
        <div class="metric">
          <span class="metric-label">Remote Hits / Misses</span>
          <span class="mono tabular-nums metric-val">{aggregate.remoteHits} / {aggregate.remoteMisses}</span>
        </div>
        <div class="metric">
          <span class="metric-label">Remote Download</span>
          <span class="mono tabular-nums metric-val">{formatBytes(aggregate.dlBytes)}</span>
        </div>
        <div class="metric">
          <span class="metric-label">Remote Upload</span>
          <span class="mono tabular-nums metric-val">{formatBytes(aggregate.ulBytes)}</span>
        </div>
      </div>
    </div>

    {#each withCache as att (att.id)}
      {@const ct = att.cache_telemetry ?? undefined}
      {@const rate = computeAttemptHitRate(ct)}
      <div class="card section-card">
        <div class="section-head">
          <span class="mono att-id truncate">{att.id}</span>
          <span class="mono rate-val tabular-nums">{formatHitRate(rate)}</span>
        </div>
        <div class="muted-copy mono tabular-nums">
          DL {formatBytes(ct?.remote_download_bytes)} · UL {formatBytes(ct?.remote_upload_bytes)} · lat {formatDurationMs(ct?.remote_latency_ms)}
        </div>
      </div>
    {/each}
  {/if}
</div>

<style>
  .panel-stack {
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .section-card {
    display: flex;
    flex-direction: column;
    gap: 8px;
  }
  .section-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }
  .section-title {
    margin: 0;
    font-size: 13px;
    font-weight: 600;
  }
  .section-meta {
    font-size: 11px;
    color: var(--on-surface-variant);
  }
  .metric-grid {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 8px;
  }
  .metric {
    display: flex;
    flex-direction: column;
    gap: 2px;
    padding: 8px 10px;
    border-radius: 8px;
    background: var(--surface-low);
  }
  .metric-label {
    font-size: 11px;
    color: var(--on-surface-variant);
  }
  .metric-val {
    font-size: 14px;
    font-weight: 600;
  }
  .ok-text {
    color: var(--secondary);
  }
  .att-id {
    font-size: 12px;
    font-weight: 600;
  }
  .rate-val {
    font-size: 12px;
    font-weight: 600;
    color: var(--secondary);
  }
  .muted-copy {
    margin: 0;
    font-size: 12px;
    color: var(--on-surface-variant);
  }
</style>
