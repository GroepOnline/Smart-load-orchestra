<script lang="ts">
  import type { OrchestraStore } from "../lib/store.svelte";
  import { redactAndTruncateValue } from "../lib/telemetry-format";
  import type { JobRecord } from "../lib/types";

  interface Props {
    store: OrchestraStore;
    job: JobRecord;
  }

  let { store, job }: Props = $props();

  $effect(() => {
    void store.loadJobAttempts(job.id);
  });

  let serviceRefs = $derived(job.service_refs ?? []);
  let inlineServices = $derived(job.services ?? []);
  let envOutputs = $derived(Object.entries(job.resolved_outputs?.env ?? {}).sort(([a], [b]) => a.localeCompare(b)));
  let needsOutputs = $derived(
    Object.entries(job.resolved_outputs?.needs ?? {}).sort(([a], [b]) => a.localeCompare(b)),
  );
  let latestEmitted = $derived.by(() => {
    const attempts = store.attemptsByJob[job.id] ?? [];
    for (const att of attempts) {
      if (att.outputs && Object.keys(att.outputs).length > 0) {
        return {
          attemptId: att.id,
          entries: Object.entries(att.outputs).sort(([a], [b]) => a.localeCompare(b)),
        };
      }
    }
    return null;
  });
</script>

<div class="panel-stack">
  <div class="card section-card">
    <div class="section-head">
      <h3 class="section-title">Sidecar Services</h3>
      <span class="mono section-meta tabular-nums">{serviceRefs.length + inlineServices.length} attached</span>
    </div>

    {#if serviceRefs.length === 0 && inlineServices.length === 0}
      <p class="muted-copy">No sidecar service templates or inline containers attached.</p>
    {:else}
      {#if serviceRefs.length > 0}
        <div class="chip-row" aria-label="Service template references">
          {#each serviceRefs as ref (ref)}
            <span class="chip mono">{ref}</span>
          {/each}
        </div>
      {/if}

      {#if inlineServices.length > 0}
        <div class="svc-list">
          {#each inlineServices as svc (svc.name)}
            <div class="svc-item">
              <div class="svc-top">
                <span class="mono svc-name">{svc.name}</span>
                {#if svc.ports && svc.ports.length > 0}
                  <span class="mono svc-ports">ports {svc.ports.join(", ")}</span>
                {/if}
              </div>
              <div class="mono svc-img truncate">{svc.image}</div>
              {#if svc.readiness?.tcp_port}
                <div class="muted-copy">
                  Readiness TCP :{svc.readiness.tcp_port}
                  {#if svc.readiness.timeout_sec}({svc.readiness.timeout_sec}s){/if}
                </div>
              {/if}
            </div>
          {/each}
        </div>
      {/if}
    {/if}
  </div>

  <div class="card section-card">
    <div class="section-head">
      <h3 class="section-title">Resolved Upstream Outputs</h3>
      <span class="mono section-meta tabular-nums">{envOutputs.length + needsOutputs.length} bound</span>
    </div>

    {#if envOutputs.length === 0 && needsOutputs.length === 0}
      <p class="muted-copy">No upstream output bindings resolved for this job.</p>
    {:else}
      {#if envOutputs.length > 0}
        <div class="group-label">Environment Bindings</div>
        <div class="kv-list">
          {#each envOutputs as [key, val] (key)}
            {@const safe = redactAndTruncateValue(key, val)}
            <div class="kv-row">
              <span class="mono kv-key">{key}</span>
              <span class="mono kv-val" class:redacted={safe.redacted}>{safe.text}</span>
            </div>
          {/each}
        </div>
      {/if}

      {#if needsOutputs.length > 0}
        <div class="group-label">Needs References</div>
        <div class="kv-list">
          {#each needsOutputs as [key, val] (key)}
            {@const safe = redactAndTruncateValue(key, val)}
            <div class="kv-row">
              <span class="mono kv-key">{key}</span>
              <span class="mono kv-val" class:redacted={safe.redacted}>{safe.text}</span>
            </div>
          {/each}
        </div>
      {/if}
    {/if}
  </div>

  <div class="card section-card">
    <div class="section-head">
      <h3 class="section-title">Emitted Attempt Outputs</h3>
      <span class="mono section-meta">{latestEmitted ? latestEmitted.attemptId : "—"}</span>
    </div>
    {#if !latestEmitted}
      <p class="muted-copy">No attempt outputs emitted yet.</p>
    {:else}
      <div class="kv-list">
        {#each latestEmitted.entries as [key, val] (key)}
          {@const safe = redactAndTruncateValue(key, val)}
          <div class="kv-row">
            <span class="mono kv-key">{key}</span>
            <span class="mono kv-val" class:redacted={safe.redacted}>{safe.text}</span>
          </div>
        {/each}
      </div>
    {/if}
  </div>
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
  .chip-row {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
  }
  .chip {
    font-size: 11px;
    padding: 3px 8px;
    border-radius: 999px;
    background: var(--surface-low);
    border: 1px solid var(--outline-variant);
  }
  .svc-list {
    display: flex;
    flex-direction: column;
    gap: 8px;
  }
  .svc-item {
    padding: 8px 10px;
    border-radius: 8px;
    background: var(--surface-low);
    display: flex;
    flex-direction: column;
    gap: 3px;
  }
  .svc-top {
    display: flex;
    justify-content: space-between;
    gap: 8px;
  }
  .svc-name {
    font-size: 12px;
    font-weight: 600;
  }
  .svc-ports {
    font-size: 11px;
    color: var(--primary);
  }
  .svc-img {
    font-size: 11px;
    color: var(--on-surface-variant);
  }
  .group-label {
    font-size: 11px;
    font-weight: 600;
    color: var(--on-surface-variant);
    text-transform: uppercase;
    letter-spacing: 0.04em;
  }
  .kv-list {
    display: flex;
    flex-direction: column;
    gap: 6px;
  }
  .kv-row {
    display: flex;
    flex-direction: column;
    gap: 2px;
    padding: 6px 8px;
    border-radius: 6px;
    background: var(--surface-low);
  }
  .kv-key {
    font-size: 11px;
    font-weight: 600;
    color: var(--on-surface-variant);
  }
  .kv-val {
    font-size: 12px;
    word-break: break-word;
  }
  .redacted {
    color: var(--tertiary);
  }
  .muted-copy {
    margin: 0;
    font-size: 12px;
    color: var(--on-surface-variant);
  }
</style>
