<script lang="ts">
  import { capitalize, formatRelativeTime, statusTone } from "../lib/format";
  import type { OrchestraStore } from "../lib/store.svelte";
  import {
    computeAttemptHitRate,
    formatDurationMs,
    formatHitRate,
    truncateLogLines,
  } from "../lib/telemetry-format";
  import type { AttemptRecord } from "../lib/types";
  import AttemptEvidenceCard from "./AttemptEvidenceCard.svelte";

  interface Props {
    store: OrchestraStore;
    jobId: string;
  }

  let { store, jobId }: Props = $props();

  let expandedAttemptId = $state<string | null>(null);

  let attempts = $derived<AttemptRecord[]>(store.attemptsByJob[jobId] ?? []);
  let loading = $derived(Boolean(store.attemptsLoading[jobId]));
  let error = $derived(store.attemptsError[jobId] ?? "");

  $effect(() => {
    void store.loadJobAttempts(jobId);
  });

  function toggleAttempt(attId: string) {
    if (expandedAttemptId === attId) {
      expandedAttemptId = null;
      return;
    }
    expandedAttemptId = attId;
    void store.loadAttemptLogs(attId);
  }
</script>

<div class="panel-stack">
  <div class="panel-head">
    <span class="panel-meta mono tabular-nums">{attempts.length} attempt{attempts.length === 1 ? "" : "s"}</span>
    <button
      type="button"
      class="refresh-btn"
      disabled={loading}
      onclick={() => void store.loadJobAttempts(jobId, true)}
    >
      {loading ? "Loading…" : "Refresh"}
    </button>
  </div>

  {#if error}
    <p class="err-copy">{error}</p>
  {:else if loading && attempts.length === 0}
    <p class="muted-copy">Loading attempts…</p>
  {:else if attempts.length === 0}
    <p class="muted-copy">No execution attempts recorded for this job yet.</p>
  {:else}
    {#each attempts as att (att.id)}
      {@const hitRate = computeAttemptHitRate(att.cache_telemetry ?? undefined)}
      {@const isExpanded = expandedAttemptId === att.id}
      {@const rawLogs = store.logsByAttempt[att.id] ?? []}
      {@const logsBusy = Boolean(store.logsLoading[att.id])}
      {@const logsErr = store.logsError[att.id] ?? ""}
      {@const logView = truncateLogLines(rawLogs)}
      <div class="card att-card">
        <button
          type="button"
          class="att-header"
          aria-expanded={isExpanded}
          onclick={() => toggleAttempt(att.id)}
        >
          <div class="min-w-0">
            <div class="mono att-id truncate">{att.id}</div>
            <div class="att-meta truncate">
              {att.system_id} · {formatDurationMs(att.measured_duration_ms ?? undefined)}
              {#if hitRate !== undefined}
                · cache {formatHitRate(hitRate)}
              {/if}
            </div>
          </div>
          <span class={`pill pill-${statusTone(att.state)}`}>{capitalize(att.state)}</span>
        </button>

        <div class="att-foot">
          <span class="muted-copy">
            {att.updated_at ? formatRelativeTime(att.updated_at) : "—"}
            {#if att.summary}
              · summary
            {/if}
            {#if att.annotations && att.annotations.length > 0}
              · {att.annotations.length} annotation{att.annotations.length === 1 ? "" : "s"}
            {/if}
          </span>
          <span class="log-cue">{isExpanded ? "Hide details" : "View details"}</span>
        </div>

        {#if isExpanded}
          {#if att.summary || (att.annotations && att.annotations.length > 0)}
            <AttemptEvidenceCard summary={att.summary} annotations={att.annotations} />
          {/if}
          <div class="log-box">
            <div class="log-bar">
              <span class="mono log-count tabular-nums">{rawLogs.length} lines</span>
              <button
                type="button"
                class="refresh-btn"
                disabled={logsBusy}
                onclick={() => void store.loadAttemptLogs(att.id, true)}
              >
                {logsBusy ? "Loading…" : "Reload logs"}
              </button>
            </div>
            {#if logsErr}
              <p class="err-copy">{logsErr}</p>
            {:else if logsBusy && rawLogs.length === 0}
              <p class="muted-copy">Fetching attempt logs…</p>
            {:else if logView.lines.length === 0}
              <p class="muted-copy">No log lines recorded for this attempt.</p>
            {:else}
              {#if logView.omittedCount > 0}
                <div class="log-notice">
                  Showing latest {logView.lines.length} lines ({logView.omittedCount} earlier omitted).
                </div>
              {/if}
              <pre class="log-pre mono">{#each logView.lines as line (line.offset)}<span class="log-line"><span class="log-off tabular-nums">{line.offset}</span> {line.message}</span>
{/each}</pre>
            {/if}
          </div>
        {/if}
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
  .panel-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
  }
  .panel-meta {
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .refresh-btn {
    min-height: 32px;
    padding: 4px 10px;
    border-radius: 8px;
    border: 1px solid var(--outline-variant);
    background: var(--surface-lowest);
    color: var(--primary);
    font-size: 12px;
    font-weight: 600;
  }
  .att-card {
    display: flex;
    flex-direction: column;
    gap: 8px;
  }
  .att-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    width: 100%;
    text-align: left;
    background: transparent;
    border: none;
    padding: 0;
    color: inherit;
  }
  .min-w-0 {
    min-width: 0;
  }
  .att-id {
    font-size: 12px;
    font-weight: 600;
  }
  .att-meta {
    font-size: 12px;
    color: var(--on-surface-variant);
    margin-top: 2px;
  }
  .att-foot {
    display: flex;
    align-items: center;
    justify-content: space-between;
    font-size: 11px;
  }
  .log-cue {
    color: var(--primary);
    font-weight: 600;
  }
  .log-box {
    border-top: 1px solid rgba(191, 199, 210, 0.45);
    padding-top: 8px;
    display: flex;
    flex-direction: column;
    gap: 6px;
  }
  .log-bar {
    display: flex;
    align-items: center;
    justify-content: space-between;
  }
  .log-count {
    font-size: 11px;
    color: var(--on-surface-variant);
  }
  .log-notice {
    font-size: 11px;
    color: var(--on-surface-variant);
  }
  .log-pre {
    margin: 0;
    padding: 8px;
    border-radius: 8px;
    background: var(--surface-low);
    font-size: 11px;
    line-height: 1.45;
    max-height: 220px;
    overflow: auto;
    white-space: pre-wrap;
    word-break: break-word;
  }
  .log-off {
    color: var(--on-surface-variant);
    user-select: none;
  }
  .muted-copy {
    margin: 0;
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .err-copy {
    margin: 0;
    font-size: 12px;
    color: var(--error);
  }
</style>
