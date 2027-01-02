<script lang="ts">
  import { describeApiError } from "../lib/api";
  import { capitalize, formatBytes, formatDurationMs, formatRelativeTime, statusTone } from "../lib/format";
  import type { OrchestraStore } from "../lib/store.svelte";
  import type { AttemptLogEntry, AttemptRecord, JobRecord } from "../lib/types";
  import BottomSheet from "./BottomSheet.svelte";
  import Icon from "./Icon.svelte";

  interface Props {
    store: OrchestraStore;
    job: JobRecord;
    onclose: () => void;
  }

  let { store, job, onclose }: Props = $props();

  let attempts = $state<AttemptRecord[]>([]);
  let attemptsLoading = $state(false);
  let attemptsError = $state("");

  let logs = $state<AttemptLogEntry[]>([]);
  let logsAttemptId = $state("");
  let logsNextCursor = $state<string | undefined>(undefined);
  let logsLoading = $state(false);
  let logsLoadingMore = $state(false);
  let logsError = $state("");

  let canCancel = $derived(
    job.state === "queued" ||
      job.state === "dispatching" ||
      job.state === "running" ||
      job.state === "reconciling",
  );
  let canRetry = $derived(
    job.state === "failed" || job.state === "cancelled" || job.state === "succeeded",
  );

  let serviceRefs = $derived(job.service_refs ?? []);
  let services = $derived(job.services ?? []);
  let sidecarCount = $derived(serviceRefs.length + services.length);

  let resolvedEnvEntries = $derived(Object.entries(job.resolved_outputs?.env ?? {}));
  let resolvedNeedsEntries = $derived(Object.entries(job.resolved_outputs?.needs ?? {}));
  let jobOutputEntries = $derived(Object.entries(job.outputs ?? {}));
  let totalOutputsCount = $derived(
    resolvedEnvEntries.length + resolvedNeedsEntries.length + jobOutputEntries.length,
  );

  let activeRequest = 0;

  async function loadInspector(jobId: string, fallbackAttemptId: string | null | undefined) {
    const seq = ++activeRequest;
    attempts = [];
    attemptsError = "";
    attemptsLoading = true;
    logs = [];
    logsAttemptId = "";
    logsNextCursor = undefined;
    logsError = "";
    logsLoading = false;

    let latestId = fallbackAttemptId?.trim() || "";
    try {
      const page = await store.loadJobAttempts(jobId);
      if (seq !== activeRequest) return;
      attempts = page.items;
      if (page.items.length > 0) {
        latestId = page.items[page.items.length - 1].id;
      }
    } catch (err) {
      if (seq !== activeRequest) return;
      attemptsError = describeApiError(err);
    } finally {
      if (seq === activeRequest) attemptsLoading = false;
    }

    if (!latestId) return;
    logsAttemptId = latestId;
    logsLoading = true;
    try {
      const logPage = await store.loadAttemptLogs(latestId);
      if (seq !== activeRequest) return;
      logs = logPage.items;
      logsNextCursor = logPage.next_cursor;
    } catch (err) {
      if (seq !== activeRequest) return;
      logsError = describeApiError(err);
    } finally {
      if (seq === activeRequest) logsLoading = false;
    }
  }

  async function loadMoreLogs() {
    if (!logsAttemptId || !logsNextCursor || logsLoadingMore) return;
    const seq = activeRequest;
    logsLoadingMore = true;
    logsError = "";
    try {
      const next = await store.loadAttemptLogs(logsAttemptId, logsNextCursor);
      if (seq !== activeRequest) return;
      logs = [...logs, ...next.items];
      logsNextCursor = next.next_cursor;
    } catch (err) {
      if (seq !== activeRequest) return;
      logsError = describeApiError(err);
    } finally {
      if (seq === activeRequest) logsLoadingMore = false;
    }
  }

  $effect(() => {
    const id = job.id;
    const latest = job.latest_attempt_id;
    void loadInspector(id, latest);
    return () => {
      activeRequest++;
    };
  });
</script>

<BottomSheet
  title={job.display_name || job.id}
  subtitle={`${job.id} · rev ${job.revision}`}
  badgeLabel={capitalize(job.state)}
  badgeTone={statusTone(job.state)}
  closeLabel="Close job inspector"
  {onclose}
>
  <div class="card detail-grid">
    <div class="kv">
      <span class="k">Pool</span>
      <span class="v mono truncate">{job.pool_id}</span>
    </div>
    <div class="kv">
      <span class="k">Profile</span>
      <span class="v mono truncate">{job.profile_id}</span>
    </div>
    <div class="kv">
      <span class="k">Priority</span>
      <span class="v mono tabular-nums">{job.priority}</span>
    </div>
    <div class="kv">
      <span class="k">Updated</span>
      <span class="v mono">{formatRelativeTime(job.updated_at)}</span>
    </div>
  </div>

  <details class="card section" open={sidecarCount > 0}>
    <summary class="section-summary">
      <span>Sidecars</span>
      <span class="badge badge-muted tabular-nums">{sidecarCount}</span>
    </summary>
    <div class="section-body">
      {#if sidecarCount === 0}
        <p class="empty-note">No sidecars attached to this job.</p>
      {:else}
        {#if serviceRefs.length > 0}
          <div class="sub-label">Profile service refs</div>
          <div class="pill-list">
            {#each serviceRefs as ref (ref)}
              <span class="badge badge-ok mono">{ref}</span>
            {/each}
          </div>
        {/if}
        {#if services.length > 0}
          <div class="sub-label">Inline sidecar containers</div>
          {#each services as svc (svc.name)}
            <div class="sub-card">
              <div class="kv">
                <span class="v mono">{svc.name}</span>
                {#if svc.ports && svc.ports.length > 0}
                  <span class="k mono">ports {svc.ports.join(", ")}</span>
                {/if}
              </div>
              <div class="sub-meta mono truncate" title={svc.image}>{svc.image}</div>
              {#if svc.resources}
                <div class="sub-meta mono tabular-nums">
                  {svc.resources.cpu_millis ?? 0}m CPU · {formatBytes(svc.resources.memory_bytes)}
                </div>
              {/if}
            </div>
          {/each}
        {/if}
      {/if}
    </div>
  </details>

  <details class="card section" open={totalOutputsCount > 0}>
    <summary class="section-summary">
      <span>Resolved Outputs</span>
      <span class="badge badge-muted tabular-nums">{totalOutputsCount}</span>
    </summary>
    <div class="section-body">
      {#if totalOutputsCount === 0}
        <p class="empty-note">No resolved or declared outputs on this job.</p>
      {:else}
        {#if resolvedEnvEntries.length > 0}
          <div class="sub-label">Resolved env bindings</div>
          {#each resolvedEnvEntries as [k, v] (k)}
            <div class="kv">
              <span class="k mono">{k}</span>
              <span class="v mono truncate" title={v}>{v}</span>
            </div>
          {/each}
        {/if}
        {#if resolvedNeedsEntries.length > 0}
          <div class="sub-label">Resolved needs outputs</div>
          {#each resolvedNeedsEntries as [k, v] (k)}
            <div class="kv">
              <span class="k mono">{k}</span>
              <span class="v mono truncate" title={v}>{v}</span>
            </div>
          {/each}
        {/if}
        {#if jobOutputEntries.length > 0}
          <div class="sub-label">Job outputs</div>
          {#each jobOutputEntries as [k, v] (k)}
            <div class="kv">
              <span class="k mono">{k}</span>
              <span class="v mono truncate" title={v}>{v}</span>
            </div>
          {/each}
        {/if}
      {/if}
    </div>
  </details>

  <details class="card section" open>
    <summary class="section-summary">
      <span>Attempts &amp; Cache Telemetry</span>
      <span class="badge badge-muted tabular-nums">{attempts.length}</span>
    </summary>
    <div class="section-body">
      {#if attemptsLoading}
        <p class="empty-note" role="status">Loading attempts…</p>
      {:else if attemptsError}
        <div class="error-box" role="alert">
          <span>{attemptsError}</span>
          <button type="button" class="mini-btn" onclick={() => void loadInspector(job.id, job.latest_attempt_id)}>
            Retry
          </button>
        </div>
      {:else if attempts.length === 0}
        <p class="empty-note">No attempts recorded yet.</p>
      {:else}
        {#each attempts as att (att.id)}
          <div class="sub-card">
            <div class="kv">
              <span class="v mono truncate">{att.id}</span>
              <span class="badge badge-{statusTone(att.state)}">{capitalize(att.state)}</span>
            </div>
            <div class="sub-meta mono">
              {att.system_id || "unassigned"} · {att.outcome_class || "in-flight"} · {formatDurationMs(att.measured_duration_ms)}
            </div>
            {#if att.cache_telemetry}
              <div class="telemetry-grid mono tabular-nums">
                <div><span class="k">Local</span> {att.cache_telemetry.hits}h / {att.cache_telemetry.misses}m</div>
                <div><span class="k">Remote</span> {att.cache_telemetry.remote_hits}h / {att.cache_telemetry.remote_misses}m</div>
                <div><span class="k">DL/UL</span> {formatBytes(att.cache_telemetry.remote_download_bytes)} / {formatBytes(att.cache_telemetry.remote_upload_bytes)}</div>
                <div><span class="k">Latency</span> {att.cache_telemetry.remote_latency_ms}ms</div>
              </div>
            {/if}
            {#if att.outputs && Object.keys(att.outputs).length > 0}
              <div class="sub-label">Attempt outputs</div>
              {#each Object.entries(att.outputs) as [ok, ov] (ok)}
                <div class="kv">
                  <span class="k mono">{ok}</span>
                  <span class="v mono truncate" title={ov}>{ov}</span>
                </div>
              {/each}
            {/if}
          </div>
        {/each}
      {/if}
    </div>
  </details>

  <details class="card section" open>
    <summary class="section-summary">
      <span>Latest Attempt Logs</span>
      {#if logsAttemptId}
        <span class="badge badge-muted mono truncate">{logsAttemptId}</span>
      {/if}
    </summary>
    <div class="section-body">
      {#if attemptsLoading || logsLoading}
        <p class="empty-note" role="status">Loading logs…</p>
      {:else if logsError}
        <div class="error-box" role="alert">
          <span>{logsError}</span>
          <button type="button" class="mini-btn" onclick={() => void loadInspector(job.id, job.latest_attempt_id)}>
            Retry
          </button>
        </div>
      {:else if !logsAttemptId}
        <p class="empty-note">No attempt logs available yet.</p>
      {:else if logs.length === 0}
        <p class="empty-note">Attempt {logsAttemptId} has no log lines yet.</p>
      {:else}
        <div class="log-box mono" role="log" aria-label="Latest attempt logs">
          {#each logs as entry (entry.offset)}
            <div class="log-line">
              <span class="log-offset tabular-nums">{entry.offset}</span>
              <span class="log-msg">{entry.message}</span>
            </div>
          {/each}
        </div>
        {#if logsNextCursor}
          <button type="button" class="mini-btn" disabled={logsLoadingMore} onclick={() => void loadMoreLogs()}>
            {logsLoadingMore ? "Loading…" : "Load more logs"}
          </button>
        {/if}
      {/if}
    </div>
  </details>

  {#snippet footer()}
    <div class="btn-grid">
      <button
        type="button"
        class="action-btn btn-cancel"
        disabled={store.mutating || !canCancel}
        onclick={() => void store.mutateJob(job.id, "cancel")}
      >
        <Icon name="cancel" size={18} />
        <span>Cancel Job</span>
      </button>
      <button
        type="button"
        class="action-btn btn-retry"
        disabled={store.mutating || !canRetry}
        onclick={() => void store.mutateJob(job.id, "retry")}
      >
        <Icon name="retry" size={18} />
        <span>Retry Job</span>
      </button>
    </div>
  {/snippet}
</BottomSheet>

<style>
  .detail-grid,
  .section-body {
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .section {
    padding: 12px 14px;
  }
  .section-summary {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    font-size: 13px;
    font-weight: 600;
    cursor: pointer;
    list-style: none;
  }
  .section-summary::-webkit-details-marker {
    display: none;
  }
  .section[open] .section-body {
    margin-top: 10px;
    padding-top: 10px;
    border-top: 1px solid rgba(191, 199, 210, 0.35);
  }
  .kv {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 12px;
    font-size: 13px;
  }
  .k {
    color: var(--on-surface-variant);
    flex-shrink: 0;
  }
  .v {
    color: var(--on-surface);
    font-weight: 500;
  }
  .sub-label {
    font-size: 11px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: var(--on-surface-variant);
  }
  .pill-list {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
  }
  .sub-card {
    background: var(--surface-low);
    border-radius: 10px;
    padding: 10px 12px;
    display: flex;
    flex-direction: column;
    gap: 6px;
  }
  .sub-meta {
    font-size: 11px;
    color: var(--on-surface-variant);
  }
  .telemetry-grid {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 6px 10px;
    font-size: 11px;
    padding-top: 4px;
  }
  .empty-note {
    margin: 0;
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .error-box {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    padding: 8px 10px;
    border-radius: 8px;
    background: var(--error-container);
    color: var(--error);
    font-size: 12px;
  }
  .mini-btn {
    padding: 6px 10px;
    border-radius: 8px;
    border: 1px solid var(--outline-variant);
    background: var(--surface-lowest);
    color: var(--on-surface);
    font-size: 12px;
    font-weight: 600;
    align-self: flex-start;
  }
  .log-box {
    background: #111827;
    color: #e5e7eb;
    border-radius: 10px;
    padding: 10px;
    max-height: 180px;
    overflow: auto;
    font-size: 11px;
    line-height: 16px;
    display: flex;
    flex-direction: column;
    gap: 3px;
  }
  .log-line {
    display: flex;
    gap: 8px;
    white-space: pre-wrap;
    word-break: break-word;
  }
  .log-offset {
    color: #9ca3af;
    flex-shrink: 0;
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
  }
  .action-btn:disabled {
    opacity: 0.45;
    cursor: not-allowed;
  }
  .btn-cancel {
    background: var(--error-container);
    color: var(--error);
    border: 1px solid rgba(186, 26, 26, 0.3);
  }
  .btn-retry {
    background: var(--surface-lowest);
    color: var(--primary);
    border: 1px solid var(--primary);
  }
</style>
