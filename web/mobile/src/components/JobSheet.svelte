<script lang="ts">
  import { describeApiError } from "../lib/api";
  import { capitalize, formatBytes, formatDurationMs, formatRelativeTime, statusTone } from "../lib/format";
  import type { OrchestraStore } from "../lib/store.svelte";
  import type {
    AttemptRecord,
    JobDiagnostics,
    JobDiagnosticsCacheTelemetry,
    JobInspectorTab,
    JobRecord,
  } from "../lib/types";
  import AttemptEvidenceCard from "./AttemptEvidenceCard.svelte";
  import BottomSheet from "./BottomSheet.svelte";
  import Icon from "./Icon.svelte";
  import JobAttemptsPanel from "./JobAttemptsPanel.svelte";
  import JobCachePanel from "./JobCachePanel.svelte";
  import JobSidecarsPanel from "./JobSidecarsPanel.svelte";

  interface Props {
    store: OrchestraStore;
    job: JobRecord;
    onclose: () => void;
  }

  let { store, job, onclose }: Props = $props();

  const TABS: { id: JobInspectorTab; label: string }[] = [
    { id: "summary", label: "Summary" },
    { id: "attempts", label: "Attempts & Logs" },
    { id: "sidecars", label: "Sidecars & Outputs" },
    { id: "cache", label: "Cache" },
  ];

  let activeTab = $state<JobInspectorTab>("summary");
  let diagnostics = $state<JobDiagnostics | null>(null);
  let loadingDiag = $state(false);
  let diagError = $state("");
  let reloadTick = $state(0);

  let canCancel = $derived(
    job.state === "queued" ||
      job.state === "dispatching" ||
      job.state === "running" ||
      job.state === "reconciling",
  );
  let canRetry = $derived(
    job.state === "failed" || job.state === "cancelled" || job.state === "succeeded",
  );
  let sidecarCount = $derived(
    (diagnostics?.service_refs?.length ?? job.service_refs?.length ?? 0) +
      (diagnostics?.services?.length ?? job.services?.length ?? 0),
  );
  let attempts = $derived<AttemptRecord[]>(store.attemptsByJob[job.id] ?? []);
  let latestAttempt = $derived<AttemptRecord | undefined>(
    attempts.length > 0 ? attempts[attempts.length - 1] : undefined,
  );

  $effect(() => {
    void store.loadJobAttempts(job.id);
  });

  $effect(() => {
    const targetJobId = job.id;
    void reloadTick;
    let cancelled = false;
    loadingDiag = true;
    diagError = "";
    diagnostics = null;
    store
      .getJobDiagnostics(targetJobId, 100)
      .then((res) => {
        if (!cancelled) diagnostics = res;
      })
      .catch((err) => {
        if (!cancelled) diagError = describeApiError(err);
      })
      .finally(() => {
        if (!cancelled) loadingDiag = false;
      });
    return () => {
      cancelled = true;
    };
  });

  function formatCacheRatio(ct?: JobDiagnosticsCacheTelemetry): string {
    if (!ct) return "No cache telemetry";
    const hits = ct.hits ?? 0;
    const misses = ct.misses ?? 0;
    const total = hits + misses;
    const pct = total > 0 ? Math.round((hits * 100) / total) : 0;
    const rHits = ct.remote_hits ?? 0;
    const rTotal = rHits + (ct.remote_misses ?? 0);
    return `${pct}% hit (${hits}/${total} local · ${rHits}/${rTotal} remote)`;
  }

  function shortImage(image: string): string {
    const [name, digest] = image.split("@");
    return digest ? `${name}@${digest.slice(0, 19)}…` : image;
  }

  let outputEntries = $derived.by(() => {
    const items: Array<{ scope: string; key: string; value: string }> = [];
    if (diagnostics?.resolved_outputs?.env) {
      for (const [key, value] of Object.entries(diagnostics.resolved_outputs.env)) {
        items.push({ scope: "env", key, value });
      }
    }
    if (diagnostics?.resolved_outputs?.needs) {
      for (const [key, value] of Object.entries(diagnostics.resolved_outputs.needs)) {
        items.push({ scope: "needs", key, value });
      }
    }
    if (diagnostics?.outputs) {
      for (const [key, value] of Object.entries(diagnostics.outputs)) {
        items.push({ scope: "out", key, value });
      }
    }
    return items;
  });

  let depBindings = $derived.by(() =>
    (diagnostics?.depends_on ?? []).flatMap((dep) =>
      (dep.output_inputs ?? []).map((input) => ({
        jobId: dep.job_id,
        key: input.key,
        target: input.env ? `env:${input.env}` : input.needs_job_id ? `needs:${input.needs_job_id}` : "default",
        required: Boolean(input.required),
      })),
    ),
  );
</script>

<BottomSheet
  title={job.display_name || job.id}
  subtitle={`${job.id} · rev ${job.revision}`}
  badgeLabel={capitalize(job.state)}
  badgeTone={statusTone(job.state)}
  closeLabel="Close job inspector"
  {onclose}
>
  <div class="tab-bar" role="tablist" aria-label="Job inspector sections">
    {#each TABS as tab (tab.id)}
      <button
        type="button"
        role="tab"
        id={`job-tab-${tab.id}`}
        aria-selected={activeTab === tab.id}
        aria-controls={`job-panel-${tab.id}`}
        class="tab-pill"
        class:tab-active={activeTab === tab.id}
        onclick={() => (activeTab = tab.id)}
      >
        {tab.label}
      </button>
    {/each}
  </div>

  {#if activeTab === "summary"}
    <div id="job-panel-summary" role="tabpanel" aria-labelledby="job-tab-summary" class="summary-stack">
      <div class="card detail-grid">
        <div class="kv">
          <span class="k">Pool</span>
          <span class="v mono truncate">{diagnostics?.pool_id || job.pool_id}</span>
        </div>
        <div class="kv">
          <span class="k">Profile</span>
          <span class="v mono truncate">{diagnostics?.profile_id || job.profile_id}</span>
        </div>
        {#if diagnostics?.cache_store_id}
          <div class="kv">
            <span class="k">Cache Store</span>
            <span class="v mono truncate">{diagnostics.cache_store_id}</span>
          </div>
        {/if}
        <div class="kv">
          <span class="k">Priority</span>
          <span class="v mono tabular-nums">{job.priority}</span>
        </div>
        {#if job.system_id}
          <div class="kv">
            <span class="k">Runner</span>
            <span class="v mono truncate">{job.system_id}</span>
          </div>
        {/if}
        {#if job.handoff_mode}
          <div class="kv">
            <span class="k">Handoff</span>
            <span class="v mono">{job.handoff_mode}</span>
          </div>
        {/if}
        <div class="kv">
          <span class="k">Sidecars</span>
          <span class="v mono tabular-nums">{sidecarCount}</span>
        </div>
        {#if job.attempt_count !== undefined}
          <div class="kv">
            <span class="k">Attempts</span>
            <span class="v mono tabular-nums">{job.attempt_count}</span>
          </div>
        {/if}
        <div class="kv">
          <span class="k">Updated</span>
          <span class="v mono">{formatRelativeTime(job.updated_at)}</span>
        </div>
      </div>
      {#if latestAttempt && (latestAttempt.summary || (latestAttempt.annotations && latestAttempt.annotations.length > 0))}
        <AttemptEvidenceCard summary={latestAttempt.summary} annotations={latestAttempt.annotations} />
      {/if}

      {#if loadingDiag}
        <div class="card status-box" role="status" aria-live="polite">Loading execution diagnostics…</div>
      {:else if diagError}
        <div class="card error-box" role="alert">
          <p class="error-text">{diagError}</p>
          <button type="button" class="retry-diag-btn" onclick={() => (reloadTick += 1)}>
            Retry diagnostics
          </button>
        </div>
      {:else if diagnostics}
        {#if (diagnostics.services?.length ?? 0) > 0 || (diagnostics.service_refs?.length ?? 0) > 0}
          <section class="card section-card" aria-label="Sidecars">
            <h3 class="section-title">Sidecars</h3>
            {#if diagnostics.service_refs?.length}
              <div class="chip-row">
                {#each diagnostics.service_refs as ref (ref)}
                  <span class="chip mono">{ref}</span>
                {/each}
              </div>
            {/if}
            {#each diagnostics.services ?? [] as svc (svc.name)}
              <div class="item-row">
                <div class="item-head">
                  <span class="item-name mono">{svc.name}</span>
                  {#if svc.ports?.length}
                    <span class="item-meta mono">ports {svc.ports.join(", ")}</span>
                  {/if}
                </div>
                <p class="item-sub mono truncate" title={svc.image}>{shortImage(svc.image)}</p>
                {#if svc.resources}
                  <p class="item-sub mono tabular-nums">
                    {svc.resources.cpu_millis ?? 0}m CPU · {formatBytes(svc.resources.memory_bytes)}
                  </p>
                {/if}
              </div>
            {/each}
          </section>
        {/if}

        {#if depBindings.length > 0 || outputEntries.length > 0}
          <section class="card section-card" aria-label="DAG Outputs">
            <div class="section-head">
              <h3 class="section-title">DAG Outputs</h3>
              {#if diagnostics.outputs_truncated}
                <span class="pill-warn">Truncated</span>
              {/if}
            </div>
            {#each depBindings as b}
              <div class="kv-col">
                <span class="k mono">{b.jobId}.{b.key} → {b.target}{b.required ? " *" : ""}</span>
              </div>
            {/each}
            {#each outputEntries as entry}
              <div class="kv">
                <span class="k mono">{entry.scope}:{entry.key}</span>
                <span class="v mono truncate" title={entry.value}>{entry.value}</span>
              </div>
            {/each}
          </section>
        {/if}

        <section class="card section-card" aria-label="Attempts and Cache Telemetry">
          <h3 class="section-title">Attempts &amp; Cache Telemetry ({diagnostics.attempts.length})</h3>
          {#if diagnostics.attempts.length === 0}
            <p class="muted">No execution attempts recorded yet.</p>
          {:else}
            {#each diagnostics.attempts as att (att.id)}
              <div class="item-row">
                <div class="item-head">
                  <span class="item-name mono truncate">{att.id}</span>
                  <span class="badge badge-{statusTone(att.state)}">{capitalize(att.state)}</span>
                </div>
                <p class="item-sub mono">
                  {att.system_id || "unassigned"}{att.outcome_class ? ` · ${att.outcome_class}` : ""}{att.measured_duration_ms != null ? ` · ${formatDurationMs(att.measured_duration_ms)}` : ""}
                </p>
                <p class="item-sub">{formatCacheRatio(att.cache_telemetry)}</p>
                {#if att.cache_telemetry && ((att.cache_telemetry.remote_download_bytes ?? 0) > 0 || (att.cache_telemetry.remote_upload_bytes ?? 0) > 0 || (att.cache_telemetry.remote_latency_ms ?? 0) > 0)}
                  <p class="item-sub mono">
                    ↓ {formatBytes(att.cache_telemetry.remote_download_bytes)} · ↑ {formatBytes(att.cache_telemetry.remote_upload_bytes)}{att.cache_telemetry.remote_latency_ms ? ` · ${att.cache_telemetry.remote_latency_ms}ms` : ""}
                  </p>
                {/if}
                {#if att.outputs && Object.keys(att.outputs).length > 0}
                  {#each Object.entries(att.outputs) as [ok, ov] (ok)}
                    <div class="kv">
                      <span class="k mono">out:{ok}</span>
                      <span class="v mono truncate" title={ov}>{ov}</span>
                    </div>
                  {/each}
                {/if}
              </div>
            {/each}
          {/if}
        </section>

        <section class="card section-card" aria-label="Latest Attempt Logs">
          <div class="section-head">
            <h3 class="section-title">Latest Attempt Logs ({diagnostics.latest_attempt_logs.length})</h3>
            {#if diagnostics.log_tail_truncated}
              <span class="pill-warn">Tail capped</span>
            {/if}
          </div>
          {#if diagnostics.latest_attempt_logs.length === 0}
            <p class="muted">No log lines available for the latest attempt.</p>
          {:else}
            <pre class="log-tail mono">{diagnostics.latest_attempt_logs.map((l) => `[${l.offset}] ${l.message}`).join("\n")}</pre>
          {/if}
        </section>
      {/if}
    </div>
  {:else if activeTab === "attempts"}
    <div id="job-panel-attempts" role="tabpanel" aria-labelledby="job-tab-attempts">
      <JobAttemptsPanel {store} jobId={job.id} />
    </div>
  {:else if activeTab === "sidecars"}
    <div id="job-panel-sidecars" role="tabpanel" aria-labelledby="job-tab-sidecars">
      <JobSidecarsPanel {store} {job} />
    </div>
  {:else}
    <div id="job-panel-cache" role="tabpanel" aria-labelledby="job-tab-cache">
      <JobCachePanel {store} jobId={job.id} />
    </div>
  {/if}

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
  .tab-bar { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 12px; }
  .tab-pill {
    flex: 0 0 auto; min-height: 34px; padding: 5px 10px; border-radius: 999px;
    border: 1px solid var(--outline-variant); background: var(--surface-lowest);
    color: var(--on-surface-variant); font-size: 12px; font-weight: 600; white-space: nowrap;
  }
  .tab-active { background: var(--primary); border-color: var(--primary); color: var(--on-primary, #ffffff); }
  .diag-stack { display: flex; flex-direction: column; gap: 12px; }
  .detail-grid, .section-card { display: flex; flex-direction: column; gap: 10px; }
  .section-head { display: flex; align-items: center; justify-content: space-between; gap: 8px; }
  .section-title { margin: 0; font-size: 13px; font-weight: 700; color: var(--on-surface); }
  .kv { display: flex; justify-content: space-between; align-items: center; gap: 12px; font-size: 13px; }
  .kv-col { font-size: 12px; }
  .k { color: var(--on-surface-variant); flex-shrink: 0; }
  .v { color: var(--on-surface); font-weight: 500; }
  .status-box, .muted { font-size: 13px; color: var(--on-surface-variant); margin: 0; }
  .error-box {
    display: flex; flex-direction: column; gap: 8px;
    border: 1px solid rgba(186, 26, 26, 0.35); background: var(--error-container);
  }
  .error-text { margin: 0; font-size: 13px; color: var(--error); }
  .retry-diag-btn {
    align-self: flex-start; padding: 6px 12px; border-radius: 8px; font-size: 12px; font-weight: 600;
    background: var(--surface-lowest); color: var(--primary); border: 1px solid var(--primary);
  }
  .summary-stack { display: flex; flex-direction: column; gap: 10px; }
  .chip-row { display: flex; flex-wrap: wrap; gap: 6px; }
  .chip, .pill-warn {
    font-size: 11px; padding: 2px 8px; border-radius: 999px; background: var(--surface-container);
  }
  .chip { color: var(--on-surface); }
  .pill-warn { font-weight: 600; color: var(--on-surface-variant); }
  .item-row {
    padding-top: 8px; border-top: 1px solid rgba(191, 199, 210, 0.35);
    display: flex; flex-direction: column; gap: 4px;
  }
  .item-row:first-of-type { padding-top: 0; border-top: none; }
  .item-head { display: flex; align-items: center; justify-content: space-between; gap: 8px; }
  .item-name { font-size: 12px; font-weight: 600; color: var(--on-surface); }
  .item-meta, .item-sub { margin: 0; font-size: 12px; color: var(--on-surface-variant); }
  .log-tail {
    margin: 0; padding: 10px; border-radius: 8px; background: var(--surface-container);
    color: var(--on-surface); font-size: 11px; line-height: 1.45; max-height: 220px;
    overflow: auto; white-space: pre-wrap; word-break: break-word;
  }
  .btn-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 12px; }
  .action-btn {
    min-height: 48px; border-radius: 10px; font-size: 14px; font-weight: 600;
    display: inline-flex; align-items: center; justify-content: center; gap: 6px;
  }
  .action-btn:disabled { opacity: 0.45; cursor: not-allowed; }
  .btn-cancel { background: var(--error-container); color: var(--error); border: 1px solid rgba(186, 26, 26, 0.3); }
  .btn-retry { background: var(--surface-lowest); color: var(--primary); border: 1px solid var(--primary); }
</style>
