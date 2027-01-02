<script lang="ts">
  import { capitalize, formatRelativeTime, statusTone } from "../lib/format";
  import type { OrchestraStore } from "../lib/store.svelte";
  import type { AttemptRecord, JobInspectorTab, JobRecord } from "../lib/types";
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

  let canCancel = $derived(
    job.state === "queued" ||
      job.state === "dispatching" ||
      job.state === "running" ||
      job.state === "reconciling",
  );
  let canRetry = $derived(
    job.state === "failed" || job.state === "cancelled" || job.state === "succeeded",
  );
  let sidecarCount = $derived((job.service_refs?.length ?? 0) + (job.services?.length ?? 0));
  let attempts = $derived<AttemptRecord[]>(store.attemptsByJob[job.id] ?? []);
  let latestAttempt = $derived<AttemptRecord | undefined>(
    attempts.length > 0 ? attempts[attempts.length - 1] : undefined,
  );

  $effect(() => {
    void store.loadJobAttempts(job.id);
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
  .tab-bar {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
    margin-bottom: 12px;
  }
  .tab-pill {
    flex: 0 0 auto;
    min-height: 34px;
    padding: 5px 10px;
    border-radius: 999px;
    border: 1px solid var(--outline-variant);
    background: var(--surface-lowest);
    color: var(--on-surface-variant);
    font-size: 12px;
    font-weight: 600;
    white-space: nowrap;
  }
  .tab-active {
    background: var(--primary);
    border-color: var(--primary);
    color: var(--on-primary, #ffffff);
  }
  .summary-stack {
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .detail-grid {
    display: flex;
    flex-direction: column;
    gap: 10px;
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
