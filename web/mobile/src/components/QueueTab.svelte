<script lang="ts">
  import { capitalize, formatRelativeTime, statusTone } from "../lib/format";
  import type { OrchestraStore } from "../lib/store.svelte";
  import type { JobFilter } from "../lib/types";

  interface Props {
    store: OrchestraStore;
  }

  let { store }: Props = $props();

  let counts = $derived({
    all: store.jobs.length,
    queued: store.jobs.filter((j) => j.state === "queued").length,
    running: store.jobs.filter((j) => j.state === "running" || j.state === "dispatching").length,
    failed: store.jobs.filter((j) => j.state === "failed" || j.state === "cancelled").length,
    awaiting_approval: store.jobs.filter((j) => j.state === "awaiting_approval").length,
  });

  let filteredJobs = $derived.by(() => {
    if (store.jobFilter === "all") return store.jobs;
    if (store.jobFilter === "running") {
      return store.jobs.filter((j) => j.state === "running" || j.state === "dispatching");
    }
    if (store.jobFilter === "failed") {
      return store.jobs.filter((j) => j.state === "failed" || j.state === "cancelled");
    }
    return store.jobs.filter((j) => j.state === store.jobFilter);
  });

  const filters: Array<{ id: JobFilter; label: string }> = [
    { id: "all", label: "All" },
    { id: "queued", label: "Queued" },
    { id: "running", label: "Running" },
    { id: "failed", label: "Failed" },
    { id: "awaiting_approval", label: "Awaiting" },
  ];
</script>

<section aria-label="Job Filters" class="filter-strip">
  {#each filters as f}
    <button
      type="button"
      class="filter-pill"
      class:active={store.jobFilter === f.id}
      onclick={() => (store.jobFilter = f.id)}
    >
      {f.label} ({counts[f.id]})
    </button>
  {/each}
</section>

<section aria-label="Job Queue List" class="job-list">
  {#if filteredJobs.length === 0}
    <div class="card empty-state">No jobs in this queue view.</div>
  {:else}
    {#each filteredJobs as job (job.id)}
      {@const tone = statusTone(job.state)}
      <button
        type="button"
        class="card-interactive"
        onclick={() => (store.sheet = { kind: "job", id: job.id })}
      >
        <div class="job-top">
          <div class="min-w-0">
            <div class="title-row">
              <h2 class="job-title truncate">{job.display_name || job.id}</h2>
              <span class="badge badge-{tone}">{capitalize(job.state)}</span>
            </div>
            <p class="job-meta mono truncate">{job.id} · prio {job.priority}</p>
          </div>
          <span class="job-age mono">{formatRelativeTime(job.updated_at)}</span>
        </div>
        <div class="job-foot">
          <span class="truncate">pool: {job.pool_id}</span>
          <span class="mono">rev {job.revision}</span>
        </div>
      </button>
    {/each}
  {/if}
</section>

<style>
  .job-list {
    display: flex;
    flex-direction: column;
    gap: 12px;
  }
  .job-top {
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
  .job-title {
    margin: 0;
    font-size: 15px;
    font-weight: 600;
    color: var(--on-surface);
  }
  .job-meta {
    margin: 4px 0 0;
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .job-age {
    font-size: 11px;
    color: var(--on-surface-variant);
    flex-shrink: 0;
  }
  .job-foot {
    margin-top: 10px;
    padding-top: 10px;
    border-top: 1px solid rgba(191, 199, 210, 0.4);
    display: flex;
    justify-content: space-between;
    gap: 8px;
    font-size: 12px;
    color: var(--on-surface-variant);
  }
</style>
