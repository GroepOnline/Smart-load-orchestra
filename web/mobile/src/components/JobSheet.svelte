<script lang="ts">
  import { capitalize, formatRelativeTime, statusTone } from "../lib/format";
  import type { OrchestraStore } from "../lib/store.svelte";
  import type { JobRecord } from "../lib/types";
  import BottomSheet from "./BottomSheet.svelte";
  import Icon from "./Icon.svelte";

  interface Props {
    store: OrchestraStore;
    job: JobRecord;
    onclose: () => void;
  }

  let { store, job, onclose }: Props = $props();

  let canCancel = $derived(
    job.state === "queued" ||
      job.state === "dispatching" ||
      job.state === "running" ||
      job.state === "reconciling",
  );
  let canRetry = $derived(
    job.state === "failed" || job.state === "cancelled" || job.state === "succeeded",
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
  .detail-grid {
    display: flex;
    flex-direction: column;
    gap: 10px;
  }
  .kv {
    display: flex;
    justify-content: space-between;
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
