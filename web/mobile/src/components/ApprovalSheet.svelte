<script lang="ts">
  import { capitalize, formatEtag, formatRelativeTime, statusTone } from "../lib/format";
  import type { OrchestraStore } from "../lib/store.svelte";
  import type { ApprovalRecord } from "../lib/types";
  import BottomSheet from "./BottomSheet.svelte";
  import Icon from "./Icon.svelte";

  interface Props {
    store: OrchestraStore;
    approval: ApprovalRecord;
    onclose: () => void;
  }

  let { store, approval, onclose }: Props = $props();
  let isPending = $derived(approval.status === "pending");
</script>

<BottomSheet
  title={approval.action}
  subtitle={`${approval.id} · ETag ${formatEtag(approval.revision)}`}
  badgeLabel={capitalize(approval.status)}
  badgeTone={statusTone(approval.status)}
  closeLabel="Close approval inspector"
  {onclose}
>
  <div class="card detail-grid">
    <div class="kv">
      <span class="k">Target Resource</span>
      <span class="v mono truncate">{approval.resource_id}</span>
    </div>
    <div class="kv">
      <span class="k">Created</span>
      <span class="v mono">{formatRelativeTime(approval.created_at)}</span>
    </div>
    {#if approval.reviewer}
      <div class="kv">
        <span class="k">Reviewer</span>
        <span class="v mono truncate">{approval.reviewer}</span>
      </div>
    {/if}
  </div>

  {#snippet footer()}
    <div class="btn-grid">
      <button
        type="button"
        class="action-btn btn-reject"
        disabled={store.mutating || !isPending}
        onclick={() => void store.mutateApproval(approval.id, "reject")}
      >
        <Icon name="reject" size={18} />
        <span>Reject</span>
      </button>
      <button
        type="button"
        class="action-btn btn-approve"
        disabled={store.mutating || !isPending}
        onclick={() => void store.mutateApproval(approval.id, "approve")}
      >
        <Icon name="check" size={18} />
        <span>Approve</span>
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
  .btn-reject {
    background: var(--error-container);
    color: var(--error);
    border: 1px solid rgba(186, 26, 26, 0.3);
  }
  .btn-approve {
    background: var(--secondary);
    color: #ffffff;
    border: 1px solid var(--secondary);
  }
</style>
