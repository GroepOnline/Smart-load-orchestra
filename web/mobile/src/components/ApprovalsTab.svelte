<script lang="ts">
  import { capitalize, formatRelativeTime, statusTone } from "../lib/format";
  import type { OrchestraStore } from "../lib/store.svelte";

  interface Props {
    store: OrchestraStore;
  }

  let { store }: Props = $props();

  let sortedApprovals = $derived(
    [...store.approvals].sort((a, b) => {
      if (a.status === "pending" && b.status !== "pending") return -1;
      if (a.status !== "pending" && b.status === "pending") return 1;
      return Date.parse(b.updated_at) - Date.parse(a.updated_at);
    }),
  );
</script>

<section aria-label="Approvals Queue" class="approval-list">
  {#if sortedApprovals.length === 0}
    <div class="card empty-state">No approval gates pending.</div>
  {:else}
    {#each sortedApprovals as item (item.id)}
      {@const tone = statusTone(item.status)}
      <button
        type="button"
        class="card-interactive"
        onclick={() => (store.sheet = { kind: "approval", id: item.id })}
      >
        <div class="top-row">
          <div class="min-w-0">
            <div class="title-row">
              <h2 class="action-title mono">{item.action}</h2>
              <span class="badge badge-{tone}">{capitalize(item.status)}</span>
            </div>
            <p class="res-meta mono truncate">Target: {item.resource_id}</p>
          </div>
          <span class="age mono">{formatRelativeTime(item.created_at)}</span>
        </div>
        <div class="foot-row">
          <span class="mono">{item.id}</span>
          <span class="mono">rev {item.revision}</span>
        </div>
      </button>
    {/each}
  {/if}
</section>

<style>
  .approval-list {
    display: flex;
    flex-direction: column;
    gap: 12px;
  }
  .top-row {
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
  .action-title {
    margin: 0;
    font-size: 15px;
    font-weight: 700;
  }
  .res-meta {
    margin: 4px 0 0;
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .age {
    font-size: 11px;
    color: var(--on-surface-variant);
    flex-shrink: 0;
  }
  .foot-row {
    margin-top: 10px;
    padding-top: 10px;
    border-top: 1px solid rgba(191, 199, 210, 0.4);
    display: flex;
    justify-content: space-between;
    font-size: 12px;
    color: var(--on-surface-variant);
  }
</style>
