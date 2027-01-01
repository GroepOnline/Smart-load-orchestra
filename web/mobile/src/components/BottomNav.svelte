<script lang="ts">
  import type { OrchestraStore } from "../lib/store.svelte";
  import type { TabId } from "../lib/types";
  import Icon from "./Icon.svelte";

  interface Props {
    store: OrchestraStore;
  }

  let { store }: Props = $props();

  const tabs: Array<{ id: TabId; label: string; icon: "dashboard" | "runners" | "queue" | "approvals" }> = [
    { id: "overview", label: "Overview", icon: "dashboard" },
    { id: "runners", label: "Runners", icon: "runners" },
    { id: "queue", label: "Queue", icon: "queue" },
    { id: "approvals", label: "Approvals", icon: "approvals" },
  ];
</script>

<nav aria-label="Primary Navigation" class="bottom-nav">
  <div class="bottom-nav-inner">
    {#each tabs as tab}
      <button
        type="button"
        class="nav-item"
        class:active={store.activeTab === tab.id}
        aria-current={store.activeTab === tab.id ? "page" : undefined}
        onclick={() => (store.activeTab = tab.id)}
      >
        <span class="icon-wrap">
          <Icon name={tab.icon} size={22} />
          {#if tab.id === "approvals" && store.pendingApprovalsCount > 0}
            <span class="count-badge mono tabular-nums">{store.pendingApprovalsCount}</span>
          {/if}
        </span>
        <span class="nav-label mono">{tab.label}</span>
      </button>
    {/each}
  </div>
</nav>

<style>
  .bottom-nav {
    position: fixed;
    left: 0;
    right: 0;
    bottom: 0;
    z-index: 45;
    background: var(--surface-lowest);
    box-shadow: 0 -4px 16px rgba(19, 27, 46, 0.06);
    padding: 4px 8px calc(4px + env(safe-area-inset-bottom));
  }
  .bottom-nav-inner {
    display: flex;
    justify-content: space-around;
    align-items: center;
    max-width: 448px;
    margin: 0 auto;
  }
  .nav-item {
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    min-width: 68px;
    min-height: 48px;
    padding: 6px 12px;
    border: none;
    border-radius: 12px;
    background: transparent;
    color: var(--on-surface-variant);
    transition: transform 0.15s ease, background-color 0.15s ease;
  }
  .nav-item:active {
    transform: scale(0.95);
  }
  .nav-item.active {
    background: var(--primary-fixed);
    color: var(--on-primary-fixed);
  }
  .nav-item.active .nav-label {
    font-weight: 600;
  }
  .icon-wrap {
    position: relative;
    display: inline-flex;
  }
  .count-badge {
    position: absolute;
    top: -5px;
    right: -10px;
    min-width: 17px;
    height: 17px;
    padding: 0 4px;
    border-radius: 9999px;
    background: var(--tertiary);
    color: #ffffff;
    font-size: 10px;
    line-height: 17px;
    font-weight: 700;
    text-align: center;
  }
  .nav-label {
    margin-top: 2px;
    font-size: 11px;
    line-height: 14px;
    letter-spacing: 0.02em;
  }
</style>
