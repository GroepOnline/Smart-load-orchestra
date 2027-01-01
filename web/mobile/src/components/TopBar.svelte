<script lang="ts">
  import type { OrchestraStore } from "../lib/store.svelte";
  import Icon from "./Icon.svelte";

  interface Props {
    store: OrchestraStore;
  }

  let { store }: Props = $props();

  let statusText = $derived.by(() => {
    if (store.authBusy) {
      return "Signing in…";
    }
    switch (store.streamMode) {
      case "sse":
        return "Live · SSE";
      case "ws":
        return "Live · WS";
      case "reconnecting":
        return "Reconnecting…";
      default:
        return store.hasToken ? "Offline · Cached" : "Sign in required";
    }
  });

  let isLive = $derived(store.streamMode === "sse" || store.streamMode === "ws");
</script>

<header class="topbar">
  <div class="topbar-inner">
    <div class="brand">
      <h1 class="brand-title">Smart Load Orchestra</h1>
      <div class="live-row" class:live={isLive} class:warn={!isLive}>
        <span class="live-dot" aria-hidden="true"></span>
        <span class="mono live-label">{statusText}</span>
      </div>
    </div>
    <div class="actions">
      <button
        type="button"
        class="icon-btn"
        aria-label="Account and sign-in"
        onclick={() => (store.sheet = { kind: "auth" })}
      >
        <Icon name="key" size={20} />
      </button>
      <button
        type="button"
        class="icon-btn"
        aria-label="Refresh telemetry"
        onclick={() => void store.refresh()}
        disabled={store.loading}
      >
        <Icon name="refresh" size={20} class={store.loading ? "spinning" : ""} />
      </button>
    </div>
  </div>
</header>

<style>
  .topbar {
    position: sticky;
    top: 0;
    z-index: 40;
    background: var(--surface-lowest);
    border-bottom: 1px solid rgba(191, 199, 210, 0.35);
    padding-top: env(safe-area-inset-top);
  }
  .topbar-inner {
    display: flex;
    justify-content: space-between;
    align-items: center;
    max-width: 448px;
    margin: 0 auto;
    padding: 8px 16px;
    gap: 8px;
  }
  .brand {
    min-width: 0;
  }
  .brand-title {
    margin: 0;
    font-size: 18px;
    line-height: 24px;
    font-weight: 700;
    letter-spacing: -0.01em;
    color: var(--on-surface);
  }
  .live-row {
    display: flex;
    align-items: center;
    gap: 6px;
    margin-top: 2px;
  }
  .live-row.live {
    color: var(--secondary);
  }
  .live-row.warn {
    color: var(--tertiary);
  }
  .live-dot {
    width: 8px;
    height: 8px;
    border-radius: 9999px;
    background: currentColor;
  }
  .live-label {
    font-size: 11px;
    line-height: 14px;
    letter-spacing: 0.02em;
    font-weight: 500;
  }
  .actions {
    display: flex;
    align-items: center;
    gap: 6px;
    flex-shrink: 0;
  }
  .icon-btn {
    width: 44px;
    height: 44px;
    border-radius: 9999px;
    border: none;
    background: var(--surface-low);
    color: var(--on-surface-variant);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    transition: transform 0.15s ease, background-color 0.15s ease;
  }
  .icon-btn:active {
    transform: scale(0.95);
  }
  .icon-btn:hover {
    background: var(--surface-high);
    color: var(--on-surface);
  }
</style>
