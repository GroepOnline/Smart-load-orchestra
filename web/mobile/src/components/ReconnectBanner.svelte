<script lang="ts">
  import { formatRelativeTime } from "../lib/format";
  import type { OrchestraStore } from "../lib/store.svelte";
  import Icon from "./Icon.svelte";

  interface Props {
    store: OrchestraStore;
  }

  let { store }: Props = $props();

  let showReconnect = $derived(
    store.hasToken && (store.streamMode === "offline" || store.streamMode === "reconnecting"),
  );
</script>

{#if showReconnect}
  <div class="banner banner-reconnect" role="status" aria-live="polite" data-testid="reconnect-banner">
    <div class="banner-text">
      <Icon name="offline" size={18} />
      <span>
        {#if store.streamMode === "offline"}
          Offline · showing cached snapshot{store.lastUpdatedAt ? ` (${formatRelativeTime(store.lastUpdatedAt)})` : ""}
        {:else}
          Reconnecting live telemetry stream… preserving cached snapshot
        {/if}
      </span>
    </div>
    <button type="button" class="banner-btn" onclick={() => void store.refresh()}>
      Retry
    </button>
  </div>
{:else if store.authRequired}
  <div class="banner banner-auth" role="status" aria-live="polite" data-testid="auth-banner">
    <div class="banner-text">
      <Icon name="key" size={18} />
      <span>
        {#if store.authState.isOAuthEnabled}
          Sign in to view live cluster status and manage runners.
        {:else}
          Sign in or connect with a local token to view live status.
        {/if}
      </span>
    </div>
    {#if store.authState.isOAuthEnabled}
      <button
        type="button"
        class="banner-btn"
        disabled={store.authBusy}
        onclick={() => void store.signInWithOAuth()}
      >
        {store.authBusy ? "Signing in…" : "Sign in with OAuth"}
      </button>
    {:else}
      <button type="button" class="banner-btn" onclick={() => (store.sheet = { kind: "auth" })}>
        Sign in
      </button>
    {/if}
  </div>
{/if}

{#if store.toast}
  <div class="toast toast-{store.toast.tone}" role="status" aria-live="polite">
    {store.toast.text}
  </div>
{/if}

<style>
  .banner {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    padding: 10px 12px;
    border-radius: 12px;
    font-size: 12px;
    line-height: 16px;
  }
  .banner-reconnect {
    background: var(--tertiary-fixed);
    color: var(--on-tertiary-fixed-variant);
    border: 1px solid var(--tertiary-fixed-dim);
  }
  .banner-auth {
    background: var(--primary-fixed);
    color: var(--on-primary-fixed);
    border: 1px solid rgba(0, 97, 148, 0.25);
  }
  .banner-text {
    display: flex;
    align-items: center;
    gap: 8px;
    min-width: 0;
  }
  .banner-btn {
    min-height: 44px;
    min-width: 64px;
    padding: 0 12px;
    border-radius: 10px;
    border: 1px solid currentColor;
    background: transparent;
    font-weight: 600;
    flex-shrink: 0;
  }
  .toast {
    padding: 10px 14px;
    border-radius: 10px;
    font-size: 13px;
    font-weight: 500;
  }
  .toast-success {
    background: var(--secondary-container);
    color: var(--secondary);
  }
  .toast-warning {
    background: var(--tertiary-fixed);
    color: var(--on-tertiary-fixed-variant);
  }
  .toast-error {
    background: var(--error-container);
    color: var(--error);
  }
  .toast-info {
    background: var(--surface-high);
    color: var(--on-surface);
  }
</style>
