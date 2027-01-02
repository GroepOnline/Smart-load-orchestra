<script lang="ts">
  import type { OrchestraStore } from "../lib/store.svelte";
  import BottomSheet from "./BottomSheet.svelte";

  interface Props {
    store: OrchestraStore;
    onclose: () => void;
  }

  let { store, onclose }: Props = $props();
  let tokenInput = $state("");

  $effect(() => {
    if (store.authState.mode === "manual" && tokenInput === "") {
      tokenInput = store.token;
    }
  });

  let subtitle = $derived.by(() => {
    if (store.authState.mode === "oauth") {
      return "Connected with a device-bound operator session";
    }
    if (store.authState.mode === "manual") {
      return "Connected with a manual access token for this tab";
    }
    if (store.authState.isOAuthEnabled) {
      return "Sign in to view live status and manage this cluster";
    }
    return "Single sign-on is not configured on this server";
  });

  let shortKeyId = $derived(
    store.authState.dpopThumbprint ? store.authState.dpopThumbprint.slice(0, 10) : "",
  );

  let callbackUri = $derived(
    globalThis.location?.origin ? `${globalThis.location.origin}/app/auth/callback` : "/app/auth/callback",
  );

  function submitManualToken(event: SubmitEvent) {
    event.preventDefault();
    void store.saveToken(tokenInput);
  }
</script>

<BottomSheet
  title="Operator Sign-In"
  {subtitle}
  closeLabel="Close operator sign-in"
  {onclose}
>
  {#if store.authState.mode === "oauth"}
    <div class="status-card" data-testid="oauth-session-status">
      <div class="status-row">
        <span class="status-label">Status</span>
        <span class="status-pill">Signed in</span>
      </div>
      {#if store.authState.issuerHost}
        <div class="status-row">
          <span class="status-label">Sign-in provider</span>
          <span class="status-value mono">{store.authState.issuerHost}</span>
        </div>
      {/if}
      <div class="status-row">
        <span class="status-label">Device protection</span>
        <span class="status-value">
          {store.authState.isDpopBound ? "Active on this device" : "Standard session"}
          {#if shortKeyId}
            <span class="mono key-badge">({shortKeyId}…)</span>
          {/if}
        </span>
      </div>
    </div>
  {:else if store.authState.isOAuthEnabled}
    <div class="oauth-intro">
      <p class="plain-copy">
        Continue to your organization's sign-in page. Your session stays bound to this device and refreshes automatically.
      </p>
      <button
        type="button"
        class="btn btn-primary"
        disabled={store.authBusy}
        onclick={() => void store.signInWithOAuth()}
      >
        {store.authBusy ? "Redirecting to sign-in…" : "Sign in with OAuth"}
      </button>
    </div>
  {:else}
    <p class="plain-copy">
      Single sign-on is not configured for this cluster yet. Set these server variables and register the callback URL on your identity provider:
    </p>

    <div class="setup-card" data-testid="oauth-setup-checklist">
      <div class="setup-row">
        <span class="status-label">Public client ID</span>
        <code class="setup-code mono">CHEF_MOBILE_UI_CLIENT_ID</code>
      </div>
      <div class="setup-row">
        <span class="status-label">OIDC issuer</span>
        <code class="setup-code mono">CHEF_BOOTSTRAP_OIDC_ISSUER</code>
      </div>
      <div class="setup-row">
        <span class="status-label">Redirect URI</span>
        <code class="setup-code mono">{callbackUri}</code>
      </div>
    </div>

    <details class="manual-drawer" open={store.authState.mode === "manual"}>
      <summary class="drawer-summary">Manual token (local testing)</summary>
      <form id="auth-token-form" onsubmit={submitManualToken} class="token-form">
        <label for="bearer-input" class="field-label">Access token</label>
        <input
          id="bearer-input"
          type="password"
          autocomplete="off"
          spellcheck="false"
          placeholder="Paste operator access token"
          bind:value={tokenInput}
          class="token-input mono"
        />
        <div class="btn-row">
          <button
            type="button"
            class="btn btn-secondary"
            onclick={() => {
              tokenInput = "";
              void store.saveToken("");
            }}
          >
            Clear
          </button>
          <button type="submit" class="btn btn-primary">
            Connect
          </button>
        </div>
      </form>
    </details>
  {/if}

  {#snippet footer()}
    {#if store.authState.mode === "oauth"}
      <button
        type="button"
        class="btn btn-danger full-width"
        disabled={store.authBusy}
        onclick={() => void store.signOut()}
      >
        {store.authBusy ? "Signing out…" : "Sign out"}
      </button>
    {:else if store.authState.mode === "manual"}
      <button
        type="button"
        class="btn btn-secondary full-width"
        disabled={store.authBusy}
        onclick={() => void store.signOut()}
      >
        Disconnect
      </button>
    {/if}
  {/snippet}
</BottomSheet>

<style>
  .plain-copy {
    margin: 0;
    font-size: 13px;
    line-height: 19px;
    color: var(--on-surface-variant);
  }
  .oauth-intro {
    display: flex;
    flex-direction: column;
    gap: 14px;
  }
  .status-card {
    display: flex;
    flex-direction: column;
    gap: 10px;
    padding: 12px 14px;
    border-radius: 12px;
    background: var(--surface);
    border: 1px solid var(--outline-variant);
  }
  .status-row {
    display: flex;
    justify-content: space-between;
    align-items: center;
    gap: 12px;
    font-size: 13px;
  }
  .status-label {
    color: var(--on-surface-variant);
  }
  .status-value {
    color: var(--on-surface);
    font-weight: 500;
    text-align: right;
  }
  .status-pill {
    padding: 2px 8px;
    border-radius: 9999px;
    background: var(--secondary-container);
    color: var(--secondary);
    font-size: 12px;
    font-weight: 600;
  }
  .key-badge {
    font-size: 11px;
    color: var(--on-surface-variant);
    margin-left: 4px;
  }
  .setup-card {
    margin-top: 10px;
    display: flex;
    flex-direction: column;
    gap: 8px;
    padding: 12px 14px;
    border-radius: 12px;
    background: var(--surface);
    border: 1px solid var(--outline-variant);
  }
  .setup-row {
    display: flex;
    flex-direction: column;
    gap: 2px;
    font-size: 12px;
  }
  .setup-code {
    font-size: 12px;
    color: var(--on-surface);
    word-break: break-all;
  }
  .manual-drawer {
    margin-top: 12px;
    border: 1px solid var(--outline-variant);
    border-radius: 12px;
    background: var(--surface);
    padding: 10px 12px;
  }
  .drawer-summary {
    cursor: pointer;
    font-size: 13px;
    font-weight: 600;
    color: var(--on-surface);
    min-height: 32px;
    display: flex;
    align-items: center;
  }
  .token-form {
    display: flex;
    flex-direction: column;
    gap: 10px;
    margin-top: 10px;
  }
  .field-label {
    font-size: 13px;
    font-weight: 600;
    color: var(--on-surface);
  }
  .token-input {
    min-height: 46px;
    padding: 10px 12px;
    border-radius: 10px;
    border: 1px solid var(--outline-variant);
    background: var(--surface-lowest);
    font-size: 13px;
  }
  .btn-row {
    display: grid;
    grid-template-columns: 1fr 2fr;
    gap: 12px;
  }
  .btn {
    min-height: 48px;
    padding: 0 16px;
    border-radius: 10px;
    font-size: 14px;
    font-weight: 600;
  }
  .full-width {
    width: 100%;
  }
  .btn-primary {
    background: var(--primary);
    color: #ffffff;
    border: 1px solid var(--primary);
  }
  .btn-secondary {
    background: var(--surface-lowest);
    color: var(--on-surface-variant);
    border: 1px solid var(--outline-variant);
  }
  .btn-danger {
    background: var(--error-container);
    color: var(--error);
    border: 1px solid var(--error);
  }
  .btn:disabled {
    opacity: 0.6;
  }
</style>
