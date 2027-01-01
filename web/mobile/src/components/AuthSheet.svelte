<script lang="ts">
  import type { OrchestraStore } from "../lib/store.svelte";
  import BottomSheet from "./BottomSheet.svelte";

  interface Props {
    store: OrchestraStore;
    onclose: () => void;
  }

  let { store, onclose }: Props = $props();
  let tokenInput = $state(store.token);

  function submit(event: SubmitEvent) {
    event.preventDefault();
    void store.saveToken(tokenInput);
  }
</script>

<BottomSheet
  title="Operator Session"
  subtitle="Stored in sessionStorage only — never persisted to disk"
  closeLabel="Close operator session"
  {onclose}
>
  <form id="auth-token-form" onsubmit={submit} class="token-form">
    <label for="bearer-input" class="field-label">Bearer Access Token</label>
    <input
      id="bearer-input"
      type="password"
      autocomplete="off"
      spellcheck="false"
      placeholder="Paste OAuth 2.1 bearer token"
      bind:value={tokenInput}
      class="token-input mono"
    />
  </form>

  {#snippet footer()}
    <div class="btn-row">
      <button
        type="button"
        class="btn btn-clear"
        onclick={() => {
          tokenInput = "";
          void store.saveToken("");
        }}
      >
        Clear
      </button>
      <button type="submit" form="auth-token-form" class="btn btn-save">
        Connect
      </button>
    </div>
  {/snippet}
</BottomSheet>

<style>
  .token-form {
    display: flex;
    flex-direction: column;
    gap: 8px;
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
    background: var(--surface);
    font-size: 13px;
  }
  .btn-row {
    display: grid;
    grid-template-columns: 1fr 2fr;
    gap: 12px;
  }
  .btn {
    min-height: 48px;
    border-radius: 10px;
    font-size: 14px;
    font-weight: 600;
  }
  .btn-clear {
    background: var(--surface-lowest);
    color: var(--on-surface-variant);
    border: 1px solid var(--outline-variant);
  }
  .btn-save {
    background: var(--primary);
    color: #ffffff;
    border: 1px solid var(--primary);
  }
</style>
