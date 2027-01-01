<script lang="ts">
  import type { Snippet } from "svelte";
  import Icon from "./Icon.svelte";

  interface Props {
    title: string;
    subtitle?: string;
    badgeLabel?: string;
    badgeTone?: "ok" | "warn" | "muted" | "error";
    closeLabel?: string;
    onclose: () => void;
    children: Snippet;
    footer?: Snippet;
  }

  let {
    title,
    subtitle = "",
    badgeLabel = "",
    badgeTone = "muted",
    closeLabel = "Close inspector",
    onclose,
    children,
    footer,
  }: Props = $props();

  function handleKeydown(event: KeyboardEvent) {
    if (event.key === "Escape") onclose();
  }
</script>

<svelte:window onkeydown={handleKeydown} />

<div class="scrim" role="presentation" onclick={onclose}></div>
<div
  class="sheet"
  role="dialog"
  aria-modal="true"
  aria-labelledby="sheet-title"
>
  <div class="handle-wrap" aria-hidden="true">
    <div class="handle"></div>
  </div>

  <header class="sheet-header">
    <div class="min-w-0">
      <div class="head-row">
        <h2 id="sheet-title" class="sheet-title mono truncate">{title}</h2>
        {#if badgeLabel}
          <span class="badge badge-{badgeTone}">
            <span class="dot" aria-hidden="true"></span>
            {badgeLabel}
          </span>
        {/if}
      </div>
      {#if subtitle}
        <p class="sheet-subtitle truncate">{subtitle}</p>
      {/if}
    </div>
    <button type="button" class="close-btn" aria-label={closeLabel} onclick={onclose}>
      <Icon name="close" size={22} />
    </button>
  </header>

  <div class="sheet-body">
    {@render children()}
  </div>

  {#if footer}
    <div class="sheet-footer">
      {@render footer()}
    </div>
  {/if}
</div>

<style>
  .scrim {
    position: fixed;
    inset: 0;
    z-index: 60;
    background: rgba(15, 23, 42, 0.45);
  }
  .sheet {
    position: fixed;
    left: 50%;
    transform: translateX(-50%);
    bottom: 0;
    width: 100%;
    max-width: 448px;
    max-height: 90dvh;
    z-index: 70;
    background: var(--surface-lowest);
    border-top-left-radius: 24px;
    border-top-right-radius: 24px;
    box-shadow: 0 -12px 32px rgba(19, 27, 46, 0.18);
    display: flex;
    flex-direction: column;
  }
  .handle-wrap {
    display: flex;
    justify-content: center;
    padding: 12px 0 4px;
    flex-shrink: 0;
  }
  .handle {
    width: 40px;
    height: 4px;
    border-radius: 9999px;
    background: rgba(191, 199, 210, 0.75);
  }
  .sheet-header {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 12px;
    padding: 8px 20px 14px;
    border-bottom: 1px solid rgba(191, 199, 210, 0.4);
    flex-shrink: 0;
  }
  .min-w-0 {
    min-width: 0;
  }
  .head-row {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
  }
  .sheet-title {
    margin: 0;
    font-size: 17px;
    line-height: 24px;
    font-weight: 700;
  }
  .sheet-subtitle {
    margin: 4px 0 0;
    font-size: 12px;
    color: var(--on-surface-variant);
  }
  .close-btn {
    width: 44px;
    height: 44px;
    margin: -4px -8px 0 0;
    border: none;
    border-radius: 9999px;
    background: transparent;
    color: var(--on-surface-variant);
    display: inline-flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
  }
  .close-btn:hover {
    background: var(--surface-low);
  }
  .sheet-body {
    padding: 16px 20px;
    overflow-y: auto;
    display: flex;
    flex-direction: column;
    gap: 14px;
  }
  .sheet-footer {
    padding: 12px 20px calc(20px + env(safe-area-inset-bottom));
    border-top: 1px solid rgba(191, 199, 210, 0.4);
    background: var(--surface-lowest);
    display: flex;
    flex-direction: column;
    gap: 10px;
    flex-shrink: 0;
  }
</style>
