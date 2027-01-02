<script lang="ts">
  import { capitalize } from "../lib/format";
  import { annotationTone, formatAnnotationLocation, renderSafeMarkdown } from "../lib/markdown";
  import type { AttemptAnnotationRecord } from "../lib/types";

  interface Props {
    summary?: string;
    annotations?: AttemptAnnotationRecord[];
  }

  let { summary = "", annotations = [] }: Props = $props();

  let renderedSummary = $derived(renderSafeMarkdown(summary));
  let hasSummary = $derived(renderedSummary.length > 0);
  let hasAnnotations = $derived(annotations.length > 0);
</script>

{#if hasSummary}
  <section class="evidence-section summary-card" aria-label="Step summary">
    <div class="evidence-head">Step Summary</div>
    <div class="md-body">
      {@html renderedSummary}
    </div>
  </section>
{/if}

{#if hasAnnotations}
  <section class="evidence-section ann-section" aria-label="Attempt annotations">
    <div class="evidence-head">Annotations ({annotations.length})</div>
    <ul class="ann-list">
      {#each annotations as ann, idx (`${ann.level}-${ann.file ?? ""}-${ann.line ?? 0}-${idx}`)}
        {@const location = formatAnnotationLocation(ann)}
        <li class="ann-item">
          <div class="ann-row">
            <span class={`pill pill-${annotationTone(ann.level)}`}>{capitalize(ann.level)}</span>
            {#if location}
              <span class="mono ann-loc truncate">{location}</span>
            {/if}
          </div>
          {#if ann.title}
            <div class="ann-title">{ann.title}</div>
          {/if}
          <div class="ann-msg">{ann.message}</div>
        </li>
      {/each}
    </ul>
  </section>
{/if}

<style>
  .evidence-section {
    border: 1px solid rgba(191, 199, 210, 0.55);
    border-radius: 10px;
    padding: 10px;
    background: var(--surface-lowest);
    display: flex;
    flex-direction: column;
    gap: 8px;
  }
  .evidence-head {
    font-size: 11px;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.04em;
    color: var(--on-surface-variant);
  }
  .md-body {
    font-size: 12px;
    line-height: 1.5;
    color: var(--on-surface);
    word-break: break-word;
  }
  .md-body :global(p) {
    margin: 0 0 6px;
  }
  .md-body :global(p:last-child) {
    margin-bottom: 0;
  }
  .md-body :global(.md-heading) {
    margin: 6px 0 4px;
    font-size: 13px;
    font-weight: 700;
  }
  .md-body :global(.md-code) {
    margin: 6px 0;
    padding: 8px;
    border-radius: 6px;
    background: var(--surface-low);
    overflow-x: auto;
    font-size: 11px;
  }
  .md-body :global(code) {
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-size: 11px;
    background: var(--surface-low);
    padding: 1px 4px;
    border-radius: 4px;
  }
  .md-body :global(.md-code code) {
    background: transparent;
    padding: 0;
  }
  .md-body :global(.md-list) {
    margin: 4px 0;
    padding-left: 18px;
  }
  .md-body :global(.md-table-wrap) {
    overflow-x: auto;
  }
  .md-body :global(.md-table) {
    width: 100%;
    border-collapse: collapse;
    font-size: 11px;
  }
  .md-body :global(.md-table th),
  .md-body :global(.md-table td) {
    border: 1px solid rgba(191, 199, 210, 0.5);
    padding: 4px 6px;
    text-align: left;
  }
  .ann-list {
    list-style: none;
    margin: 0;
    padding: 0;
    display: flex;
    flex-direction: column;
    gap: 8px;
  }
  .ann-item {
    padding: 8px;
    border-radius: 8px;
    background: var(--surface-low);
    display: flex;
    flex-direction: column;
    gap: 4px;
  }
  .ann-row {
    display: flex;
    align-items: center;
    gap: 6px;
    min-width: 0;
  }
  .ann-loc {
    font-size: 11px;
    color: var(--on-surface-variant);
  }
  .ann-title {
    font-size: 12px;
    font-weight: 600;
    color: var(--on-surface);
  }
  .ann-msg {
    font-size: 12px;
    color: var(--on-surface);
    white-space: pre-wrap;
    word-break: break-word;
  }
</style>
