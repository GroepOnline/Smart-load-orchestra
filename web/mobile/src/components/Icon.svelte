<script lang="ts">
  interface Props {
    name:
      | "dashboard"
      | "runners"
      | "queue"
      | "approvals"
      | "refresh"
      | "close"
      | "chevron"
      | "drain"
      | "pause"
      | "resume"
      | "renew"
      | "check"
      | "reject"
      | "retry"
      | "cancel"
      | "key"
      | "offline";
    size?: number;
    class?: string;
  }

  let { name, size = 20, class: className = "" }: Props = $props();
</script>

<svg
  width={size}
  height={size}
  viewBox="0 0 24 24"
  fill="none"
  stroke="currentColor"
  stroke-width="2"
  stroke-linecap="round"
  stroke-linejoin="round"
  aria-hidden="true"
  class={className}
>
  {#if name === "dashboard"}
    <rect x="3" y="3" width="7" height="7" rx="1.5" />
    <rect x="14" y="3" width="7" height="7" rx="1.5" />
    <rect x="3" y="14" width="7" height="7" rx="1.5" />
    <rect x="14" y="14" width="7" height="7" rx="1.5" />
  {:else if name === "runners"}
    <rect x="3" y="4" width="18" height="6" rx="1.5" />
    <rect x="3" y="14" width="18" height="6" rx="1.5" />
    <circle cx="7" cy="7" r="1" fill="currentColor" />
    <circle cx="7" cy="17" r="1" fill="currentColor" />
  {:else if name === "queue"}
    <rect x="7" y="4" width="13" height="13" rx="2" />
    <path d="M4 9v10a2 2 0 0 0 2 2h10" />
    <path d="M13.5 8v5M11 10.5h5" />
  {:else if name === "approvals"}
    <path d="M12 3l7 3v5c0 4.5-3 8.2-7 9.5C8 19.2 5 15.5 5 11V6l7-3z" />
    <path d="M9.5 12l1.8 1.8L15 10" />
  {:else if name === "refresh"}
    <path d="M21 12a9 9 0 1 1-2.64-6.36" />
    <path d="M21 4v5h-5" />
  {:else if name === "close"}
    <path d="M18 6L6 18M6 6l12 12" />
  {:else if name === "chevron"}
    <path d="M9 18l6-6-6-6" />
  {:else if name === "drain"}
    <path d="M12 3.5C12 3.5 6 10.2 6 14.5a6 6 0 0 0 12 0C18 10.2 12 3.5 12 3.5z" />
  {:else if name === "pause"}
    <rect x="6" y="5" width="4" height="14" rx="1" />
    <rect x="14" y="5" width="4" height="14" rx="1" />
  {:else if name === "resume"}
    <polygon points="7 5 19 12 7 19 7 5" fill="currentColor" />
  {:else if name === "renew"}
    <path d="M17 2l4 4-4 4" />
    <path d="M3 11v-1a4 4 0 0 1 4-4h14" />
    <path d="M7 22l-4-4 4-4" />
    <path d="M21 13v1a4 4 0 0 1-4 4H3" />
  {:else if name === "check"}
    <path d="M20 6L9 17l-5-5" />
  {:else if name === "reject" || name === "cancel"}
    <circle cx="12" cy="12" r="9" />
    <path d="M15 9l-6 6M9 9l6 6" />
  {:else if name === "retry"}
    <path d="M3 12a9 9 0 1 0 3-6.7L3 8" />
    <path d="M3 3v5h5" />
  {:else if name === "key"}
    <circle cx="8" cy="15" r="4" />
    <path d="M11 12l9-9M17 6l3 3M15 8l2 2" />
  {:else if name === "offline"}
    <path d="M2 2l20 20" />
    <path d="M8.5 16.5a5 5 0 0 1 7 0" />
    <path d="M5 13a10 10 0 0 1 5.17-2.66M16.24 11.4A10 10 0 0 1 19 13" />
    <circle cx="12" cy="20" r="1" fill="currentColor" />
  {/if}
</svg>
