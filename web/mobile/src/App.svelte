<script lang="ts">
  import { onMount } from "svelte";
  import ApprovalSheet from "./components/ApprovalSheet.svelte";
  import ApprovalsTab from "./components/ApprovalsTab.svelte";
  import AuthSheet from "./components/AuthSheet.svelte";
  import BottomNav from "./components/BottomNav.svelte";
  import JobSheet from "./components/JobSheet.svelte";
  import OverviewTab from "./components/OverviewTab.svelte";
  import QueueTab from "./components/QueueTab.svelte";
  import ReconnectBanner from "./components/ReconnectBanner.svelte";
  import RunnerSheet from "./components/RunnerSheet.svelte";
  import RunnersTab from "./components/RunnersTab.svelte";
  import TopBar from "./components/TopBar.svelte";
  import { createOrchestraStore } from "./lib/store.svelte";

  const store = createOrchestraStore();

  onMount(() => store.init());

  let selectedRunner = $derived.by(() => {
    const sheet = store.sheet;
    if (sheet?.kind !== "runner") return null;
    return store.systems.find((s) => s.id === sheet.id) ?? null;
  });
  let selectedJob = $derived.by(() => {
    const sheet = store.sheet;
    if (sheet?.kind !== "job") return null;
    return store.jobs.find((j) => j.id === sheet.id) ?? null;
  });
  let selectedApproval = $derived.by(() => {
    const sheet = store.sheet;
    if (sheet?.kind !== "approval") return null;
    return store.approvals.find((a) => a.id === sheet.id) ?? null;
  });
</script>

<div class="shell">
  <TopBar {store} />

  <main class="main-content">
    <ReconnectBanner {store} />

    {#if store.activeTab === "overview"}
      <OverviewTab {store} />
    {:else if store.activeTab === "runners"}
      <RunnersTab {store} />
    {:else if store.activeTab === "queue"}
      <QueueTab {store} />
    {:else}
      <ApprovalsTab {store} />
    {/if}
  </main>

  <BottomNav {store} />

  {#if selectedRunner}
    <RunnerSheet {store} system={selectedRunner} onclose={() => (store.sheet = null)} />
  {:else if selectedJob}
    <JobSheet {store} job={selectedJob} onclose={() => (store.sheet = null)} />
  {:else if selectedApproval}
    <ApprovalSheet {store} approval={selectedApproval} onclose={() => (store.sheet = null)} />
  {:else if store.sheet?.kind === "auth"}
    <AuthSheet {store} onclose={() => (store.sheet = null)} />
  {/if}
</div>

<style>
  .shell {
    min-height: 100dvh;
    display: flex;
    flex-direction: column;
    background: var(--surface);
  }
  .main-content {
    flex: 1;
    width: 100%;
    max-width: 448px;
    margin: 0 auto;
    padding: 16px 16px calc(92px + env(safe-area-inset-bottom));
    display: flex;
    flex-direction: column;
    gap: 14px;
  }
</style>
