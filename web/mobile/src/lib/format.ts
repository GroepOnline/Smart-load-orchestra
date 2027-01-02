import type { ExclusiveLeaseRecord, SystemRecord } from "./types";

export function formatRelativeTime(iso: string | undefined, nowMs = Date.now()): string {
  if (!iso) return "unknown";
  const ts = Date.parse(iso);
  if (Number.isNaN(ts)) return "unknown";
  const diffSec = Math.max(0, Math.round((nowMs - ts) / 1000));
  if (diffSec < 60) return `${diffSec}s ago`;
  const diffMin = Math.floor(diffSec / 60);
  if (diffMin < 60) return `${diffMin}m ago`;
  const diffHr = Math.floor(diffMin / 60);
  if (diffHr < 24) return `${diffHr}h ago`;
  return `${Math.floor(diffHr / 24)}d ago`;
}

export function formatRemaining(
  iso: string | undefined,
  nowMs = Date.now(),
): {
  label: string;
  shortLabel: string;
  percent: number;
  isExpired: boolean;
} {
  if (!iso) return { label: "expired", shortLabel: "0m", percent: 0, isExpired: true };
  const target = Date.parse(iso);
  if (Number.isNaN(target)) return { label: "expired", shortLabel: "0m", percent: 0, isExpired: true };
  const remSec = Math.max(0, Math.floor((target - nowMs) / 1000));
  if (remSec <= 0) return { label: "expired", shortLabel: "0m", percent: 0, isExpired: true };
  const mins = Math.floor(remSec / 60);
  const secs = remSec % 60;
  const pct = Math.min(100, Math.max(5, Math.round((remSec / (20 * 60)) * 100)));
  const padSec = String(secs).padStart(2, "0");
  return {
    label: mins > 0 ? `${mins}m ${padSec}s remaining` : `${secs}s remaining`,
    shortLabel: mins > 0 ? `${mins}m left` : `${secs}s left`,
    percent: pct,
    isExpired: false,
  };
}

export function runnerDisplayName(sys: SystemRecord): string {
  const hostLabel = sys.labels?.find((l) => l.startsWith("host:") || l.startsWith("name:"));
  if (hostLabel) return hostLabel.split(":").slice(1).join(":");
  return sys.id;
}

export function runnerArchSummary(sys: SystemRecord): string {
  const osArch = sys.labels?.find((l) => l.startsWith("linux/") || l.startsWith("darwin/"));
  const arch = osArch ?? sys.capabilities?.find((c) => c.includes("/")) ?? "linux/arm64";
  const poolShort = sys.labels?.find((l) => l.startsWith("pool:"))?.slice(5) ?? sys.pool_id;
  return `${arch} · pool: ${poolShort}`;
}

export function runnerActiveSlots(sys: SystemRecord, activeJobsCount: number): number {
  if (typeof sys.active_slots === "number") return sys.active_slots;
  return Math.min(sys.max_concurrency, activeJobsCount);
}

export function runnerSlotPercent(active: number, max: number): number {
  if (max <= 0) return 0;
  return Math.min(100, Math.max(0, Math.round((active / max) * 100)));
}

export function findLeaseForRunner(
  sys: SystemRecord,
  leases: ExclusiveLeaseRecord[],
): ExclusiveLeaseRecord | undefined {
  const name = runnerDisplayName(sys);
  return leases.find(
    (l) => l.holder_id === sys.id || l.holder_id === name || l.key.includes(sys.id) || l.key.includes(name),
  );
}

export function statusTone(status: string): "ok" | "warn" | "muted" | "error" {
  switch (status) {
    case "online":
    case "running":
    case "succeeded":
    case "approved":
      return "ok";
    case "draining":
    case "queued":
    case "dispatching":
    case "awaiting_approval":
    case "pending":
    case "retry_wait":
      return "warn";
    case "unhealthy":
    case "failed":
    case "rejected":
      return "error";
    default:
      return "muted";
  }
}

export function capitalize(value: string): string {
  if (!value) return "";
  return value.charAt(0).toUpperCase() + value.slice(1).replaceAll("_", " ");
}

export function formatEtag(revision: number): string {
  return `"rev-${revision}"`;
}

export function formatBytes(bytes: number | undefined | null): string {
  if (typeof bytes !== "number" || !Number.isFinite(bytes) || bytes < 0) return "0 B";
  if (bytes < 1024) return `${Math.round(bytes)} B`;
  const kib = bytes / 1024;
  if (kib < 1024) return `${kib.toFixed(1)} KiB`;
  const mib = kib / 1024;
  if (mib < 1024) return `${mib.toFixed(1)} MiB`;
  return `${(mib / 1024).toFixed(2)} GiB`;
}

export function formatDurationMs(ms: number | undefined | null): string {
  if (typeof ms !== "number" || !Number.isFinite(ms) || ms < 0) return "-";
  if (ms < 1000) return `${Math.round(ms)}ms`;
  const sec = ms / 1000;
  if (sec < 60) return `${sec.toFixed(1)}s`;
  const mins = Math.floor(sec / 60);
  const rem = Math.round(sec % 60);
  return `${mins}m ${rem}s`;
}
