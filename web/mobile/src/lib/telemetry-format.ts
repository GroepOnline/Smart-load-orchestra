import type { AttemptCacheTelemetryRecord, LogRecordItem, OverviewCacheTelemetry } from "./types";

const SENSITIVE_KEY_RE =
  /(token|secret|password|passwd|api[_-]?key|private[_-]?key|credential|auth|bearer|cookie|session)/i;

export function formatBytes(bytes?: number): string {
  if (bytes === undefined || bytes === null || !Number.isFinite(bytes) || bytes < 0) return "—";
  if (bytes === 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let value = bytes;
  let idx = 0;
  while (value >= 1024 && idx < units.length - 1) {
    value /= 1024;
    idx += 1;
  }
  return idx === 0 ? `${Math.round(value)} B` : `${value.toFixed(1)} ${units[idx]}`;
}

export function formatHitRate(rate?: number): string {
  if (rate === undefined || rate === null || !Number.isFinite(rate)) return "—";
  const clamped = Math.max(0, Math.min(1, rate));
  return `${(clamped * 100).toFixed(1)}%`;
}

export function formatDurationMs(ms?: number): string {
  if (ms === undefined || ms === null || !Number.isFinite(ms) || ms < 0) return "—";
  if (ms < 1000) return `${Math.round(ms)}ms`;
  const totalSec = ms / 1000;
  if (totalSec < 60) return `${totalSec.toFixed(1)}s`;
  const mins = Math.floor(totalSec / 60);
  const secs = Math.round(totalSec % 60);
  return `${mins}m ${secs}s`;
}

export function computeAttemptHitRate(ct?: AttemptCacheTelemetryRecord): number | undefined {
  if (!ct) return undefined;
  const hits = (ct.hits ?? 0) + (ct.remote_hits ?? 0);
  const total = hits + (ct.misses ?? 0) + (ct.remote_misses ?? 0);
  if (total <= 0) return undefined;
  return hits / total;
}

export function hasOverviewCacheTelemetry(ct?: OverviewCacheTelemetry): boolean {
  if (!ct) return false;
  return (
    (ct.hits ?? 0) > 0 ||
    (ct.misses ?? 0) > 0 ||
    (ct.remote_hits ?? 0) > 0 ||
    (ct.remote_misses ?? 0) > 0 ||
    (ct.remote_download_bytes ?? 0) > 0 ||
    (ct.remote_upload_bytes ?? 0) > 0
  );
}

export function isSensitiveKey(key: string): boolean {
  return SENSITIVE_KEY_RE.test(key);
}

export interface SafeOutputValue {
  text: string;
  redacted: boolean;
  truncated: boolean;
}

export function redactAndTruncateValue(key: string, value: string, maxLen = 120): SafeOutputValue {
  if (isSensitiveKey(key)) {
    return { text: "•••••••• (redacted)", redacted: true, truncated: false };
  }
  const normalized = value.replace(/\r\n/g, "\n");
  if (normalized.length > maxLen) {
    return { text: `${normalized.slice(0, maxLen)}…`, redacted: false, truncated: true };
  }
  return { text: normalized, redacted: false, truncated: false };
}

export interface TruncatedLogView {
  lines: LogRecordItem[];
  omittedCount: number;
  truncatedLines: number;
}

export function truncateLogLines(items: LogRecordItem[], maxLines = 80, maxLineLen = 240): TruncatedLogView {
  const omittedCount = Math.max(0, items.length - maxLines);
  const slice = omittedCount > 0 ? items.slice(items.length - maxLines) : items;
  let truncatedLines = 0;
  const lines = slice.map((entry) => {
    if (entry.message.length <= maxLineLen) return entry;
    truncatedLines += 1;
    return {
      ...entry,
      message: `${entry.message.slice(0, maxLineLen)}… [truncated]`,
    };
  });
  return { lines, omittedCount, truncatedLines };
}
