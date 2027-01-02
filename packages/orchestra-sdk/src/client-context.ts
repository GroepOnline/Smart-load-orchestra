export const CLIENT_CONTEXT_HEADER = "x-chef-client-context";
export const MAX_CLIENT_CONTEXT_HEADER_BYTES = 256;

export type OrchestraDisplayMode =
  "browser" | "standalone" | "minimal-ui" | "fullscreen" | "window-controls-overlay" | "twa";

export type OrchestraViewportClass = "compact" | "medium" | "expanded" | "mobile" | "tablet" | "desktop";

export interface OrchestraClientContext {
  displayMode?: OrchestraDisplayMode;
  viewportClass?: OrchestraViewportClass;
  appVersion?: string;
}

export type OrchestraClientContextProvider = OrchestraClientContext | (() => OrchestraClientContext | undefined);

const ALLOWED_DISPLAY_MODES = new Set<string>([
  "browser",
  "standalone",
  "minimal-ui",
  "fullscreen",
  "window-controls-overlay",
  "twa",
]);

const ALLOWED_VIEWPORT_CLASSES = new Set<string>(["compact", "medium", "expanded", "mobile", "tablet", "desktop"]);

const SAFE_APP_VERSION_PATTERN = /^[A-Za-z0-9._+-]{1,48}$/;
const TRACEPARENT_PATTERN = /^00-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$/;
const ZERO_TRACE_ID = "0".repeat(32);
const ZERO_SPAN_ID = "0".repeat(16);

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (const byte of bytes) {
    out += byte.toString(16).padStart(2, "0");
  }
  return out;
}

function randomNonZeroHex(byteLength: number): string {
  const bytes = new Uint8Array(byteLength);
  for (let attempt = 0; attempt < 4; attempt += 1) {
    globalThis.crypto.getRandomValues(bytes);
    if (bytes.some((b) => b !== 0)) {
      return bytesToHex(bytes);
    }
  }
  bytes[byteLength - 1] = 1;
  return bytesToHex(bytes);
}

/**
 * Generates a W3C Trace Context v00 traceparent header value.
 */
export function generateTraceparent(sampled = true): string {
  const traceId = randomNonZeroHex(16);
  const spanId = randomNonZeroHex(8);
  const flags = sampled ? "01" : "00";
  return `00-${traceId}-${spanId}-${flags}`;
}

/**
 * Reports whether value is a valid W3C Trace Context v00 traceparent header.
 */
export function isValidTraceparent(value: string): boolean {
  const match = TRACEPARENT_PATTERN.exec(value.trim());
  if (!match) return false;
  return match[1] !== ZERO_TRACE_ID && match[2] !== ZERO_SPAN_ID;
}

/**
 * Formats validated, bounded, non-PII client metadata for X-Chef-Client-Context.
 * Unknown or invalid values are omitted so raw user-agents or PII can never be emitted.
 */
export function formatClientContextHeader(ctx?: OrchestraClientContext): string | undefined {
  if (!ctx || typeof ctx !== "object") return undefined;
  const parts: string[] = [];

  if (typeof ctx.displayMode === "string") {
    const mode = ctx.displayMode.trim().toLowerCase();
    if (ALLOWED_DISPLAY_MODES.has(mode)) {
      parts.push(`display_mode=${mode}`);
    }
  }
  if (typeof ctx.viewportClass === "string") {
    const vp = ctx.viewportClass.trim().toLowerCase();
    if (ALLOWED_VIEWPORT_CLASSES.has(vp)) {
      parts.push(`viewport_class=${vp}`);
    }
  }
  if (typeof ctx.appVersion === "string") {
    const version = ctx.appVersion.trim();
    if (SAFE_APP_VERSION_PATTERN.test(version)) {
      parts.push(`app_version=${version}`);
    }
  }

  if (parts.length === 0) return undefined;
  const serialized = parts.join(";");
  if (serialized.length > MAX_CLIENT_CONTEXT_HEADER_BYTES) return undefined;
  return serialized;
}

function hasHeaderCaseInsensitive(headers: Record<string, string>, name: string): boolean {
  const target = name.toLowerCase();
  return Object.keys(headers).some((k) => k.toLowerCase() === target);
}

export function appendQueryParams(path: string, query?: Record<string, string | number | boolean | undefined>): string {
  if (!query) return path;
  const search = new URLSearchParams();
  for (const [k, v] of Object.entries(query)) {
    if (v !== undefined) search.set(k, String(v));
  }
  const qs = search.toString();
  if (!qs) return path;
  return path.includes("?") ? `${path}&${qs}` : `${path}?${qs}`;
}

export function applyClientTelemetryHeaders(
  headers: Record<string, string>,
  clientContext?: OrchestraClientContextProvider,
): void {
  if (!hasHeaderCaseInsensitive(headers, "traceparent")) {
    headers.traceparent = generateTraceparent(true);
  }
  if (!clientContext || hasHeaderCaseInsensitive(headers, CLIENT_CONTEXT_HEADER)) {
    return;
  }
  let resolved: OrchestraClientContext | undefined;
  try {
    resolved = typeof clientContext === "function" ? clientContext() : clientContext;
  } catch {
    return;
  }
  const formatted = formatClientContextHeader(resolved);
  if (formatted) {
    headers[CLIENT_CONTEXT_HEADER] = formatted;
  }
}
