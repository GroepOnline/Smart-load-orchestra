import type { OrchestraClientContext } from "@groeponline/orchestra-sdk";
import { type BrowserEnvironmentLike, getMobileClientContext, MOBILE_APP_VERSION } from "./client-context";
import type { MobileTelemetryConfig } from "./types";

export type MobileTelemetryEventName =
  "pwa_session_started" | "pwa_install_prompted" | "pwa_installed" | "mobile_quick_action";

const ALLOWED_MOBILE_EVENTS = new Set<string>([
  "pwa_session_started",
  "pwa_install_prompted",
  "pwa_installed",
  "mobile_quick_action",
]);

const ALLOWED_POSTHOG_EU_HOSTS = new Set<string>(["https://eu.i.posthog.com", "https://k.chefgroep.online"]);

const PII_KEY_FRAGMENTS = [
  "email",
  "useragent",
  "user_agent",
  "token",
  "secret",
  "password",
  "cookie",
  "authorization",
  "phone",
  "address",
  "ip",
  "userid",
  "user_id",
  "username",
  "subject",
  "person",
];

const INLINE_EMAIL_RE = /[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}/g;
const BEARER_RE = /\bBearer\s+[A-Za-z0-9._~+/-]+=*/gi;
const REDACTED = "[REDACTED]";

export interface ParsedEUSentryDSN {
  dsn: string;
  origin: string;
  publicKey: string;
  projectId: string;
  envelopeUrl: string;
}

export interface MobileTelemetryOptions {
  fetchImpl?: typeof globalThis.fetch;
  env?: BrowserEnvironmentLike;
  eventTarget?: Pick<Window, "addEventListener" | "removeEventListener">;
}

export interface MobileTelemetryController {
  readonly postHogEnabled: boolean;
  readonly sentryEnabled: boolean;
  captureEvent(name: MobileTelemetryEventName, properties?: Record<string, string | number | boolean>): void;
  captureException(err: unknown, extra?: { traceId?: string; action?: string }): void;
  attachWindowListeners(): () => void;
}

function isLoopbackHostname(hostname: string): boolean {
  const normalized = hostname.replace(/^\[|\]$/g, "").toLowerCase();
  return normalized === "localhost" || normalized === "127.0.0.1" || normalized === "::1";
}

function isEUSentryHostname(hostname: string): boolean {
  const lower = hostname.toLowerCase();
  return lower === "ingest.de.sentry.io" || lower.endsWith(".ingest.de.sentry.io") || lower.endsWith(".de.sentry.io");
}

export function validatePostHogEUHost(raw?: string): string | null {
  const candidate = (raw ?? "").trim() || "https://eu.i.posthog.com";
  let parsed: URL;
  try {
    parsed = new URL(candidate);
  } catch {
    return null;
  }
  if (parsed.username || parsed.password || parsed.search || parsed.hash) return null;
  if (parsed.pathname !== "" && parsed.pathname !== "/") return null;
  const origin = `${parsed.protocol}//${parsed.host}`.toLowerCase();
  if (parsed.protocol === "http:" && isLoopbackHostname(parsed.hostname)) {
    return origin;
  }
  if (parsed.protocol !== "https:") return null;
  return ALLOWED_POSTHOG_EU_HOSTS.has(origin) ? origin : null;
}

export function parseEUSentryDSN(raw?: string): ParsedEUSentryDSN | null {
  const trimmed = (raw ?? "").trim();
  if (!trimmed) return null;
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    return null;
  }
  if (!parsed.username || parsed.password || parsed.search || parsed.hash) return null;
  const projectId = parsed.pathname.replace(/^\/+|\/+$/g, "");
  if (!/^\d+$/.test(projectId)) return null;
  const origin = `${parsed.protocol}//${parsed.host}`.toLowerCase();
  const allowed =
    (parsed.protocol === "http:" && isLoopbackHostname(parsed.hostname)) ||
    (parsed.protocol === "https:" && isEUSentryHostname(parsed.hostname));
  if (!allowed) return null;
  return {
    dsn: trimmed,
    origin,
    publicKey: parsed.username,
    projectId,
    envelopeUrl: `${origin}/api/${projectId}/envelope/?sentry_key=${encodeURIComponent(parsed.username)}&sentry_version=7`,
  };
}

export function parseMobileTelemetryConfig(raw: unknown): MobileTelemetryConfig | undefined {
  if (!raw || typeof raw !== "object") return undefined;
  const rec = raw as Record<string, unknown>;
  const sentryDsn = typeof rec.sentry_dsn === "string" ? rec.sentry_dsn.trim() : undefined;
  const posthogKey = typeof rec.posthog_key === "string" ? rec.posthog_key.trim() : undefined;
  const posthogHost = typeof rec.posthog_host === "string" ? rec.posthog_host.trim() : undefined;
  const environment = typeof rec.environment === "string" ? rec.environment.trim() : undefined;
  const release = typeof rec.release === "string" ? rec.release.trim() : undefined;
  if (!sentryDsn && !posthogKey) return undefined;
  return {
    sentry_dsn: sentryDsn,
    posthog_key: posthogKey,
    posthog_host: posthogHost,
    environment,
    release,
  };
}

function scrubText(value: string): string {
  return value.replace(BEARER_RE, "Bearer [REDACTED]").replace(INLINE_EMAIL_RE, REDACTED);
}

function isSensitiveKey(key: string): boolean {
  const norm = key.toLowerCase().replace(/[^a-z0-9_]/g, "");
  if (norm === "ip" || norm === "name" || norm === "sub") return true;
  return PII_KEY_FRAGMENTS.some((frag) => norm.includes(frag));
}

function scrubProperties(input?: Record<string, string | number | boolean>): Record<string, string | number | boolean> {
  const out: Record<string, string | number | boolean> = {};
  if (!input) return out;
  for (const [k, v] of Object.entries(input)) {
    if (isSensitiveKey(k)) continue;
    out[k] = typeof v === "string" ? scrubText(v) : v;
  }
  return out;
}

function randomHex(byteLength: number): string {
  const bytes = new Uint8Array(byteLength);
  globalThis.crypto?.getRandomValues?.(bytes);
  let out = "";
  for (const b of bytes) {
    out += b.toString(16).padStart(2, "0");
  }
  return out;
}

function buildContextTags(ctx: OrchestraClientContext): Record<string, string> {
  const tags: Record<string, string> = {};
  if (ctx.displayMode) tags.display_mode = ctx.displayMode;
  if (ctx.viewportClass) tags.viewport_class = ctx.viewportClass;
  if (ctx.appVersion) tags.client_release = ctx.appVersion;
  return tags;
}

export function createMobileTelemetry(
  config?: MobileTelemetryConfig,
  options: MobileTelemetryOptions = {},
): MobileTelemetryController {
  const fetchImpl = options.fetchImpl ?? globalThis.fetch;
  const env = options.env ?? (globalThis as BrowserEnvironmentLike);
  const eventTarget = options.eventTarget ?? (typeof window !== "undefined" ? window : undefined);
  const release = config?.release?.trim() || MOBILE_APP_VERSION;
  const environment = config?.environment?.trim() || "production";

  const postHogKey = config?.posthog_key?.trim() || "";
  const postHogHost = postHogKey ? validatePostHogEUHost(config?.posthog_host) : null;
  const postHogEnabled = Boolean(postHogKey && postHogHost && typeof fetchImpl === "function");

  const sentryParsed = parseEUSentryDSN(config?.sentry_dsn);
  const sentryEnabled = Boolean(sentryParsed && typeof fetchImpl === "function");

  const sessionDistinctId = `pwa-anon-${randomHex(8)}`;

  function sendPostHog(name: MobileTelemetryEventName, properties?: Record<string, string | number | boolean>): void {
    if (!postHogEnabled || !postHogHost || !ALLOWED_MOBILE_EVENTS.has(name)) return;
    const ctx = getMobileClientContext(release, env);
    const payload = {
      api_key: postHogKey,
      event: name,
      distinct_id: sessionDistinctId,
      timestamp: new Date().toISOString(),
      properties: {
        ...scrubProperties(properties),
        display_mode: ctx.displayMode ?? "browser",
        viewport_class: ctx.viewportClass ?? "compact",
        app_version: ctx.appVersion ?? release,
        environment,
        $process_person_profile: false,
      },
    };
    try {
      void Promise.resolve(
        fetchImpl(`${postHogHost}/capture/`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify(payload),
          credentials: "omit",
          keepalive: true,
        }),
      ).catch(() => undefined);
    } catch {
      // Fail open on restricted or offline clients.
    }
  }

  function sendSentry(err: unknown, extra?: { traceId?: string; action?: string }): void {
    if (!sentryEnabled || !sentryParsed) return;
    const ctx = getMobileClientContext(release, env);
    const eventId = randomHex(16);
    const errorObj = err instanceof Error ? err : new Error(typeof err === "string" ? err : "Unhandled mobile error");
    const tags = buildContextTags(ctx);
    if (extra?.traceId) tags.trace_id = extra.traceId;
    if (extra?.action) tags.mobile_action = extra.action;

    const eventPayload = {
      event_id: eventId,
      timestamp: Math.floor(Date.now() / 1000),
      platform: "javascript",
      level: "error",
      release,
      environment,
      tags,
      exception: {
        values: [
          {
            type: scrubText(errorObj.name || "Error"),
            value: scrubText(errorObj.message || "Unhandled mobile error"),
          },
        ],
      },
    };
    const envelope = [
      JSON.stringify({ event_id: eventId, sent_at: new Date().toISOString(), dsn: sentryParsed.dsn }),
      JSON.stringify({ type: "event" }),
      JSON.stringify(eventPayload),
    ].join("\n");

    try {
      void Promise.resolve(
        fetchImpl(sentryParsed.envelopeUrl, {
          method: "POST",
          headers: { "content-type": "application/x-sentry-envelope" },
          body: envelope,
          credentials: "omit",
          keepalive: true,
        }),
      ).catch(() => undefined);
    } catch {
      // Fail open on restricted or offline clients.
    }
  }

  return {
    postHogEnabled,
    sentryEnabled,
    captureEvent: sendPostHog,
    captureException: sendSentry,
    attachWindowListeners(): () => void {
      if (!eventTarget) return () => undefined;
      const onBeforeInstallPrompt = () => sendPostHog("pwa_install_prompted");
      const onAppInstalled = () => sendPostHog("pwa_installed");
      const onError = (ev: Event) => {
        const errEv = ev as ErrorEvent;
        sendSentry(errEv.error ?? new Error(errEv.message || "Window error"));
      };
      const onUnhandledRejection = (ev: Event) => {
        const rejEv = ev as PromiseRejectionEvent;
        sendSentry(rejEv.reason ?? new Error("Unhandled promise rejection"));
      };
      eventTarget.addEventListener("beforeinstallprompt", onBeforeInstallPrompt);
      eventTarget.addEventListener("appinstalled", onAppInstalled);
      eventTarget.addEventListener("error", onError);
      eventTarget.addEventListener("unhandledrejection", onUnhandledRejection);
      return () => {
        eventTarget.removeEventListener("beforeinstallprompt", onBeforeInstallPrompt);
        eventTarget.removeEventListener("appinstalled", onAppInstalled);
        eventTarget.removeEventListener("error", onError);
        eventTarget.removeEventListener("unhandledrejection", onUnhandledRejection);
      };
    },
  };
}
