import type {
  OrchestraClientContext,
  OrchestraDisplayMode,
  OrchestraViewportClass,
} from "@groeponline/orchestra-sdk";

export const MOBILE_APP_VERSION = "0.1.0";

const DISPLAY_MODE_QUERIES: ReadonlyArray<{ query: string; mode: OrchestraDisplayMode }> = [
  { query: "(display-mode: window-controls-overlay)", mode: "window-controls-overlay" },
  { query: "(display-mode: fullscreen)", mode: "fullscreen" },
  { query: "(display-mode: standalone)", mode: "standalone" },
  { query: "(display-mode: minimal-ui)", mode: "minimal-ui" },
];

export interface BrowserEnvironmentLike {
  matchMedia?: (query: string) => { matches: boolean };
  innerWidth?: number;
  navigator?: { standalone?: boolean };
}

export function detectDisplayMode(env: BrowserEnvironmentLike = globalThis as BrowserEnvironmentLike): OrchestraDisplayMode {
  try {
    if (typeof env.matchMedia === "function") {
      for (const entry of DISPLAY_MODE_QUERIES) {
        if (env.matchMedia(entry.query)?.matches) {
          return entry.mode;
        }
      }
    }
    if (env.navigator?.standalone === true) {
      return "standalone";
    }
  } catch {
    // Fall back safely in restricted browser contexts.
  }
  return "browser";
}

export function detectViewportClass(env: BrowserEnvironmentLike = globalThis as BrowserEnvironmentLike): OrchestraViewportClass {
  const width = typeof env.innerWidth === "number" && Number.isFinite(env.innerWidth) ? env.innerWidth : 0;
  if (width > 0 && width < 600) return "compact";
  if (width >= 600 && width < 1024) return "medium";
  if (width >= 1024) return "expanded";
  return "compact";
}

export function getMobileClientContext(
  appVersion?: string,
  env: BrowserEnvironmentLike = globalThis as BrowserEnvironmentLike,
): OrchestraClientContext {
  const release = typeof appVersion === "string" && appVersion.trim().length > 0
    ? appVersion.trim()
    : MOBILE_APP_VERSION;
  return {
    displayMode: detectDisplayMode(env),
    viewportClass: detectViewportClass(env),
    appVersion: release,
  };
}
