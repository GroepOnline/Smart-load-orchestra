import {
  createTelemetryWebSocketClient,
  TELEMETRY_OPERATIONS,
  type TelemetryReconnectState,
  type TelemetryWebSocketClient,
  type VisibilityTarget,
  type WebSocketFactory,
} from "@groeponline/orchestra-sdk";
import type { MobileApiClient } from "./api";
import type { StreamMode, TelemetryEvent, TelemetryOverview } from "./types";

export interface TelemetryStreamCallbacks {
  onModeChange: (mode: StreamMode) => void;
  onEvent: (event: TelemetryEvent) => void;
  onOverviewResync?: (overview: TelemetryOverview) => void;
}

export interface TelemetryStreamOptions {
  initialCursor?: string;
  webSocketFactory?: WebSocketFactory;
  visibilityTarget?: VisibilityTarget | null;
  initialBackoffMs?: number;
  maxBackoffMs?: number;
}

export interface TelemetryStreamController {
  start(): void;
  stop(): void;
}

const MIN_BACKOFF_MS = 1500;
const MAX_BACKOFF_MS = 15000;

function isNavigatorOffline(): boolean {
  return typeof navigator !== "undefined" && navigator.onLine === false;
}

function mapWsStateToStreamMode(state: TelemetryReconnectState): StreamMode {
  switch (state) {
    case "open":
      return "ws";
    case "connecting":
    case "reconnecting":
    case "resyncing":
      return isNavigatorOffline() ? "offline" : "reconnecting";
    case "idle":
    case "closed":
      return "offline";
  }
}

export function createTelemetryStream(
  api: MobileApiClient,
  callbacks: TelemetryStreamCallbacks,
  options?: TelemetryStreamOptions,
): TelemetryStreamController {
  let stopped = true;
  let controller: AbortController | null = null;
  let wsClient: TelemetryWebSocketClient | null = null;
  let retryTimer: ReturnType<typeof setTimeout> | null = null;
  let backoffMs = options?.initialBackoffMs ?? MIN_BACKOFF_MS;
  let lastCursor = options?.initialCursor?.trim() ?? "";

  function clearHandles() {
    if (retryTimer) {
      clearTimeout(retryTimer);
      retryTimer = null;
    }
    if (controller) {
      controller.abort();
      controller = null;
    }
    if (wsClient) {
      const active = wsClient;
      wsClient = null;
      active.stop();
    }
  }

  function scheduleReconnect() {
    if (stopped) return;
    if (isNavigatorOffline()) {
      callbacks.onModeChange("offline");
      return;
    }
    callbacks.onModeChange("reconnecting");
    const delay = backoffMs;
    const maxBackoff = options?.maxBackoffMs ?? MAX_BACKOFF_MS;
    backoffMs = Math.min(maxBackoff, Math.round(backoffMs * 1.8));
    retryTimer = setTimeout(() => {
      retryTimer = null;
      void connectSseOrWs();
    }, delay);
  }

  async function connectSse(): Promise<boolean> {
    if (!api.hasAuth()) return false;
    controller = new AbortController();
    const { response: res } = await api
      .getTelemetryClient()
      .requestResponse("GET", TELEMETRY_OPERATIONS.StreamEvents.path, {
        query: lastCursor ? { cursor: lastCursor } : undefined,
        headers: { Accept: "text/event-stream" },
        signal: controller.signal,
        timeoutMs: null,
      });
    if (!res.ok || !res.body) {
      return false;
    }
    backoffMs = options?.initialBackoffMs ?? MIN_BACKOFF_MS;
    callbacks.onModeChange("sse");

    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    while (!stopped) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      const blocks = buffer.split("\n\n");
      buffer = blocks.pop() ?? "";
      for (const block of blocks) {
        const dataLines = block
          .split("\n")
          .filter((l) => l.startsWith("data:"))
          .map((l) => l.slice(5).trim());
        const idLine = block.split("\n").find((l) => l.startsWith("id:"));
        if (idLine) lastCursor = idLine.slice(3).trim();
        if (dataLines.length > 0) {
          try {
            const parsed = JSON.parse(dataLines.join("\n")) as TelemetryEvent;
            if (parsed.id) lastCursor = parsed.id;
            callbacks.onEvent(parsed);
          } catch {
            callbacks.onEvent({ type: "telemetry.ping" });
          }
        }
      }
    }
    return true;
  }

  function startWsFallback(): boolean {
    if (stopped || !api.hasAuth()) return false;
    if (!options?.webSocketFactory && typeof WebSocket === "undefined") {
      return false;
    }
    const clientInstance = createTelemetryWebSocketClient({
      client: api.getTelemetryClient(),
      initialCursor: lastCursor || undefined,
      initialBackoffMs: options?.initialBackoffMs ?? MIN_BACKOFF_MS,
      maxBackoffMs: options?.maxBackoffMs ?? MAX_BACKOFF_MS,
      webSocketFactory: options?.webSocketFactory,
      visibilityTarget: options?.visibilityTarget,
      onEvent: (event) => {
        if (stopped || wsClient !== clientInstance) return;
        if (event.id) lastCursor = event.id;
        callbacks.onEvent(event);
      },
      onOverviewResync: (overview) => {
        if (stopped || wsClient !== clientInstance) return;
        lastCursor = overview.snapshot_cursor || "";
        callbacks.onOverviewResync?.(overview);
      },
      onStateChange: (state) => {
        if (stopped || wsClient !== clientInstance) return;
        callbacks.onModeChange(mapWsStateToStreamMode(state));
      },
    });
    wsClient = clientInstance;
    clientInstance.start();
    return true;
  }

  async function connectSseOrWs() {
    if (stopped) return;
    if (!api.hasAuth()) {
      callbacks.onModeChange("offline");
      return;
    }
    try {
      const sseOk = await connectSse();
      if (!sseOk && !stopped && startWsFallback()) {
        return;
      }
    } catch {
      if (!stopped && startWsFallback()) {
        return;
      }
    }
    if (!stopped) scheduleReconnect();
  }

  const handleOnline = () => {
    if (stopped) return;
    backoffMs = options?.initialBackoffMs ?? MIN_BACKOFF_MS;
    clearHandles();
    void connectSseOrWs();
  };

  const handleOffline = () => {
    clearHandles();
    callbacks.onModeChange("offline");
  };

  return {
    start() {
      stopped = false;
      globalThis.addEventListener?.("online", handleOnline);
      globalThis.addEventListener?.("offline", handleOffline);
      void connectSseOrWs();
    },
    stop() {
      stopped = true;
      globalThis.removeEventListener?.("online", handleOnline);
      globalThis.removeEventListener?.("offline", handleOffline);
      clearHandles();
    },
  };
}
