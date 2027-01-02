import {
  CLIENT_CONTEXT_HEADER,
  generateTraceparent,
  parseDPoPNonceChallenge,
  TELEMETRY_OPERATIONS,
} from "@groeponline/orchestra-sdk";
import type { MobileApiClient } from "./api";
import type { StreamMode, TelemetryEvent } from "./types";

export interface TelemetryStreamCallbacks {
  onModeChange: (mode: StreamMode) => void;
  onEvent: (event: TelemetryEvent) => void;
}

export interface TelemetryStreamController {
  start(): void;
  stop(): void;
}

const MIN_BACKOFF_MS = 1500;
const MAX_BACKOFF_MS = 15000;

export function createTelemetryStream(
  api: MobileApiClient,
  callbacks: TelemetryStreamCallbacks,
): TelemetryStreamController {
  let stopped = true;
  let controller: AbortController | null = null;
  let socket: WebSocket | null = null;
  let retryTimer: ReturnType<typeof setTimeout> | null = null;
  let backoffMs = MIN_BACKOFF_MS;
  let lastCursor = "";
  let dpopNonce: string | undefined;

  function clearHandles() {
    if (retryTimer) {
      clearTimeout(retryTimer);
      retryTimer = null;
    }
    if (controller) {
      controller.abort();
      controller = null;
    }
    if (socket) {
      socket.close();
      socket = null;
    }
  }

  function scheduleReconnect() {
    if (stopped) return;
    if (typeof navigator !== "undefined" && navigator.onLine === false) {
      callbacks.onModeChange("offline");
      return;
    }
    callbacks.onModeChange("reconnecting");
    const delay = backoffMs;
    backoffMs = Math.min(MAX_BACKOFF_MS, Math.round(backoffMs * 1.8));
    retryTimer = setTimeout(() => {
      retryTimer = null;
      void connectSseOrWs();
    }, delay);
  }

  async function openSseResponse(fullUrl: string, signal: AbortSignal): Promise<Response | null> {
    const fetchImpl = api.getFetchImpl();
    let refreshedOnce = false;
    let nonceRetried = false;

    for (let attempt = 0; attempt < 3; attempt += 1) {
      const auth = await api.getAuthHeaders("GET", fullUrl, dpopNonce);
      if (!auth) return null;

      const headers: Record<string, string> = {
        Accept: "text/event-stream",
        Authorization: auth.authorization,
        traceparent: generateTraceparent(true),
      };
      const clientCtx = api.getClientContextHeader();
      if (clientCtx) {
        headers[CLIENT_CONTEXT_HEADER] = clientCtx;
      }
      if (auth.dpopProof) {
        headers.DPoP = auth.dpopProof;
      }

      const res = await fetchImpl(fullUrl, {
        method: "GET",
        headers,
        signal,
      });

      const serverNonce = res.headers?.get("dpop-nonce")?.trim();
      if (serverNonce) {
        dpopNonce = serverNonce;
      }

      if (res.status !== 401) {
        return res;
      }

      const challengeNonce = parseDPoPNonceChallenge(
        res.headers?.get("www-authenticate") ?? null,
        res.headers?.get("dpop-nonce") ?? null,
      );
      if (challengeNonce && !nonceRetried) {
        dpopNonce = challengeNonce;
        nonceRetried = true;
        continue;
      }

      if (auth.tokenType === "DPoP" && !refreshedOnce) {
        api.invalidateAccessToken(auth.token);
        refreshedOnce = true;
        nonceRetried = false;
        continue;
      }

      return res;
    }

    return null;
  }

  async function connectSse(): Promise<boolean> {
    if (!api.hasAuth()) return false;
    controller = new AbortController();
    const qs = lastCursor ? `?cursor=${encodeURIComponent(lastCursor)}` : "";
    const fullUrl = `${api.getOrigin()}${TELEMETRY_OPERATIONS.StreamEvents.path}${qs}`;
    const res = await openSseResponse(fullUrl, controller.signal);
    if (!res?.ok || !res.body) {
      return false;
    }
    backoffMs = MIN_BACKOFF_MS;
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

  async function connectWsFallback(): Promise<boolean> {
    if (typeof WebSocket === "undefined" || !api.hasAuth()) return false;
    try {
      const issued = await api.issueWsTicket();
      const proto = globalThis.location?.protocol === "https:" ? "wss:" : "ws:";
      const host = globalThis.location?.host ?? "127.0.0.1:8080";
      const params = new URLSearchParams({ ticket: issued.ticket });
      if (lastCursor) params.set("cursor", lastCursor);
      const wsUrl = `${proto}//${host}${TELEMETRY_OPERATIONS.OpenTelemetryChannel.path}?${params.toString()}`;
      return await new Promise<boolean>((resolve) => {
        let opened = false;
        socket = new WebSocket(wsUrl);
        socket.addEventListener("open", () => {
          opened = true;
          backoffMs = MIN_BACKOFF_MS;
          callbacks.onModeChange("ws");
        });
        socket.addEventListener("message", (msg) => {
          try {
            const parsed = JSON.parse(String(msg.data)) as TelemetryEvent;
            if (parsed.id) lastCursor = parsed.id;
            callbacks.onEvent(parsed);
          } catch {
            callbacks.onEvent({ type: "telemetry.ws" });
          }
        });
        socket.addEventListener("close", () => {
          socket = null;
          resolve(opened);
        });
        socket.addEventListener("error", () => {
          socket?.close();
        });
      });
    } catch {
      return false;
    }
  }

  async function connectSseOrWs() {
    if (stopped) return;
    if (!api.hasAuth()) {
      callbacks.onModeChange("offline");
      return;
    }
    try {
      const sseOk = await connectSse();
      if (!sseOk && !stopped) {
        await connectWsFallback();
      }
    } catch {
      if (!stopped) {
        await connectWsFallback();
      }
    }
    if (!stopped) scheduleReconnect();
  }

  const handleOnline = () => {
    if (stopped) return;
    backoffMs = MIN_BACKOFF_MS;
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
