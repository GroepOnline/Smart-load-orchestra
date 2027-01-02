import { OrchestraClientError } from "./errors.js";
import { TELEMETRY_OPERATIONS } from "./generated-telemetry.js";
import type { OrchestraClient } from "./index.js";

export interface TelemetryRunnerStatusCounts {
  online: number;
  draining: number;
  paused: number;
  offline: number;
  degraded: number;
}

export interface TelemetryJobStateCounts {
  queued: number;
  running: number;
  failed_recent: number;
}

export interface OverviewCacheTelemetry {
  hits: number;
  misses: number;
  remote_hits: number;
  remote_misses: number;
  remote_download_bytes: number;
  remote_upload_bytes: number;
  hit_rate?: number;
  sample_attempts?: number;
}

export interface TelemetryOverview {
  snapshot_cursor: string;
  systems: number;
  queued_jobs: number;
  awaiting_approval_jobs: number;
  runner_status_counts?: TelemetryRunnerStatusCounts;
  job_state_counts?: TelemetryJobStateCounts;
  active_leases?: number;
  pending_approvals?: number;
  cache_telemetry?: OverviewCacheTelemetry;
  active_sidecars?: number;
}

export interface TelemetryTicket {
  ticket: string;
  expires_at: string;
}

export interface TelemetryStreamEvent {
  id?: string;
  type?: string;
  created_at?: string;
  data?: Record<string, unknown>;
  [key: string]: unknown;
}

export type TelemetryReconnectState = "idle" | "connecting" | "open" | "reconnecting" | "resyncing" | "closed";

export interface WebSocketLike {
  readonly readyState?: number;
  addEventListener(type: string, listener: (event: unknown) => void): void;
  removeEventListener?(type: string, listener: (event: unknown) => void): void;
  close(code?: number, reason?: string): void;
}

export type WebSocketFactory = (url: string, protocols: string[]) => WebSocketLike;

export interface VisibilityTarget {
  readonly visibilityState?: string;
  addEventListener(type: "visibilitychange", listener: () => void): void;
  removeEventListener(type: "visibilitychange", listener: () => void): void;
}

export interface TelemetryWebSocketClientOptions {
  client: Pick<OrchestraClient, "origin" | "issueTelemetryTicket" | "getOverview" | "listEvents">;
  initialCursor?: string;
  onEvent?: (event: TelemetryStreamEvent) => void;
  onOverviewResync?: (overview: TelemetryOverview) => void;
  onStateChange?: (state: TelemetryReconnectState) => void;
  onError?: (error: unknown) => void;
  initialBackoffMs?: number;
  maxBackoffMs?: number;
  backoffFactor?: number;
  webSocketFactory?: WebSocketFactory;
  visibilityTarget?: VisibilityTarget | null;
  setTimeoutFn?: typeof globalThis.setTimeout;
  clearTimeoutFn?: typeof globalThis.clearTimeout;
  makeIdempotencyKey?: () => string;
}

export interface TelemetryWebSocketClient {
  start(): void;
  stop(): void;
  reconnectNow(): void;
  getCursor(): string | undefined;
  getState(): TelemetryReconnectState;
}

export const DEFAULT_WS_INITIAL_BACKOFF_MS = 1000;
export const DEFAULT_WS_MAX_BACKOFF_MS = 30000;
export const DEFAULT_WS_BACKOFF_FACTOR = 2;

const CURSOR_EXPIRED_CODE = "ERR_CURSOR_EXPIRED";

export function isCursorExpiredError(error: unknown): boolean {
  if (error instanceof OrchestraClientError) {
    return (
      error.status === 410 || error.problemCode === CURSOR_EXPIRED_CODE || error.problem?.code === CURSOR_EXPIRED_CODE
    );
  }
  if (error && typeof error === "object") {
    const record = error as Record<string, unknown>;
    if (record.status === 410) return true;
    if (record.problemCode === CURSOR_EXPIRED_CODE || record.code === CURSOR_EXPIRED_CODE) return true;
  }
  return false;
}

export function buildTelemetryWebSocketUrl(origin: string, cursor?: string): string {
  let parsed: URL;
  try {
    parsed = new URL(origin);
  } catch {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 503, "Invalid telemetry WebSocket origin");
  }
  if (parsed.protocol === "https:") {
    parsed.protocol = "wss:";
  } else if (parsed.protocol === "http:") {
    parsed.protocol = "ws:";
  } else if (parsed.protocol !== "wss:" && parsed.protocol !== "ws:") {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 503, "Unsupported telemetry WebSocket protocol");
  }
  parsed.pathname = TELEMETRY_OPERATIONS.OpenTelemetryChannel.path;
  parsed.search = "";
  parsed.hash = "";
  if (cursor && cursor.length > 0) {
    parsed.searchParams.set("cursor", cursor);
  }
  return parsed.toString();
}

function defaultWebSocketFactory(url: string, protocols: string[]): WebSocketLike {
  if (typeof globalThis.WebSocket !== "function") {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 503, "WebSocket is not available in this runtime");
  }
  return new globalThis.WebSocket(url, protocols);
}

function defaultVisibilityTarget(): VisibilityTarget | null {
  if (typeof globalThis.document !== "undefined" && typeof globalThis.document.addEventListener === "function") {
    return globalThis.document;
  }
  return null;
}

function extractMessagePayload(event: unknown): string | undefined {
  if (typeof event === "string") return event;
  if (event && typeof event === "object" && "data" in event) {
    const data = (event as { data?: unknown }).data;
    if (typeof data === "string") return data;
  }
  return undefined;
}

export function createTelemetryWebSocketClient(options: TelemetryWebSocketClientOptions): TelemetryWebSocketClient {
  const {
    client,
    onEvent,
    onOverviewResync,
    onStateChange,
    onError,
    initialBackoffMs = DEFAULT_WS_INITIAL_BACKOFF_MS,
    maxBackoffMs = DEFAULT_WS_MAX_BACKOFF_MS,
    backoffFactor = DEFAULT_WS_BACKOFF_FACTOR,
    webSocketFactory = defaultWebSocketFactory,
    visibilityTarget = defaultVisibilityTarget(),
    setTimeoutFn = globalThis.setTimeout.bind(globalThis),
    clearTimeoutFn = globalThis.clearTimeout.bind(globalThis),
  } = options;

  if (!Number.isFinite(initialBackoffMs) || initialBackoffMs < 1) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 400, "initialBackoffMs must be >= 1");
  }
  if (!Number.isFinite(maxBackoffMs) || maxBackoffMs < initialBackoffMs) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 400, "maxBackoffMs must be >= initialBackoffMs");
  }
  if (!Number.isFinite(backoffFactor) || backoffFactor < 1) {
    throw new OrchestraClientError("orchestra_invalid_endpoint", 400, "backoffFactor must be >= 1");
  }

  let keyCounter = 0;
  const makeIdempotencyKey =
    options.makeIdempotencyKey ??
    (() => {
      keyCounter += 1;
      return globalThis.crypto?.randomUUID?.() ?? `ws-ticket-${Date.now()}-${keyCounter}`;
    });

  let state: TelemetryReconnectState = "idle";
  let cursor: string | undefined = options.initialCursor?.trim() || undefined;
  let stopped = true;
  let wasHidden = false;
  let generation = 0;
  let currentBackoffMs = initialBackoffMs;
  let activeSocket: WebSocketLike | null = null;
  let reconnectTimer: ReturnType<typeof setTimeout> | null = null;

  function setState(next: TelemetryReconnectState): void {
    if (state === next) return;
    state = next;
    onStateChange?.(next);
  }

  function clearReconnectTimer(): void {
    if (reconnectTimer !== null) {
      clearTimeoutFn(reconnectTimer);
      reconnectTimer = null;
    }
  }

  function teardownSocket(): void {
    const sock = activeSocket;
    activeSocket = null;
    if (sock) {
      try {
        sock.close(1000, "client reconnect");
      } catch {
        // Ignore close errors on already-closed sockets.
      }
    }
  }

  function scheduleReconnect(attemptGen: number): void {
    if (stopped || attemptGen !== generation) return;
    clearReconnectTimer();
    setState("reconnecting");
    const delay = currentBackoffMs;
    currentBackoffMs = Math.min(maxBackoffMs, Math.round(currentBackoffMs * backoffFactor));
    reconnectTimer = setTimeoutFn(() => {
      reconnectTimer = null;
      if (stopped || attemptGen !== generation) return;
      void connect(attemptGen);
    }, delay);
  }

  async function resyncFromOverview(attemptGen: number): Promise<void> {
    if (stopped || attemptGen !== generation) return;
    setState("resyncing");
    try {
      const { data: overview } = await client.getOverview<TelemetryOverview>();
      if (stopped || attemptGen !== generation) return;
      cursor = undefined;
      currentBackoffMs = initialBackoffMs;
      onOverviewResync?.(overview);
      void connect(attemptGen);
    } catch (error) {
      if (stopped || attemptGen !== generation) return;
      onError?.(error);
      scheduleReconnect(attemptGen);
    }
  }

  async function probeCursorExpired(attemptGen: number): Promise<boolean> {
    if (!cursor) return false;
    try {
      await client.listEvents({ query: { cursor, limit: 1 } });
      return false;
    } catch (error) {
      if (stopped || attemptGen !== generation) return false;
      if (isCursorExpiredError(error)) {
        await resyncFromOverview(attemptGen);
        return true;
      }
      onError?.(error);
      return false;
    }
  }

  async function connect(attemptGen: number): Promise<void> {
    if (stopped || attemptGen !== generation) return;
    clearReconnectTimer();
    teardownSocket();
    setState("connecting");

    let ticket: string;
    try {
      const issued = await client.issueTelemetryTicket<TelemetryTicket>({
        idempotencyKey: makeIdempotencyKey(),
      });
      if (stopped || attemptGen !== generation) return;
      if (!issued.data || typeof issued.data.ticket !== "string" || issued.data.ticket.length === 0) {
        throw new OrchestraClientError("orchestra_malformed_response", 503, "Missing WebSocket ticket");
      }
      ticket = issued.data.ticket;
    } catch (error) {
      if (stopped || attemptGen !== generation) return;
      if (isCursorExpiredError(error)) {
        await resyncFromOverview(attemptGen);
        return;
      }
      onError?.(error);
      scheduleReconnect(attemptGen);
      return;
    }

    const wsUrl = buildTelemetryWebSocketUrl(client.origin, cursor);
    let socket: WebSocketLike;
    try {
      socket = webSocketFactory(wsUrl, [`ticket.${ticket}`]);
    } catch (error) {
      if (stopped || attemptGen !== generation) return;
      if (isCursorExpiredError(error)) {
        await resyncFromOverview(attemptGen);
        return;
      }
      onError?.(error);
      scheduleReconnect(attemptGen);
      return;
    }

    if (stopped || attemptGen !== generation) {
      try {
        socket.close(1000, "superseded");
      } catch {
        // Ignore close errors.
      }
      return;
    }

    activeSocket = socket;
    let opened = false;
    let closed = false;

    socket.addEventListener("open", () => {
      if (stopped || attemptGen !== generation || activeSocket !== socket) return;
      opened = true;
      currentBackoffMs = initialBackoffMs;
      setState("open");
    });

    socket.addEventListener("message", (event) => {
      if (stopped || attemptGen !== generation || activeSocket !== socket) return;
      const raw = extractMessagePayload(event);
      if (!raw) return;
      try {
        const parsed = JSON.parse(raw) as TelemetryStreamEvent;
        if (parsed && typeof parsed === "object" && typeof parsed.id === "string" && parsed.id.length > 0) {
          cursor = parsed.id;
        }
        onEvent?.(parsed);
      } catch (error) {
        onError?.(error);
      }
    });

    const handleClose = () => {
      if (closed || stopped || attemptGen !== generation || activeSocket !== socket) return;
      closed = true;
      activeSocket = null;
      if (!opened && cursor) {
        void probeCursorExpired(attemptGen).then((resynced) => {
          if (!resynced) {
            scheduleReconnect(attemptGen);
          }
        });
        return;
      }
      scheduleReconnect(attemptGen);
    };

    socket.addEventListener("error", (event) => {
      if (stopped || attemptGen !== generation || activeSocket !== socket) return;
      onError?.(event);
      try {
        socket.close(1006, "socket error");
      } catch {
        // Ignore close errors.
      }
      handleClose();
    });

    socket.addEventListener("close", handleClose);
  }

  function reconnectNow(): void {
    if (stopped) return;
    generation += 1;
    currentBackoffMs = initialBackoffMs;
    clearReconnectTimer();
    teardownSocket();
    void connect(generation);
  }

  const handleVisibilityChange = () => {
    if (stopped || !visibilityTarget) return;
    if (visibilityTarget.visibilityState === "hidden") {
      wasHidden = true;
      return;
    }
    if (visibilityTarget.visibilityState === "visible" && (wasHidden || state !== "open")) {
      wasHidden = false;
      reconnectNow();
    }
  };

  return {
    start() {
      if (!stopped) return;
      stopped = false;
      wasHidden = visibilityTarget?.visibilityState === "hidden";
      generation += 1;
      currentBackoffMs = initialBackoffMs;
      visibilityTarget?.addEventListener("visibilitychange", handleVisibilityChange);
      void connect(generation);
    },
    stop() {
      if (stopped) return;
      stopped = true;
      generation += 1;
      visibilityTarget?.removeEventListener("visibilitychange", handleVisibilityChange);
      clearReconnectTimer();
      teardownSocket();
      setState("closed");
    },
    reconnectNow,
    getCursor: () => cursor,
    getState: () => state,
  };
}
