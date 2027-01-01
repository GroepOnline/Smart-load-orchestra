import assert from "node:assert/strict";
import { describe, it } from "node:test";
import {
  buildTelemetryWebSocketUrl,
  createTelemetryWebSocketClient,
  isCursorExpiredError,
  OrchestraClientError,
} from "../dist/index.js";

function createFakeSocket() {
  const listeners = new Map();
  let closed = false;
  return {
    addEventListener(type, fn) {
      if (!listeners.has(type)) listeners.set(type, new Set());
      listeners.get(type).add(fn);
    },
    removeEventListener(type, fn) {
      listeners.get(type)?.delete(fn);
    },
    close() {
      closed = true;
    },
    emit(type, event) {
      for (const fn of [...(listeners.get(type) ?? [])]) {
        fn(event);
      }
    },
    get isClosed() {
      return closed;
    },
  };
}

function createFakeVisibility(initial = "visible") {
  const listeners = new Set();
  let visibilityState = initial;
  return {
    get visibilityState() {
      return visibilityState;
    },
    addEventListener(type, fn) {
      if (type === "visibilitychange") listeners.add(fn);
    },
    removeEventListener(type, fn) {
      if (type === "visibilitychange") listeners.delete(fn);
    },
    setState(next) {
      visibilityState = next;
      for (const fn of [...listeners]) fn();
    },
    get listenerCount() {
      return listeners.size;
    },
  };
}

function createFakeTimers() {
  const scheduled = [];
  let nextId = 1;
  return {
    scheduled,
    setTimeoutFn(fn, delay) {
      const id = nextId++;
      const entry = { id, fn, delay, cleared: false };
      scheduled.push(entry);
      return id;
    },
    clearTimeoutFn(id) {
      const entry = scheduled.find((e) => e.id === id);
      if (entry) entry.cleared = true;
    },
    flushNext() {
      const entry = scheduled.find((e) => !e.cleared && !e.ran);
      if (!entry) return false;
      entry.ran = true;
      entry.fn();
      return true;
    },
  };
}

async function flushMicrotasks(rounds = 6) {
  for (let i = 0; i < rounds; i += 1) {
    await Promise.resolve();
  }
}

describe("telemetry WebSocket reconnect helper", () => {
  it("builds ws/wss URLs without leaking tickets into query strings", () => {
    assert.equal(buildTelemetryWebSocketUrl("https://api.example.com"), "wss://api.example.com/v1/telemetry/ws");
    assert.equal(
      buildTelemetryWebSocketUrl("http://127.0.0.1:8080", "evt_01JXYZ"),
      "ws://127.0.0.1:8080/v1/telemetry/ws?cursor=evt_01JXYZ",
    );
    assert.equal(isCursorExpiredError(new OrchestraClientError("orchestra_upstream_error", 410)), true);
    assert.equal(
      isCursorExpiredError(
        new OrchestraClientError("orchestra_upstream_error", 400, "expired", { problemCode: "ERR_CURSOR_EXPIRED" }),
      ),
      true,
    );
    assert.equal(isCursorExpiredError(new OrchestraClientError("orchestra_forbidden", 403)), false);
  });

  it("mints fresh single-use tickets per reconnect, uses Sec-WebSocket-Protocol, and backs off exponentially", async () => {
    const timers = createFakeTimers();
    const sockets = [];
    const dialCalls = [];
    const ticketKeys = [];
    let ticketSeq = 0;

    const client = {
      origin: "https://orchestra.example.com",
      async issueTelemetryTicket(opts) {
        ticketSeq += 1;
        ticketKeys.push(opts?.idempotencyKey);
        return {
          data: { ticket: `tok_${ticketSeq}`, expires_at: "2027-01-01T00:05:00Z" },
          token: "bearer",
        };
      },
      async getOverview() {
        return { data: { snapshot_cursor: "100", systems: 1, queued_jobs: 0, awaiting_approval_jobs: 0 }, token: "b" };
      },
      async listEvents() {
        return { data: { items: [] }, token: "b" };
      },
    };

    const events = [];
    const states = [];
    const wsClient = createTelemetryWebSocketClient({
      client,
      initialBackoffMs: 1000,
      maxBackoffMs: 4000,
      backoffFactor: 2,
      visibilityTarget: null,
      setTimeoutFn: timers.setTimeoutFn,
      clearTimeoutFn: timers.clearTimeoutFn,
      onEvent: (ev) => events.push(ev),
      onStateChange: (s) => states.push(s),
      webSocketFactory: (url, protocols) => {
        const sock = createFakeSocket();
        dialCalls.push({ url, protocols });
        sockets.push(sock);
        return sock;
      },
    });

    wsClient.start();
    await flushMicrotasks();

    assert.equal(dialCalls.length, 1);
    assert.equal(dialCalls[0].url, "wss://orchestra.example.com/v1/telemetry/ws");
    assert.ok(!dialCalls[0].url.includes("ticket"));
    assert.deepEqual(dialCalls[0].protocols, ["ticket.tok_1"]);

    // Open and receive an event with a cursor.
    sockets[0].emit("open");
    sockets[0].emit("message", { data: JSON.stringify({ id: "evt_100", type: "job.started" }) });
    assert.equal(wsClient.getCursor(), "evt_100");
    assert.equal(events.length, 1);

    // First disconnect after open -> schedules 1000ms backoff.
    sockets[0].emit("close");
    await flushMicrotasks();
    assert.equal(timers.scheduled.length, 1);
    assert.equal(timers.scheduled[0].delay, 1000);

    // Second attempt opens? No, closes immediately -> probes listEvents (200 ok) -> schedules 2000ms backoff.
    timers.flushNext();
    await flushMicrotasks();
    assert.equal(dialCalls.length, 2);
    assert.equal(dialCalls[1].url, "wss://orchestra.example.com/v1/telemetry/ws?cursor=evt_100");
    assert.deepEqual(dialCalls[1].protocols, ["ticket.tok_2"]);
    assert.notEqual(ticketKeys[0], ticketKeys[1]);

    sockets[1].emit("close");
    await flushMicrotasks();
    assert.equal(timers.scheduled.length, 2);
    assert.equal(timers.scheduled[1].delay, 2000);

    // Third attempt fails -> schedules 4000ms (capped at maxBackoffMs).
    timers.flushNext();
    await flushMicrotasks();
    sockets[2].emit("close");
    await flushMicrotasks();
    assert.equal(timers.scheduled.length, 3);
    assert.equal(timers.scheduled[2].delay, 4000);

    // Fourth attempt opens -> resets backoff to 1000ms.
    timers.flushNext();
    await flushMicrotasks();
    sockets[3].emit("open");
    sockets[3].emit("close");
    await flushMicrotasks();
    assert.equal(timers.scheduled.length, 4);
    assert.equal(timers.scheduled[3].delay, 1000);

    wsClient.stop();
    assert.equal(wsClient.getState(), "closed");
    assert.ok(states.includes("open"));
    assert.ok(states.includes("reconnecting"));
  });

  it("resumes immediately with a fresh ticket on visibilitychange after background suspension", async () => {
    const timers = createFakeTimers();
    const visibility = createFakeVisibility("visible");
    const sockets = [];
    const dialCalls = [];
    let ticketSeq = 0;

    const client = {
      origin: "https://orchestra.example.com",
      async issueTelemetryTicket() {
        ticketSeq += 1;
        return {
          data: { ticket: `vis_tok_${ticketSeq}`, expires_at: "2027-01-01T00:05:00Z" },
          token: "bearer",
        };
      },
      async getOverview() {
        return { data: { snapshot_cursor: "100", systems: 1, queued_jobs: 0, awaiting_approval_jobs: 0 }, token: "b" };
      },
      async listEvents() {
        return { data: { items: [] }, token: "b" };
      },
    };

    const wsClient = createTelemetryWebSocketClient({
      client,
      initialBackoffMs: 5000,
      maxBackoffMs: 30000,
      visibilityTarget: visibility,
      setTimeoutFn: timers.setTimeoutFn,
      clearTimeoutFn: timers.clearTimeoutFn,
      webSocketFactory: (url, protocols) => {
        const sock = createFakeSocket();
        dialCalls.push({ url, protocols });
        sockets.push(sock);
        return sock;
      },
    });

    wsClient.start();
    await flushMicrotasks();
    assert.equal(visibility.listenerCount, 1);
    sockets[0].emit("open");

    // Simulate iOS PWA backgrounding and returning to foreground.
    visibility.setState("hidden");
    visibility.setState("visible");
    await flushMicrotasks();

    assert.equal(sockets[0].isClosed, true);
    assert.equal(dialCalls.length, 2);
    assert.deepEqual(dialCalls[1].protocols, ["ticket.vis_tok_2"]);

    // Simulate disconnect entering backoff, then visibility becoming visible again cancels backoff timer immediately.
    sockets[1].emit("open");
    sockets[1].emit("close");
    await flushMicrotasks();
    assert.equal(timers.scheduled.length, 1);
    assert.equal(timers.scheduled[0].cleared, false);

    visibility.setState("visible");
    await flushMicrotasks();
    assert.equal(timers.scheduled[0].cleared, true);
    assert.equal(dialCalls.length, 3);
    assert.deepEqual(dialCalls[2].protocols, ["ticket.vis_tok_3"]);

    wsClient.stop();
    assert.equal(visibility.listenerCount, 0);
  });

  it("performs a full overview resync and clears expired cursor on HTTP 410 ERR_CURSOR_EXPIRED", async () => {
    const timers = createFakeTimers();
    const sockets = [];
    const dialCalls = [];
    const resyncedOverviews = [];
    let ticketSeq = 0;
    let listEventsCalls = 0;

    const overviewPayload = {
      snapshot_cursor: "1764586800000",
      systems: 3,
      queued_jobs: 4,
      awaiting_approval_jobs: 1,
      runner_status_counts: { online: 3, draining: 1, paused: 0, offline: 1, degraded: 0 },
      job_state_counts: { queued: 4, running: 2, failed_recent: 1 },
      active_leases: 2,
      pending_approvals: 1,
    };

    const client = {
      origin: "https://orchestra.example.com",
      async issueTelemetryTicket() {
        ticketSeq += 1;
        return {
          data: { ticket: `resync_tok_${ticketSeq}`, expires_at: "2027-01-01T00:05:00Z" },
          token: "bearer",
        };
      },
      async getOverview() {
        return { data: overviewPayload, token: "bearer" };
      },
      async listEvents() {
        listEventsCalls += 1;
        throw new OrchestraClientError("orchestra_upstream_error", 410, "cursor predates retained event history", {
          problemCode: "ERR_CURSOR_EXPIRED",
        });
      },
    };

    const wsClient = createTelemetryWebSocketClient({
      client,
      initialCursor: "evt_00000000000000000000000001",
      visibilityTarget: null,
      setTimeoutFn: timers.setTimeoutFn,
      clearTimeoutFn: timers.clearTimeoutFn,
      onOverviewResync: (ov) => resyncedOverviews.push(ov),
      webSocketFactory: (url, protocols) => {
        const sock = createFakeSocket();
        dialCalls.push({ url, protocols });
        sockets.push(sock);
        return sock;
      },
    });

    wsClient.start();
    await flushMicrotasks();

    assert.equal(dialCalls.length, 1);
    assert.equal(dialCalls[0].url, "wss://orchestra.example.com/v1/telemetry/ws?cursor=evt_00000000000000000000000001");

    // Pre-open socket close triggers listEvents cursor probe -> HTTP 410 ERR_CURSOR_EXPIRED -> getOverview resync.
    sockets[0].emit("close");
    await flushMicrotasks(12);

    assert.equal(listEventsCalls, 1);
    assert.equal(resyncedOverviews.length, 1);
    assert.deepEqual(resyncedOverviews[0], overviewPayload);
    assert.equal(wsClient.getCursor(), undefined);

    // Reconnects immediately with a fresh ticket and no expired cursor in URL.
    assert.equal(dialCalls.length, 2);
    assert.equal(dialCalls[1].url, "wss://orchestra.example.com/v1/telemetry/ws");
    assert.deepEqual(dialCalls[1].protocols, ["ticket.resync_tok_2"]);

    wsClient.stop();
  });
});
