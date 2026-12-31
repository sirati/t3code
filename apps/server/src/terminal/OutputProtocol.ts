import { ORCHESTRATION_V2_WS_METHODS } from "@t3tools/contracts/orchestrationV2";
import { WS_METHODS } from "@t3tools/contracts/rpc";
import type { TerminalAttachStreamEvent, TerminalEvent } from "@t3tools/contracts/terminal";
import { SOCKET_BYTE_WINDOWED_STREAMS } from "@t3tools/shared/socketFrameParts";
import type * as Arr from "effect/Array";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Latch from "effect/Latch";
import * as Stream from "effect/Stream";
import type * as RpcMessage from "effect/rpc/RpcMessage";
import type * as RpcServer from "effect/rpc/RpcServer";

const MAX_PENDING_CHUNKS = 8;
const MAX_PENDING_BYTES = 64 * 1024;
// A terminal window starts at MAX_PENDING_BYTES and grows with the link, up to these.
const MAX_WINDOW_CHUNKS = 64;
const MAX_WINDOW_BYTES = 1024 * 1024;
// The longest terminal output may queue on the link: other responses on the socket wait behind it.
const MAX_LINK_QUEUE_MS = 60;
// Cap total ackable stream traffic in flight per client across all open streams so concurrent
// subscribeThread/subscribeShell bursts cannot saturate TCP Send-Q and starve unary RPCs.
// Match MAX_WINDOW_CHUNKS / MAX_WINDOW_BYTES on healthy links so dynamic terminal windows can grow fully.
const MAX_CLIENT_PENDING_CHUNKS = MAX_WINDOW_CHUNKS;
const MAX_CLIENT_PENDING_BYTES = MAX_WINDOW_BYTES;
// Remote clients start at 512 KiB (high enough to saturate high-BDP 300ms fiber links) and only
// tighten to 128 KiB when excess delay above baseline RTT proves real congestion or packet loss.
const REMOTE_INITIAL_CLIENT_PENDING_BYTES = 512 * 1024;
const REMOTE_CONGESTED_CLIENT_PENDING_BYTES = 128 * 1024;
// Small unary replies (server.probe, dispatchCommand, thread.visit) always bypass stream pressure;
// bulk unary payloads (> 32 KiB, such as review.getDiffPreview or getArchivedShellSnapshot) share
// the client wire budget so they cannot trap interactive replies behind megabytes of queued frames.
const LARGE_UNARY_EXIT_THRESHOLD_BYTES = 32 * 1024;
const LARGE_CHUNK_LATENCY_SAMPLE_BYTES = 16 * 1024;
// Cap baseline propagation RTT used in excess-delay math so an initial stall cannot hide congestion.
const MAX_BASELINE_RTT_MS = 600;
const CONGESTION_EXCESS_DELAY_MS = 1_200;
const CONGESTION_ABSOLUTE_ACK_MS = 2_000;
const CONGESTION_INFLIGHT_MIN_STALL_MS = 2_000;
const RECOVERY_EXCESS_DELAY_MS = 400;
const RECOVERY_ABSOLUTE_ACK_MS = 1_500;
const WIDEN_EXCESS_DELAY_MS = 250;
const WIDEN_ABSOLUTE_ACK_MS = 1_000;
const MAX_ESTIMATE_STEPS = 32_768;
// Charge an envelope so tiny events cannot bypass the byte budget.
const EVENT_OVERHEAD = 128;
// Terminal output is small chunks, so its window also caps bytes (and stays 1-for-1 on Ack).
// The other streams window by count per stream and share the client-wide byte budget below.
// One ACK round trip per chunk stalls sync on high-latency links.
const COUNT_WINDOWED_STREAMS: ReadonlySet<string> = new Set([
  WS_METHODS.subscribeServerConfig,
  ORCHESTRATION_V2_WS_METHODS.subscribeShell,
  ORCHESTRATION_V2_WS_METHODS.subscribeThread,
]);

const byteLengthOf = (value: unknown) => (typeof value === "string" ? Buffer.byteLength(value) : 0);

// Fast bounded wire-size estimate that stops as soon as the client cap is reached, avoiding
// full JSON serialization of multi-MB snapshots while still bounding concurrent stream bursts.
function estimateChunkBytes(values: ReadonlyArray<unknown>, limit: number): number {
  let total = EVENT_OVERHEAD;
  let steps = 0;
  const stack: Array<unknown> = [values];
  while (stack.length > 0 && total < limit && steps < MAX_ESTIMATE_STEPS) {
    steps += 1;
    const current = stack.pop();
    if (current === null || current === undefined) {
      total += 4;
    } else if (typeof current === "string") {
      total += current.length + 2;
    } else if (typeof current === "number" || typeof current === "boolean") {
      total += 8;
    } else if (Array.isArray(current)) {
      total += 2;
      for (let index = current.length - 1; index >= 0; index--) {
        stack.push(current[index]);
      }
    } else if (typeof current === "object") {
      if (ArrayBuffer.isView(current)) {
        total += current.byteLength;
      } else {
        total += 2;
        const record = current as Record<string, unknown>;
        for (const key of Object.keys(record)) {
          total += key.length + 3;
          if (total >= limit) break;
          stack.push(record[key]);
        }
      }
    }
  }
  return Math.min(total, limit);
}

// Charges every variable-size field a terminal event can carry, so the byte
// budgets below cannot be bypassed by a large payload in an uncharged field.
const queuedSize = (event: TerminalEvent | TerminalAttachStreamEvent) =>
  EVENT_OVERHEAD +
  ("threadId" in event ? byteLengthOf(event.threadId) + byteLengthOf(event.terminalId) : 0) +
  (event.type === "output"
    ? byteLengthOf(event.data)
    : event.type === "error"
      ? byteLengthOf(event.message)
      : event.type === "activity"
        ? byteLengthOf(event.label)
        : event.type === "cleared"
          ? byteLengthOf(event.pendingControlSequence)
          : "snapshot" in event
            ? byteLengthOf(event.snapshot.threadId) +
              byteLengthOf(event.snapshot.terminalId) +
              byteLengthOf(event.snapshot.history) +
              byteLengthOf(event.snapshot.cwd) +
              byteLengthOf(event.snapshot.worktreePath) +
              byteLengthOf(event.snapshot.label) +
              byteLengthOf(event.snapshot.sessionGeneration)
            : 0);

// Byte-windowed streams carry TerminalAttachStreamEvent, whose encoded form is the
// event itself, so charge it like the output queue does instead of serializing twice.
const chunkSize = (values: ReadonlyArray<unknown>) =>
  values.reduce<number>(
    (total, value) => total + queuedSize(value as TerminalAttachStreamEvent),
    EVENT_OVERHEAD,
  );

interface Window {
  readonly requestId: string;
  readonly tag: string | undefined;
  readonly bytes: boolean;
  readonly ackBatch: number;
  /** Chunks without an Ack, oldest first, each with the bytes in flight once it was sent. */
  readonly sent: Array<{
    readonly size: number;
    readonly at: number;
    readonly sentAtNanos: bigint;
    readonly inFlight: number;
  }>;
  inFlight: number;
  limit: number;
  roundTrip: number;
  ackedAt: number;
  ackableCount: number;
  ackableBytes: number;
  waitingForClientAck: boolean;
}

interface PendingSyntheticAck {
  readonly requestId: string;
  readonly rawRequestId: Extract<
    RpcMessage.FromServerEncoded,
    { readonly _tag: "Chunk" }
  >["requestId"];
}

interface SendWaiter {
  readonly waiter: Deferred.Deferred<void>;
  readonly priority: number;
  readonly seq: number;
}

interface ClientState {
  readonly windows: Map<string, Window>;
  readonly requestTags: Map<string, string>;
  ackableChunks: number;
  ackableBytes: number;
  budgetBytes: number;
  slowLink: boolean;
  fastLinkConfirmed: boolean;
  minAckMs: number | undefined;
  readonly sendWaiters: Array<SendWaiter>;
  readonly ackWaiters: Array<PendingSyntheticAck>;
}

export interface ClientLinkProfile {
  readonly isRemoteClient: boolean;
  readonly isSlowLink: () => boolean;
  readonly shouldUseCompactSnapshots: () => boolean;
}

export function makeClientLinkProfile(isRemoteClient: boolean): {
  readonly profile: ClientLinkProfile;
  readonly update: (state: {
    readonly slowLink: boolean;
    readonly fastLinkConfirmed: boolean;
  }) => void;
} {
  let slowLink = false;
  return {
    profile: {
      isRemoteClient,
      isSlowLink: () => slowLink,
      // Only shrink initial snapshots when real congestion/loss is observed, never for healthy high-RTT fiber.
      shouldUseCompactSnapshots: () => isRemoteClient && slowLink,
    },
    update: (next) => {
      slowLink = next.slowLink;
    },
  };
}

const isFull = (window: Window) =>
  window.bytes
    ? window.sent.length >= MAX_WINDOW_CHUNKS || window.inFlight >= window.limit
    : window.sent.length >= MAX_PENDING_CHUNKS;

function recordSend(window: Window, size: number, nowNanos: bigint) {
  const now = Number(nowNanos) / 1e6;
  // The link can change while a terminal is quiet, so the next output measures it again.
  if (window.sent.length === 0 && now - window.ackedAt > MAX_LINK_QUEUE_MS) {
    window.limit = MAX_PENDING_BYTES;
    window.roundTrip = Infinity;
  }
  window.inFlight += size;
  window.sent.push({ size, at: now, sentAtNanos: nowNanos, inFlight: window.inFlight });
}

/**
 * The bytes in flight over the time until their Ack is a rate the link can carry. The window holds
 * that rate for one round trip, which keeps a distant client's link busy, and a queue of at most
 * another one, so a nearby client gets no more than it needs and a slow link does not fill up.
 */
function recordAck(window: Window, now: number) {
  const chunk = window.sent.shift();
  if (chunk === undefined) return undefined;
  window.inFlight -= chunk.size;
  window.ackedAt = now;
  const elapsed = Math.max(now - chunk.at, Number.EPSILON);
  window.roundTrip = Math.min(window.roundTrip, elapsed);
  const queue = Math.min(window.roundTrip, MAX_LINK_QUEUE_MS);
  const carried = (chunk.inFlight / elapsed) * (window.roundTrip + queue);
  const limit =
    carried > chunk.inFlight ? Math.max(window.limit, carried) : Math.min(window.limit, carried);
  window.limit = Math.min(MAX_WINDOW_BYTES, Math.max(MAX_PENDING_BYTES, limit));
  return chunk;
}

const millis = (clock: Clock.Clock) => Number(clock.monotonicTimeNanosUnsafe()) / 1e6;

export interface OutputWindowOptions {
  readonly ackWindow?: number;
  readonly maxClientPendingBytes?: number;
  readonly maxClientPendingChunks?: number;
  readonly isRemoteClient?: boolean;
  readonly onLinkStateChange?: (state: {
    readonly slowLink: boolean;
    readonly fastLinkConfirmed: boolean;
  }) => void;
}

const STREAM_PRIORITY_CONFIG = 0;
const STREAM_PRIORITY_SHELL = 1;
const STREAM_PRIORITY_THREAD = 2;
const STREAM_PRIORITY_BACKGROUND = 3;
const STREAM_PRIORITY_BULK_UNARY = 4;

function streamPriorityForTag(tag: string | undefined): number {
  if (tag === WS_METHODS.subscribeServerConfig) return STREAM_PRIORITY_CONFIG;
  if (tag === ORCHESTRATION_V2_WS_METHODS.subscribeShell) return STREAM_PRIORITY_SHELL;
  if (tag === ORCHESTRATION_V2_WS_METHODS.subscribeThread) return STREAM_PRIORITY_THREAD;
  return STREAM_PRIORITY_BACKGROUND;
}

export function withOutputWindow(
  protocol: RpcServer.Protocol["Service"],
  options?: OutputWindowOptions,
): RpcServer.Protocol["Service"] {
  // Keep at least two ack windows inside MAX_PENDING_CHUNKS so batching never stalls a stream.
  const ackWindow = Math.max(
    1,
    Math.min(Math.floor(options?.ackWindow ?? 1), Math.floor(MAX_PENDING_CHUNKS / 2)),
  );
  const maxClientPendingBytes = Math.max(
    MAX_PENDING_BYTES,
    Math.floor(options?.maxClientPendingBytes ?? MAX_CLIENT_PENDING_BYTES),
  );
  const maxClientPendingChunks = Math.max(
    MAX_PENDING_CHUNKS,
    Math.floor(options?.maxClientPendingChunks ?? MAX_CLIENT_PENDING_CHUNKS),
  );
  const isRemoteClient = options?.isRemoteClient === true;
  const initialClientPendingBytes = isRemoteClient
    ? Math.min(maxClientPendingBytes, REMOTE_INITIAL_CLIENT_PENDING_BYTES)
    : maxClientPendingBytes;
  // RpcServer drops a disconnected client before its streams exit, so their Exit never
  // reaches send; departed clients are pruned when a window opens instead.
  const clients = new Map<number, ClientState>();
  let receive: Parameters<RpcServer.Protocol["Service"]["run"]>[0];
  let nextWaiterSeq = 0;

  const getOrCreateClient = (clientId: number): ClientState => {
    let client = clients.get(clientId);
    if (!client) {
      client = {
        windows: new Map(),
        requestTags: new Map(),
        ackableChunks: 0,
        ackableBytes: 0,
        budgetBytes: initialClientPendingBytes,
        slowLink: false,
        fastLinkConfirmed: !isRemoteClient,
        minAckMs: undefined,
        sendWaiters: [],
        ackWaiters: [],
      };
      clients.set(clientId, client);
    }
    return client;
  };

  const notifyLinkState = (client: ClientState) => {
    options?.onLinkStateChange?.({
      slowLink: client.slowLink,
      fastLinkConfirmed: client.fastLinkConfirmed,
    });
  };

  const recordAckTiming = (client: ClientState, ackedBytes: number, elapsedMs: number) => {
    if (!isRemoteClient) return;
    if (!Number.isFinite(elapsedMs) || elapsedMs < 0) return;
    const prevSlow = client.slowLink;
    const prevFast = client.fastLinkConfirmed;
    if (client.minAckMs === undefined || elapsedMs < client.minAckMs) {
      client.minAckMs = elapsedMs;
    }
    const baselineRttMs = Math.min(client.minAckMs, MAX_BASELINE_RTT_MS);
    const excessDelayMs = Math.max(0, elapsedMs - baselineRttMs);
    if (excessDelayMs >= CONGESTION_EXCESS_DELAY_MS || elapsedMs >= CONGESTION_ABSOLUTE_ACK_MS) {
      client.slowLink = true;
      client.fastLinkConfirmed = false;
      client.budgetBytes = Math.min(maxClientPendingBytes, REMOTE_CONGESTED_CLIENT_PENDING_BYTES);
    } else if (
      ackedBytes >= LARGE_CHUNK_LATENCY_SAMPLE_BYTES &&
      excessDelayMs <= WIDEN_EXCESS_DELAY_MS &&
      elapsedMs <= WIDEN_ABSOLUTE_ACK_MS
    ) {
      client.slowLink = false;
      client.fastLinkConfirmed = true;
      client.budgetBytes = maxClientPendingBytes;
    } else if (
      client.slowLink &&
      excessDelayMs <= RECOVERY_EXCESS_DELAY_MS &&
      elapsedMs <= RECOVERY_ABSOLUTE_ACK_MS
    ) {
      client.slowLink = false;
      client.budgetBytes = Math.min(maxClientPendingBytes, REMOTE_INITIAL_CLIENT_PENDING_BYTES);
    }
    if (client.slowLink !== prevSlow || client.fastLinkConfirmed !== prevFast) {
      notifyLinkState(client);
    }
  };

  const checkInFlightStall = (client: ClientState, nowNanos: bigint) => {
    if (!isRemoteClient || client.slowLink || client.ackableBytes === 0) return;
    const baselineRttMs = Math.min(client.minAckMs ?? 0, MAX_BASELINE_RTT_MS);
    const stallThresholdMs = Math.max(CONGESTION_INFLIGHT_MIN_STALL_MS, baselineRttMs * 4);
    const thresholdNanos = BigInt(Math.round(stallThresholdMs)) * 1_000_000n;
    for (const window of client.windows.values()) {
      const oldest = window.sent[0]?.sentAtNanos;
      if (oldest !== undefined && nowNanos - oldest >= thresholdNanos) {
        client.slowLink = true;
        client.fastLinkConfirmed = false;
        client.budgetBytes = Math.min(maxClientPendingBytes, REMOTE_CONGESTED_CLIENT_PENDING_BYTES);
        notifyLinkState(client);
        return;
      }
    }
  };

  const windowFor = (clientId: number, requestId: string) =>
    clients.get(clientId)?.windows.get(requestId);

  const isClientFull = (client: ClientState) =>
    client.ackableChunks > 0 &&
    (client.ackableChunks >= maxClientPendingChunks || client.ackableBytes >= client.budgetBytes);

  const syncWindowAckable = (client: ClientState, window: Window) => {
    const nextCount = Math.floor(window.sent.length / window.ackBatch) * window.ackBatch;
    let nextBytes = 0;
    for (let index = 0; index < nextCount; index++) {
      nextBytes += window.sent[index]!.size;
    }
    client.ackableChunks += nextCount - window.ackableCount;
    client.ackableBytes += nextBytes - window.ackableBytes;
    window.ackableCount = nextCount;
    window.ackableBytes = nextBytes;
  };

  const takeNextSendWaiter = (client: ClientState): SendWaiter | undefined => {
    if (client.sendWaiters.length === 0) return undefined;
    let bestIndex = 0;
    let best = client.sendWaiters[0]!;
    for (let index = 1; index < client.sendWaiters.length; index++) {
      const candidate = client.sendWaiters[index]!;
      // Lower priority number wins; among waiting subscribeThread streams, prefer the newest
      // so a clicked thread jumps ahead of superseded sidebar hover prefetches.
      const better =
        candidate.priority < best.priority ||
        (candidate.priority === best.priority &&
          candidate.priority === STREAM_PRIORITY_THREAD &&
          candidate.seq > best.seq);
      if (better) {
        best = candidate;
        bestIndex = index;
      }
    }
    client.sendWaiters.splice(bestIndex, 1);
    return best;
  };

  const wakeSendWaiters = (client: ClientState) => {
    if (isClientFull(client)) return;
    const next = takeNextSendWaiter(client);
    if (next !== undefined) {
      Deferred.doneUnsafe(next.waiter, Exit.void);
    }
  };

  const drainClientWaiters = (clientId: number, client: ClientState): Effect.Effect<void> =>
    Effect.suspend(() => {
      if (isClientFull(client)) return Effect.void;
      if (client.sendWaiters.length > 0) {
        wakeSendWaiters(client);
        return Effect.void;
      }
      const released: Array<PendingSyntheticAck> = [];
      while (!isClientFull(client) && client.ackWaiters.length > 0) {
        const next = client.ackWaiters.shift()!;
        const window = client.windows.get(next.requestId);
        if (!window || !window.waitingForClientAck) continue;
        window.waitingForClientAck = false;
        if (!isFull(window)) {
          released.push(next);
          break;
        }
      }
      if (released.length === 0) return Effect.void;
      return Effect.forEach(
        released,
        (entry) =>
          receive(clientId, {
            _tag: "Ack",
            requestId: entry.rawRequestId,
          }),
        { discard: true },
      );
    });

  const removeWindow = (clientId: number, requestId: string): Effect.Effect<void> =>
    Effect.suspend(() => {
      const client = clients.get(clientId);
      if (!client) return Effect.void;
      client.requestTags.delete(requestId);
      const window = client.windows.get(requestId);
      if (!window) return Effect.void;
      client.ackableChunks -= window.ackableCount;
      client.ackableBytes -= window.ackableBytes;
      client.windows.delete(requestId);
      return drainClientWaiters(clientId, client);
    });

  const pruneDisconnected = Effect.fnUntraced(function* () {
    const connected = yield* protocol.clientIds;
    for (const [id, client] of clients) {
      if (!connected.has(id)) {
        clients.delete(id);
        while (client.sendWaiters.length > 0) {
          Deferred.doneUnsafe(client.sendWaiters.shift()!.waiter, Exit.void);
        }
      }
    }
  });

  const openWindow = Effect.fnUntraced(function* (
    clientId: number,
    requestId: string,
    bytes: boolean,
    tag?: string,
  ) {
    yield* pruneDisconnected();
    const client = getOrCreateClient(clientId);
    const resolvedTag = tag ?? client.requestTags.get(requestId);
    let window = client.windows.get(requestId);
    if (!window) {
      window = {
        requestId,
        tag: resolvedTag,
        bytes,
        ackBatch: bytes ? 1 : ackWindow,
        sent: [],
        inFlight: 0,
        limit: MAX_PENDING_BYTES,
        roundTrip: Infinity,
        ackedAt: 0,
        ackableCount: 0,
        ackableBytes: 0,
        waitingForClientAck: false,
      };
      client.windows.set(requestId, window);
    }
    return window;
  });

  const awaitClientBudget = (
    clientId: number,
    requestId: string,
    priority: number,
  ): Effect.Effect<void> =>
    Effect.clockWith((clock) => {
      const client = clients.get(clientId);
      if (!client) return Effect.void;
      checkInFlightStall(client, clock.monotonicTimeNanosUnsafe());
      if (!isClientFull(client)) return Effect.void;
      if (priority === STREAM_PRIORITY_CONFIG) return Effect.void;
      const window = client.windows.get(requestId);
      // Let a stream that has already started an ackWindow batch finish that batch so the client
      // receives enough chunks to emit its batched Ack (avoiding deadlock when ackWindow > 1).
      if (window !== undefined && window.sent.length > 0 && window.sent.length < window.ackBatch) {
        return Effect.void;
      }
      const entry: SendWaiter = {
        waiter: Deferred.makeUnsafe<void>(),
        priority,
        seq: ++nextWaiterSeq,
      };
      client.sendWaiters.push(entry);
      return Deferred.await(entry.waiter).pipe(
        Effect.onInterrupt(() =>
          Effect.sync(() => {
            const index = client.sendWaiters.indexOf(entry);
            if (index >= 0) client.sendWaiters.splice(index, 1);
          }),
        ),
        Effect.andThen(awaitClientBudget(clientId, requestId, priority)),
      );
    });

  return {
    ...protocol,
    run: (write) => {
      receive = write;
      return protocol.run((clientId, message) =>
        Effect.clockWith((clock) => {
          if (message._tag === "Request") {
            const requestId = String(message.id);
            const client = getOrCreateClient(clientId);
            client.requestTags.set(requestId, message.tag);
            const bytes = SOCKET_BYTE_WINDOWED_STREAMS.has(message.tag);
            if (bytes || COUNT_WINDOWED_STREAMS.has(message.tag)) {
              return openWindow(clientId, requestId, bytes, message.tag).pipe(
                Effect.andThen(write(clientId, message)),
              );
            }
          } else if (message._tag === "Interrupt") {
            return removeWindow(clientId, String(message.requestId)).pipe(
              Effect.andThen(write(clientId, message)),
            );
          } else if (message._tag === "Ack") {
            const requestId = String(message.requestId);
            const client = clients.get(clientId);
            const window = client?.windows.get(requestId);
            if (client && window) {
              const wasFull = isFull(window) || window.waitingForClientAck;
              const nowNanos = clock.monotonicTimeNanosUnsafe();
              // Byte-windowed streams stay 1-for-1 on Ack so large chunks cannot over-credit the cap.
              const removed = window.bytes
                ? (() => {
                    const chunk = recordAck(window, millis(clock));
                    return chunk === undefined ? [] : [chunk];
                  })()
                : window.sent.splice(0, window.ackBatch);
              if (!window.bytes) {
                for (const entry of removed) window.inFlight -= entry.size;
              }
              const oldest = removed[0];
              if (oldest !== undefined) {
                const ackedBytes = removed.reduce((total, entry) => total + entry.size, 0);
                const elapsedMs = Number(nowNanos - oldest.sentAtNanos) / 1_000_000;
                recordAckTiming(client, ackedBytes, elapsedMs);
              }
              syncWindowAckable(client, window);
              const stillStreamFull = isFull(window);
              if (wasFull && !stillStreamFull) {
                if (!isClientFull(client)) {
                  window.waitingForClientAck = false;
                  return write(clientId, message).pipe(
                    Effect.andThen(drainClientWaiters(clientId, client)),
                  );
                }
                if (!window.waitingForClientAck) {
                  window.waitingForClientAck = true;
                  client.ackWaiters.push({ requestId, rawRequestId: message.requestId });
                }
              }
              return drainClientWaiters(clientId, client);
            }
          }
          return write(clientId, message);
        }),
      );
    },
    send: (clientId, response, transferables) =>
      Effect.clockWith((clock) => {
        const sendNow = () => protocol.send(clientId, response, transferables);
        if (response._tag === "Exit") {
          const requestId = String(response.requestId);
          const hadWindow = windowFor(clientId, requestId) !== undefined;
          const isBulkUnaryExit =
            !hadWindow &&
            estimateChunkBytes([response.exit], LARGE_UNARY_EXIT_THRESHOLD_BYTES + 1) >
              LARGE_UNARY_EXIT_THRESHOLD_BYTES;
          if (isBulkUnaryExit) {
            return awaitClientBudget(clientId, requestId, STREAM_PRIORITY_BULK_UNARY).pipe(
              Effect.andThen(removeWindow(clientId, requestId)),
              Effect.andThen(sendNow()),
            );
          }
          // Small unary replies (server.probe, dispatchCommand) and stream exits always bypass stream backpressure.
          return removeWindow(clientId, requestId).pipe(Effect.andThen(sendNow()));
        }
        if (response._tag === "Chunk") {
          const requestId = String(response.requestId);
          const sendChunkWithWindow = (window: Window) =>
            awaitClientBudget(clientId, requestId, streamPriorityForTag(window.tag)).pipe(
              Effect.andThen(
                Effect.clockWith((sendClock) => {
                  const client = getOrCreateClient(clientId);
                  const size = window.bytes
                    ? chunkSize(response.values)
                    : estimateChunkBytes(response.values, maxClientPendingBytes);
                  recordSend(window, size, sendClock.monotonicTimeNanosUnsafe());
                  syncWindowAckable(client, window);
                  const needsBatchCompletion = window.sent.length < window.ackBatch;
                  const canAutoAck =
                    !isFull(window) && (needsBatchCompletion || !isClientFull(client));
                  const shouldQueueAck =
                    !isFull(window) && !needsBatchCompletion && isClientFull(client);
                  if (shouldQueueAck && !window.waitingForClientAck) {
                    window.waitingForClientAck = true;
                    client.ackWaiters.push({ requestId, rawRequestId: response.requestId });
                  }
                  const afterSend = canAutoAck
                    ? receive(clientId, {
                        _tag: "Ack",
                        requestId: response.requestId,
                      }).pipe(Effect.andThen(drainClientWaiters(clientId, client)))
                    : drainClientWaiters(clientId, client);
                  return sendNow().pipe(Effect.andThen(afterSend));
                }),
              ),
            );
          const window = windowFor(clientId, requestId);
          if (window) {
            return sendChunkWithWindow(window);
          }
          // When windowed Acks are negotiated, lazily count-window every stream so clients
          // can batch Acks uniformly without stalling on unwindowed 1-chunk streams.
          if (ackWindow > 1) {
            return openWindow(clientId, requestId, false).pipe(Effect.flatMap(sendChunkWithWindow));
          }
          // Unwindowed streams (e.g. VCS subscriptions with ackWindow=1) still respect the
          // client-wide wire cap so they cannot pile up behind concurrent thread streams.
          const tag = clients.get(clientId)?.requestTags.get(requestId);
          return awaitClientBudget(clientId, requestId, streamPriorityForTag(tag)).pipe(
            Effect.andThen(sendNow()),
          );
        }
        // Keep clock referenced cleanly when other tags pass through.
        void clock;
        return sendNow();
      }),
  };
}

const MAX_QUEUED_OUTPUT = 8 * 1024 * 1024;
// Output arriving within this window after an emission coalesces into one event, keeping
// idle keystroke echo immediate while cutting per-chunk JSON framing during bursts.
const OUTPUT_WINDOW_NANOS = 10_000_000n;

function coalesceBatch<A extends TerminalEvent | TerminalAttachStreamEvent>(
  batch: [A, ...A[]],
): Arr.NonEmptyReadonlyArray<A> {
  if (batch.length === 1) return batch;
  const coalesced: A[] = [];
  let index = 0;
  while (index < batch.length) {
    const first = batch[index]!;
    if (first.type !== "output") {
      coalesced.push(first);
      index += 1;
      continue;
    }
    let end = index + 1;
    while (end < batch.length) {
      const candidate = batch[end]!;
      if (
        candidate.type !== "output" ||
        candidate.threadId !== first.threadId ||
        candidate.terminalId !== first.terminalId
      ) {
        break;
      }
      end += 1;
    }
    if (end === index + 1) {
      coalesced.push(first);
    } else {
      const chunks: string[] = [];
      let sequence = first.sequence;
      for (let cursor = index; cursor < end; cursor += 1) {
        const entry = batch[cursor]!;
        if (entry.type === "output") {
          chunks.push(entry.data);
          if (entry.sequence !== undefined) {
            sequence = entry.sequence;
          }
        }
      }
      coalesced.push({
        ...first,
        data: chunks.join(""),
        ...(sequence !== undefined ? { sequence } : {}),
      } as A);
    }
    index = end;
  }
  return coalesced as [A, ...A[]];
}

type Listener<A> = (event: A) => Effect.Effect<void>;
// Acquisition must register cleanup synchronously with installing the listener.
type Subscribe<A, E> = (
  listener: Listener<A>,
  registerCleanup: (stop: () => void) => void,
) => Effect.Effect<() => void, E>;

export function terminalOutputStream<A extends TerminalEvent | TerminalAttachStreamEvent, E>(
  subscribe: Subscribe<A, E>,
  resync?: Subscribe<A, E>,
  maxQueued = MAX_QUEUED_OUTPUT,
): Stream.Stream<A, E> {
  return Stream.unwrap(
    Effect.gen(function* () {
      const clock = yield* Clock.Clock;
      const ready = yield* Latch.make();
      let pending: Array<A | undefined> = [];
      let sizes: number[] = [];
      let head = 0;
      let queued = 0;
      // Pending events other than output; any of them flushes the window early.
      let lifecycle = 0;
      let deadline = 0n;
      let overflowed = false;
      let subscription = 0;
      let unsubscribe: (() => void) | null = null;
      const release = () => {
        subscription += 1;
        unsubscribe?.();
        unsubscribe = null;
        pending = [];
        sizes = [];
        head = 0;
        queued = 0;
        lifecycle = 0;
      };
      const urgent = () => lifecycle > 0 || queued >= MAX_PENDING_BYTES;
      yield* Effect.addFinalizer(() => Effect.sync(release));

      const listen = (from: Subscribe<A, E>) =>
        Effect.suspend(() => {
          const id = ++subscription;
          return from(
            (event) =>
              Effect.sync(() => {
                if (id !== subscription) return;
                const wasEmpty = head === pending.length;
                const size = queuedSize(event);
                pending.push(event);
                sizes.push(size);
                queued += size;
                if (event.type !== "output") lifecycle += 1;
                // A single snapshot must fit even when history fills the budget.
                if (queued - sizes[head]! > maxQueued) {
                  release();
                  overflowed = true;
                }
                // The current or next pull handles the pending output deadline.
                if (wasEmpty || overflowed || urgent()) ready.openUnsafe();
              }),
            (stop) => {
              // Overflow or cancellation may invalidate acquisition before registration.
              if (id === subscription) unsubscribe = stop;
              else stop();
            },
          ).pipe(
            Effect.asVoid,
            Effect.onError(() => Effect.sync(release)),
          );
        });

      const take = () => {
        const event = pending[head]!;
        pending[head] = undefined;
        head += 1;
        if (event.type !== "output") lifecycle -= 1;
        return event;
      };
      const takeBatch = (): Arr.NonEmptyReadonlyArray<A> => {
        let bytes = sizes[head]!;
        const batch: [A, ...A[]] = [take()];
        while (head < pending.length && bytes + sizes[head]! <= MAX_PENDING_BYTES) {
          bytes += sizes[head]!;
          batch.push(take());
        }
        queued -= bytes;
        if (head * 2 >= pending.length) {
          pending = pending.slice(head);
          sizes = sizes.slice(head);
          head = 0;
        }
        return coalesceBatch(batch);
      };

      const pull: Effect.Effect<Arr.NonEmptyReadonlyArray<A>, E | Cause.Done> = Effect.suspend(
        () => {
          if (overflowed) {
            overflowed = false;
            return resync ? listen(resync).pipe(Effect.andThen(pull)) : Cause.done();
          }
          ready.closeUnsafe();
          if (head === pending.length) return ready.await.pipe(Effect.andThen(pull));
          const now = clock.monotonicTimeNanosUnsafe();
          if (now >= deadline || urgent()) {
            deadline = now + OUTPUT_WINDOW_NANOS;
            return Effect.succeed(takeBatch());
          }
          return Effect.raceFirst(ready.await, Effect.sleep(Duration.nanos(deadline - now))).pipe(
            Effect.andThen(pull),
          );
        },
      );

      yield* listen(subscribe);
      return Stream.fromPull(Effect.succeed(pull));
    }),
  );
}
