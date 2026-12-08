import {
  ORCHESTRATION_V2_WS_METHODS,
  type TerminalAttachStreamEvent,
  type TerminalEvent,
  WS_METHODS,
} from "@t3tools/contracts";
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
import type { RpcMessage, RpcServer } from "effect/rpc";

const MAX_PENDING_CHUNKS = 8;
const MAX_PENDING_BYTES = 64 * 1024;
// Cap total ackable stream traffic in flight per client across all open streams so concurrent
// subscribeThread/subscribeShell bursts cannot saturate TCP Send-Q and starve unary RPCs.
const MAX_CLIENT_PENDING_CHUNKS = 16;
const MAX_CLIENT_PENDING_BYTES = 768 * 1024;
const MAX_ESTIMATE_STEPS = 32_768;
// Charge an envelope so tiny events cannot bypass the byte budget.
const EVENT_OVERHEAD = 128;
const isFull = (window: Window) =>
  window.sizes.length >= MAX_PENDING_CHUNKS ||
  (window.bytes && window.sizes.reduce((total, size) => total + size, 0) >= MAX_PENDING_BYTES);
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
  readonly bytes: boolean;
  readonly ackBatch: number;
  readonly sizes: number[];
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

interface ClientState {
  readonly windows: Map<string, Window>;
  ackableChunks: number;
  ackableBytes: number;
  readonly sendWaiters: Array<Deferred.Deferred<void>>;
  readonly ackWaiters: Array<PendingSyntheticAck>;
}

export interface OutputWindowOptions {
  readonly ackWindow?: number;
  readonly maxClientPendingBytes?: number;
  readonly maxClientPendingChunks?: number;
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
  // RpcServer drops a disconnected client before its streams exit, so their Exit never
  // reaches send; departed clients are pruned when a window opens instead.
  const clients = new Map<number, ClientState>();
  let receive: Parameters<RpcServer.Protocol["Service"]["run"]>[0];

  const getOrCreateClient = (clientId: number): ClientState => {
    let client = clients.get(clientId);
    if (!client) {
      client = {
        windows: new Map(),
        ackableChunks: 0,
        ackableBytes: 0,
        sendWaiters: [],
        ackWaiters: [],
      };
      clients.set(clientId, client);
    }
    return client;
  };

  const windowFor = (clientId: number, requestId: string) =>
    clients.get(clientId)?.windows.get(requestId);

  const isClientFull = (client: ClientState) =>
    client.ackableChunks > 0 &&
    (client.ackableChunks >= maxClientPendingChunks ||
      client.ackableBytes >= maxClientPendingBytes);

  const syncWindowAckable = (client: ClientState, window: Window) => {
    const nextCount = Math.floor(window.sizes.length / window.ackBatch) * window.ackBatch;
    let nextBytes = 0;
    for (let index = 0; index < nextCount; index++) {
      nextBytes += window.sizes[index]!;
    }
    client.ackableChunks += nextCount - window.ackableCount;
    client.ackableBytes += nextBytes - window.ackableBytes;
    window.ackableCount = nextCount;
    window.ackableBytes = nextBytes;
  };

  const wakeSendWaiters = (client: ClientState) => {
    if (isClientFull(client)) return;
    while (client.sendWaiters.length > 0) {
      const waiter = client.sendWaiters.shift()!;
      Deferred.doneUnsafe(waiter, Exit.void);
      // Wake one sender at a time so FIFO fairness holds; if budget remains, its send or next ack wakes the next.
      break;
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
          Deferred.doneUnsafe(client.sendWaiters.shift()!, Exit.void);
        }
      }
    }
  });

  const openWindow = Effect.fnUntraced(function* (
    clientId: number,
    requestId: string,
    bytes: boolean,
  ) {
    yield* pruneDisconnected();
    const client = getOrCreateClient(clientId);
    let window = client.windows.get(requestId);
    if (!window) {
      window = {
        requestId,
        bytes,
        ackBatch: bytes ? 1 : ackWindow,
        sizes: [],
        ackableCount: 0,
        ackableBytes: 0,
        waitingForClientAck: false,
      };
      client.windows.set(requestId, window);
    }
    return window;
  });

  const awaitClientBudget = (clientId: number, requestId: string): Effect.Effect<void> =>
    Effect.suspend(() => {
      const client = clients.get(clientId);
      if (!client || !isClientFull(client)) return Effect.void;
      const window = client.windows.get(requestId);
      // Let a stream that has already started an ackWindow batch finish that batch so the client
      // receives enough chunks to emit its batched Ack (avoiding deadlock when ackWindow > 1).
      if (
        window !== undefined &&
        window.sizes.length > 0 &&
        window.sizes.length < window.ackBatch
      ) {
        return Effect.void;
      }
      const waiter = Deferred.makeUnsafe<void>();
      client.sendWaiters.push(waiter);
      return Deferred.await(waiter).pipe(
        Effect.onInterrupt(() =>
          Effect.sync(() => {
            const index = client.sendWaiters.indexOf(waiter);
            if (index >= 0) client.sendWaiters.splice(index, 1);
          }),
        ),
        Effect.andThen(awaitClientBudget(clientId, requestId)),
      );
    });

  return {
    ...protocol,
    run: (write) => {
      receive = write;
      return protocol.run((clientId, message) =>
        Effect.suspend(() => {
          if (message._tag === "Request") {
            const bytes = SOCKET_BYTE_WINDOWED_STREAMS.has(message.tag);
            if (bytes || COUNT_WINDOWED_STREAMS.has(message.tag)) {
              return openWindow(clientId, String(message.id), bytes).pipe(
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
              // Byte-windowed streams stay 1-for-1 on Ack so large chunks cannot over-credit the 64 KiB cap.
              window.sizes.splice(0, window.ackBatch);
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
      Effect.suspend(() => {
        const sendNow = () => protocol.send(clientId, response, transferables);
        if (response._tag === "Exit") {
          // Unary replies and stream exits always bypass stream backpressure.
          return removeWindow(clientId, String(response.requestId)).pipe(Effect.andThen(sendNow()));
        }
        if (response._tag === "Chunk") {
          const requestId = String(response.requestId);
          const sendChunkWithWindow = (window: Window) =>
            awaitClientBudget(clientId, requestId).pipe(
              Effect.andThen(
                Effect.suspend(() => {
                  const client = getOrCreateClient(clientId);
                  const size = window.bytes
                    ? chunkSize(response.values)
                    : estimateChunkBytes(response.values, maxClientPendingBytes);
                  window.sizes.push(size);
                  syncWindowAckable(client, window);
                  const needsBatchCompletion = window.sizes.length < window.ackBatch;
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
          return awaitClientBudget(clientId, requestId).pipe(Effect.andThen(sendNow()));
        }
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
