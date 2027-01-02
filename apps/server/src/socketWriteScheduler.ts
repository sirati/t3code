import {
  SOCKET_FRAME_PART_BYTES,
  splitSocketFrame,
  splitSocketFrameV2,
} from "@t3tools/shared/socketFrameParts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Latch from "effect/Latch";
import * as Socket from "effect/socket/Socket";

const DEFAULT_PRIORITY_THRESHOLD_BYTES = 16 * 1024;
// Smaller parts on slow links with v2 framing let control/unary frames preempt every ~3 KiB deflated.
const SLOW_LINK_V2_PART_BYTES = 16 * 1024;

export interface PrioritySocketWriterOptions {
  readonly splitFrames: boolean;
  readonly interleavedParts?: boolean;
  readonly priorityThresholdBytes?: number;
  readonly partBytes?: number;
  readonly isSlowLink?: () => boolean;
}

type WriteChunk = string | Uint8Array | Socket.CloseEvent;

interface QueuedWrite {
  readonly chunk: WriteChunk;
  readonly done: Deferred.Deferred<void, Socket.SocketError>;
  cancelled: boolean;
  started: boolean;
}

const closedSocketError = () =>
  new Socket.SocketError({
    reason: new Socket.SocketCloseError({ code: 1000 }),
  });

/** Two-lane WebSocket writer: small/control frames preempt bulk frames, and framePartsV2 preempts mid-split. */
export function withPrioritySocketWriter(
  socket: Socket.Socket,
  options: PrioritySocketWriterOptions,
): Socket.Socket {
  const priorityThresholdBytes = options.priorityThresholdBytes ?? DEFAULT_PRIORITY_THRESHOLD_BYTES;
  const partBytes = options.partBytes ?? SOCKET_FRAME_PART_BYTES;
  const interleavedParts = options.splitFrames && options.interleavedParts === true;

  return Socket.make({
    reader: socket.reader,
    writer: Effect.gen(function* () {
      const rawWriter = yield* socket.writer;
      const ready = yield* Latch.make(false);
      const highQueue: Array<QueuedWrite> = [];
      const bulkQueue: Array<QueuedWrite> = [];
      let terminalError: Socket.SocketError | undefined;

      const failAll = (error: Socket.SocketError) => {
        if (terminalError === undefined) terminalError = error;
        while (highQueue.length > 0) {
          Deferred.doneUnsafe(highQueue.shift()!.done, Exit.fail(terminalError));
        }
        while (bulkQueue.length > 0) {
          Deferred.doneUnsafe(bulkQueue.shift()!.done, Exit.fail(terminalError));
        }
      };

      const writeRaw = (chunk: WriteChunk): Effect.Effect<void, Socket.SocketError> =>
        rawWriter.write(chunk).pipe(
          Effect.tapError((error) =>
            Effect.sync(() => {
              failAll(error);
            }),
          ),
        );

      const drainHighQueue: Effect.Effect<void, Socket.SocketError> = Effect.gen(function* () {
        while (highQueue.length > 0) {
          const entry = highQueue.shift()!;
          if (entry.cancelled) continue;
          entry.started = true;
          const result = yield* Effect.exit(writeRaw(entry.chunk));
          if (Exit.isFailure(result)) {
            Deferred.doneUnsafe(entry.done, result);
            return yield* Effect.failCause(result.cause);
          }
          Deferred.doneUnsafe(entry.done, Exit.void);
        }
      });

      const writeBulkEntry = Effect.fnUntraced(function* (entry: QueuedWrite) {
        const chunk = entry.chunk;
        if (!options.splitFrames || typeof chunk !== "string") {
          yield* writeRaw(chunk);
          return;
        }
        if (interleavedParts) {
          const effectivePartBytes = options.isSlowLink?.()
            ? Math.min(partBytes, SLOW_LINK_V2_PART_BYTES)
            : partBytes;
          const parts = splitSocketFrameV2(chunk, effectivePartBytes);
          for (let index = 0; index < parts.length; index++) {
            if (index > 0) {
              yield* drainHighQueue;
            }
            yield* writeRaw(parts[index]!);
            if (index + 1 < parts.length) {
              yield* Effect.yieldNow;
            }
          }
          return;
        }
        // V1 split frames use an unprefixed final part, so keep parts of one frame contiguous
        // while still yielding the event loop between parts.
        const parts = splitSocketFrame(chunk, partBytes);
        for (let index = 0; index < parts.length; index++) {
          yield* writeRaw(parts[index]!);
          if (index + 1 < parts.length) {
            yield* Effect.yieldNow;
          }
        }
      });

      const pump = Effect.gen(function* () {
        for (;;) {
          if (highQueue.length === 0 && bulkQueue.length === 0) {
            ready.closeUnsafe();
            if (highQueue.length === 0 && bulkQueue.length === 0) {
              yield* ready.await;
            }
          }
          yield* drainHighQueue;
          if (bulkQueue.length === 0) continue;
          const entry = bulkQueue.shift()!;
          if (entry.cancelled) continue;
          entry.started = true;
          const result = yield* Effect.exit(writeBulkEntry(entry));
          if (Exit.isFailure(result)) {
            Deferred.doneUnsafe(entry.done, result);
            return yield* Effect.failCause(result.cause);
          }
          Deferred.doneUnsafe(entry.done, Exit.void);
        }
      }).pipe(Effect.ignore);

      yield* Effect.forkScoped(pump);
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          failAll(closedSocketError());
        }),
      );

      const enqueue = (chunk: WriteChunk): Effect.Effect<void, Socket.SocketError> =>
        Effect.suspend(() => {
          if (terminalError !== undefined) return Effect.fail(terminalError);
          const isBulk = typeof chunk === "string" && chunk.length > priorityThresholdBytes;
          const queue = isBulk ? bulkQueue : highQueue;
          const entry: QueuedWrite = {
            chunk,
            done: Deferred.makeUnsafe<void, Socket.SocketError>(),
            cancelled: false,
            started: false,
          };
          queue.push(entry);
          ready.openUnsafe();
          return Deferred.await(entry.done).pipe(
            Effect.onInterrupt(() =>
              Effect.sync(() => {
                entry.cancelled = true;
                if (!entry.started) {
                  const index = queue.indexOf(entry);
                  if (index >= 0) queue.splice(index, 1);
                }
              }),
            ),
          );
        });

      return {
        write: enqueue,
        writeAll: (chunks) => Effect.forEach(chunks, enqueue, { discard: true }),
      };
    }),
  });
}
