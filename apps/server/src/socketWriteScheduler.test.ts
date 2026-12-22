import { assert, describe, it } from "@effect/vitest";
import { joinSocketFrameParts } from "@t3tools/shared/socketFrameParts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Socket from "effect/socket/Socket";

import { withPrioritySocketWriter } from "./socketWriteScheduler.ts";

describe("socketWriteScheduler", () => {
  const makeControlledSocket = () => {
    const written: Array<string | Uint8Array | Socket.CloseEvent> = [];
    const gates: Array<Deferred.Deferred<void>> = [];
    let gateWrites = false;

    const socket = Socket.make({
      reader: Effect.succeed({
        upgrade: () => Effect.void,
        pull: Effect.never,
      }),
      writer: Effect.succeed({
        write: (chunk) =>
          Effect.gen(function* () {
            if (gateWrites) {
              const gate = yield* Deferred.make<void>();
              gates.push(gate);
              yield* Deferred.await(gate);
            }
            written.push(chunk);
          }),
        writeAll: (chunks) =>
          Effect.forEach(
            chunks,
            (chunk) =>
              Effect.sync(() => {
                written.push(chunk);
              }),
            { discard: true },
          ),
      }),
    });

    return {
      socket,
      written,
      gates,
      setGated: (value: boolean) => {
        gateWrites = value;
      },
    };
  };

  it.effect(
    "lets small control/RPC frames preempt queued bulk frames and drops interrupted bulk frames before write",
    () =>
      Effect.gen(function* () {
        const { socket, written, gates, setGated } = makeControlledSocket();
        setGated(true);
        const scheduled = withPrioritySocketWriter(socket, {
          splitFrames: true,
          interleavedParts: false,
          priorityThresholdBytes: 128,
          partBytes: 256,
        });
        const writer = yield* scheduled.writer;

        const bulk1 = `{"id":"bulk-1","data":"${"a".repeat(200)}"}`;
        const bulk2 = `{"id":"bulk-2","data":"${"b".repeat(200)}"}`;
        const bulk3 = `{"id":"bulk-3","data":"${"c".repeat(200)}"}`;
        const probe = '{"_tag":"Exit","requestId":"probe"}';

        const f1 = yield* writer.write(bulk1).pipe(Effect.forkChild({ startImmediately: true }));
        const f2 = yield* writer.write(bulk2).pipe(Effect.forkChild({ startImmediately: true }));
        const f3 = yield* writer.write(bulk3).pipe(Effect.forkChild({ startImmediately: true }));
        yield* Effect.yieldNow;

        // bulk1 is now blocked on the first gate; cancel bulk2 and enqueue high-priority probe.
        yield* Fiber.interrupt(f2);
        const fProbe = yield* writer
          .write(probe)
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* Effect.yieldNow;

        setGated(false);
        for (const gate of gates) yield* Deferred.succeed(gate, undefined);

        yield* Fiber.join(f1);
        yield* Fiber.join(fProbe);
        yield* Fiber.join(f3);

        // bulk1 completed first, then probe preempted bulk3, and cancelled bulk2 never hit the wire.
        assert.equal(written[0], bulk1);
        assert.equal(written[1], probe);
        assert.equal(written[2], bulk3);
        assert.equal(written.length, 3);
      }).pipe(Effect.scoped),
  );

  it.effect(
    "interleaves high-priority frames mid-split-frame when framePartsV2 is negotiated",
    () =>
      Effect.gen(function* () {
        const { socket, written, gates, setGated } = makeControlledSocket();
        setGated(true);
        const scheduled = withPrioritySocketWriter(socket, {
          splitFrames: true,
          interleavedParts: true,
          priorityThresholdBytes: 128,
          partBytes: 256,
        });
        const writer = yield* scheduled.writer;

        const bulk = `{"id":"huge","data":"${"x".repeat(900)}"}`;
        const probe = '{"_tag":"Exit","requestId":"probe-mid"}';

        const fBulk = yield* writer.write(bulk).pipe(Effect.forkChild({ startImmediately: true }));
        yield* Effect.yieldNow;
        assert.equal(gates.length, 1);

        // Enqueue probe while bulk part 0 is in flight; probe must land BEFORE bulk finishes!
        const fProbe = yield* writer
          .write(probe)
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* Effect.yieldNow;

        setGated(false);
        yield* Deferred.succeed(gates[0]!, undefined);
        yield* Fiber.join(fProbe);
        yield* Fiber.join(fBulk);

        const probeIndex = written.indexOf(probe);
        assert.isAbove(probeIndex, 0);
        assert.isBelow(probeIndex, written.length - 1);

        // Verify joinSocketFrameParts reassembles both cleanly without corruption.
        let pulled = false;
        const replaySocket = Socket.make({
          reader: Effect.succeed({
            upgrade: () => Effect.void,
            pull: Effect.suspend(() => {
              if (pulled) {
                return Effect.fail(
                  new Socket.SocketError({
                    reason: new Socket.SocketCloseError({ code: 1000 }),
                  }),
                );
              }
              pulled = true;
              return Effect.succeed(written as unknown as [string, ...string[]]);
            }),
          }),
          writer: Effect.succeed({
            write: () => Effect.void,
            writeAll: () => Effect.void,
          }),
        });
        const reader = yield* joinSocketFrameParts(replaySocket).reader;
        const decoded = yield* reader.pull;
        assert.include(decoded, probe);
        assert.equal(decoded[decoded.length - 1], bulk);
      }).pipe(Effect.scoped),
  );
});
