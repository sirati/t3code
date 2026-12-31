import * as NodeHttpPlatform from "@effect/platform-node/NodeHttpPlatform";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { AuthTerminalOperateScope, AuthTerminalReadScope } from "@t3tools/contracts/auth";
import {
  T3_BULK_COMPRESSION_HEADER,
  T3_BULK_PRIORITY_HEADER,
  T3_TRANSPORT_CLASS_HEADER,
} from "@t3tools/contracts/quicTransport";
import type {
  TerminalAttachStreamEvent,
  TerminalObserveInput,
  TerminalResizeInput,
  TerminalSessionSnapshot,
  TerminalWriteInput,
} from "@t3tools/contracts/terminal";
import { describe, expect, it } from "@effect/vitest";
import type * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServer from "effect/http/HttpServer";
import * as Socket from "effect/socket/Socket";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as TerminalHttp from "./http.ts";
import * as TerminalManager from "./Manager.ts";

const sampleSnapshot: TerminalSessionSnapshot = {
  threadId: "thread-1",
  terminalId: "term-1",
  cwd: "/tmp",
  worktreePath: null,
  status: "running",
  pid: 4242,
  history: "hello from semantic terminal scrollback\r\n",
  exitCode: null,
  exitSignal: null,
  label: "bash",
  updatedAt: "2026-12-18T08:00:00.000Z",
  sequence: 7,
  sessionGeneration: "gen-1",
  cols: 120,
  rows: 30,
};

function makeFakeSocket() {
  return Effect.gen(function* () {
    const incoming = yield* Queue.unbounded<string | Uint8Array, Cause.Done>();
    const outgoing = yield* Queue.unbounded<string>();

    const socket = {
      reader: Effect.succeed({
        pull: Queue.take(incoming).pipe(Effect.map((frame) => [frame] as const)),
      }),
      writer: Effect.succeed({
        write: (chunk: string | Uint8Array | Socket.CloseEvent) =>
          typeof chunk === "string"
            ? Queue.offer(outgoing, chunk).pipe(Effect.asVoid)
            : Effect.void,
      }),
    } as unknown as Socket.Socket;

    return { socket, incoming, outgoing };
  });
}

describe("dedicated semantic terminal HTTP and WebSocket routes", () => {
  it.effect(
    "streams attach events, routes write/resize with a shared viewerId, and enforces terminal:operate scope",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const seenWrites: Array<{ input: TerminalWriteInput; viewerId?: string }> = [];
          const seenResizes: Array<{ input: TerminalResizeInput; viewerId?: string }> = [];
          let attachedViewerId: string | undefined;

          const deps: TerminalHttp.DedicatedTerminalSocketDeps = {
            terminalManager: {
              attachOutputStream: (_input, viewerId) => {
                attachedViewerId = viewerId;
                return Stream.fromIterable<TerminalAttachStreamEvent>([
                  { type: "snapshot", snapshot: sampleSnapshot },
                  {
                    type: "output",
                    threadId: "thread-1",
                    terminalId: "term-1",
                    sequence: 8,
                    data: "prompt$ ",
                  },
                ]);
              },
              observeStream: (_input, listener) =>
                listener({ type: "snapshot", snapshot: sampleSnapshot }).pipe(
                  Effect.as(() => undefined),
                ),
              resyncStream: (_input, listener) =>
                listener({ type: "snapshot", snapshot: sampleSnapshot }).pipe(
                  Effect.as(() => undefined),
                ),
              write: (input, viewerId) =>
                Effect.sync(() => {
                  seenWrites.push({
                    input,
                    ...(viewerId === undefined ? {} : { viewerId }),
                  });
                }),
              resize: (input, viewerId) =>
                Effect.sync(() => {
                  seenResizes.push({
                    input,
                    ...(viewerId === undefined ? {} : { viewerId }),
                  });
                }),
            },
          };

          const { socket, incoming, outgoing } = yield* makeFakeSocket();
          const fiber = yield* Effect.forkScoped(
            TerminalHttp.runDedicatedTerminalSocket(socket, deps, [
              AuthTerminalReadScope,
              AuthTerminalOperateScope,
            ]),
          );

          yield* Queue.offer(
            incoming,
            JSON.stringify({
              type: "attach",
              input: {
                threadId: "thread-1",
                terminalId: "term-1",
                cwd: "/tmp",
                cols: 120,
                rows: 30,
              },
            }),
          );
          const first = JSON.parse(yield* Queue.take(outgoing));
          const second = JSON.parse(yield* Queue.take(outgoing));
          expect(first.type).toBe("event");
          expect(first.event.type).toBe("snapshot");
          expect(first.event.snapshot.history).toContain("semantic terminal scrollback");
          expect(second.type).toBe("event");
          expect(second.event.type).toBe("output");
          expect(second.event.data).toBe("prompt$ ");

          yield* Queue.offer(
            incoming,
            JSON.stringify({
              type: "write",
              requestId: "w-1",
              input: { threadId: "thread-1", terminalId: "term-1", data: "ls\r" },
            }),
          );
          expect(JSON.parse(yield* Queue.take(outgoing))).toEqual({
            type: "ack",
            requestId: "w-1",
          });

          yield* Queue.offer(
            incoming,
            JSON.stringify({
              type: "resize",
              requestId: "r-1",
              input: { threadId: "thread-1", terminalId: "term-1", cols: 140, rows: 40 },
            }),
          );
          expect(JSON.parse(yield* Queue.take(outgoing))).toEqual({
            type: "ack",
            requestId: "r-1",
          });

          expect(attachedViewerId).toMatch(/^terminal-ws:/);
          expect(seenWrites[0]?.viewerId).toBe(attachedViewerId);
          expect(seenResizes[0]?.viewerId).toBe(attachedViewerId);

          yield* Queue.end(incoming);
          yield* Fiber.await(fiber);

          // Read-only scope must reject attach and write with an error frame.
          const readOnly = yield* makeFakeSocket();
          const roFiber = yield* Effect.forkScoped(
            TerminalHttp.runDedicatedTerminalSocket(readOnly.socket, deps, [AuthTerminalReadScope]),
          );
          yield* Queue.offer(
            readOnly.incoming,
            JSON.stringify({
              type: "write",
              requestId: "w-denied",
              input: { threadId: "thread-1", terminalId: "term-1", data: "nope" },
            }),
          );
          const denied = JSON.parse(yield* Queue.take(readOnly.outgoing));
          expect(denied.type).toBe("error");
          expect(denied.requestId).toBe("w-denied");
          yield* Queue.end(readOnly.incoming);
          yield* Fiber.await(roFiber);
        }),
      ),
  );

  it.effect(
    "serves GET /api/terminals/:threadId/:terminalId/history with bulk-snapshot Priority 0 Zstd headers",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const fakeAuth = Layer.succeed(EnvironmentAuth.EnvironmentAuth, {
            authenticateHttpRequest: () =>
              Effect.succeed({
                scopes: [AuthTerminalReadScope],
              }),
            authenticateWebSocketUpgrade: () =>
              Effect.succeed({
                scopes: [AuthTerminalReadScope],
              }),
          } as unknown as EnvironmentAuth.EnvironmentAuth["Service"]);

          const fakeTerminalManager = Layer.succeed(TerminalManager.TerminalManager, {
            observeStream: (
              _input: TerminalObserveInput,
              listener: (event: TerminalAttachStreamEvent) => Effect.Effect<void>,
            ) =>
              listener({ type: "snapshot", snapshot: sampleSnapshot }).pipe(
                Effect.as(() => undefined),
              ),
          } as unknown as TerminalManager.TerminalManager["Service"]);

          const routes = TerminalHttp.routeLayer.pipe(
            Layer.provide(Layer.mergeAll(fakeAuth, fakeTerminalManager)),
            Layer.provideMerge(NodeHttpPlatform.layer),
          );

          const services = yield* Layer.build(
            HttpRouter.serve(routes, { disableListenLog: true, disableLogger: true }).pipe(
              Layer.provideMerge(NodeHttpServer.layerTest),
            ),
          );
          const address = Context.get(services, HttpServer.HttpServer).address;
          if (address._tag === "UnixPathAddress") return yield* Effect.die("expected TCP address");

          const response = yield* HttpClient.get(
            `http://127.0.0.1:${address.port}/api/terminals/thread-1/term-1/history`,
          );
          expect(response.status).toBe(200);
          expect(response.headers[T3_TRANSPORT_CLASS_HEADER]).toBe("bulk-snapshot");
          expect(response.headers[T3_BULK_PRIORITY_HEADER]).toBe("0");
          expect(response.headers[T3_BULK_COMPRESSION_HEADER]).toBe("zstd");
          const body = (yield* response.json) as Record<string, unknown>;
          expect(body.threadId).toBe("thread-1");
          expect(body.terminalId).toBe("term-1");
          expect(body.history).toBe("hello from semantic terminal scrollback\r\n");
          expect(body.lastSequence).toBe(7);
        }),
      ).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer, FetchHttpClient.layer))),
  );
});
