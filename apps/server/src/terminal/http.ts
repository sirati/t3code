import { AuthTerminalOperateScope, AuthTerminalReadScope } from "@t3tools/contracts/auth";
import {
  DEDICATED_TERMINAL_WS_PATH,
  DedicatedTerminalWsClientMessage,
  type DedicatedTerminalWsServerMessage,
  semanticBulkHeaders,
  TERMINAL_HISTORY_ROUTE_PREFIX,
  type TerminalHistorySnapshotResponse,
} from "@t3tools/contracts/quicTransport";
import {
  DEFAULT_MAX_TERMINAL_BUFFER_BYTES,
  type TerminalAttachInput,
  type TerminalAttachStreamEvent,
  type TerminalSessionSnapshot,
} from "@t3tools/contracts/terminal";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import * as Socket from "effect/socket/Socket";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import {
  makePrepareTerminalLaunch,
  ThreadWorktreeRestore,
} from "../workspace/restoreMissingWorktree.ts";
import * as TerminalManager from "./Manager.ts";
import { terminalOutputStream } from "./OutputProtocol.ts";

const MAX_CLIENT_FRAME_BYTES = 256 * 1024;
const HISTORY_SNAPSHOT_TIMEOUT = "10 seconds";
let nextDedicatedViewerSeq = 0;

const decodeClientMessage = Schema.decodeUnknownEffect(
  Schema.fromJsonString(DedicatedTerminalWsClientMessage),
);

const decodeText = (data: string | Uint8Array): string =>
  typeof data === "string" ? data : new TextDecoder().decode(data);

export interface DedicatedTerminalSocketDeps {
  readonly terminalManager: Pick<
    TerminalManager.TerminalManager["Service"],
    "attachOutputStream" | "observeStream" | "resyncStream" | "write" | "resize"
  >;
  readonly prepareTerminalLaunch?: (input: TerminalAttachInput) => Effect.Effect<{
    readonly input: TerminalAttachInput;
    readonly recover: (
      error: TerminalManager.TerminalCwdNotFoundError,
    ) => Effect.Effect<void, TerminalManager.TerminalCwdNotFoundError>;
  }>;
}

/**
 * Dedicated terminal WebSocket handler (`/api/terminals/ws`).
 *
 * Separating PTY I/O onto its own socket lets `t3-quic-core` place every terminal on its
 * own QUIC stream at priority 85 (`TransportClass::Terminal`), decoupled from `/ws` RPCs
 * and bulk transfers.
 */
export const runDedicatedTerminalSocket = Effect.fn("terminal.runDedicatedSocket")(function* (
  socket: Socket.Socket,
  deps: DedicatedTerminalSocketDeps,
  scopes: ReadonlyArray<string>,
) {
  const canOperate = scopes.includes(AuthTerminalOperateScope);
  const canRead = canOperate || scopes.includes(AuthTerminalReadScope);
  const viewerId = `terminal-ws:${++nextDedicatedViewerSeq}`;
  const writer = yield* socket.writer;
  const writeLock = yield* Semaphore.make(1);
  const send = (message: DedicatedTerminalWsServerMessage) =>
    writeLock
      .withPermits(1)(writer.write(JSON.stringify(message)))
      .pipe(Effect.ignore);

  let streamFiber: Fiber.Fiber<void, never> | null = null;
  const replaceStreamFiber = Effect.fn("terminal.replaceStreamFiber")(function* (
    next: Effect.Effect<void, never>,
  ) {
    if (streamFiber !== null) {
      yield* Fiber.interrupt(streamFiber).pipe(Effect.ignore);
      streamFiber = null;
    }
    streamFiber = yield* Effect.forkScoped(next);
  });

  const handleCommand = Effect.fn("terminal.handleDedicatedSocketCommand")(function* (
    raw: string | Uint8Array,
  ) {
    const text = decodeText(raw);
    if (new TextEncoder().encode(text).byteLength > MAX_CLIENT_FRAME_BYTES) {
      yield* send({ type: "error", message: "Terminal WebSocket frame exceeds size limit." });
      return;
    }
    const decoded = yield* decodeClientMessage(text).pipe(Effect.result);
    if (decoded._tag === "Failure") {
      yield* send({ type: "error", message: "Invalid terminal WebSocket command." });
      return;
    }
    const command = decoded.success;
    switch (command.type) {
      case "attach": {
        if (!canOperate) {
          yield* send({ type: "error", message: "Missing terminal:operate scope." });
          return;
        }
        const launch =
          deps.prepareTerminalLaunch !== undefined
            ? yield* deps.prepareTerminalLaunch(command.input)
            : {
                input: command.input,
                recover: (error: TerminalManager.TerminalCwdNotFoundError) => Effect.fail(error),
              };
        const output = deps.terminalManager
          .attachOutputStream(launch.input, viewerId)
          .pipe(Stream.provideService(TerminalManager.TerminalCwdRecovery, launch.recover));
        yield* replaceStreamFiber(
          Stream.runForEach(output, (event) => send({ type: "event", event })).pipe(
            Effect.catchCause((cause) =>
              Cause.hasInterruptsOnly(cause)
                ? Effect.void
                : send({ type: "error", message: Cause.pretty(cause) }),
            ),
          ),
        );
        return;
      }
      case "observe": {
        if (!canRead) {
          yield* send({ type: "error", message: "Missing terminal:read scope." });
          return;
        }
        const output = terminalOutputStream<
          TerminalAttachStreamEvent,
          TerminalManager.TerminalError
        >(
          (listener, registerCleanup) =>
            deps.terminalManager.observeStream(command.input, listener, registerCleanup),
          (listener, registerCleanup) =>
            deps.terminalManager.resyncStream(command.input, listener, registerCleanup),
        );
        yield* replaceStreamFiber(
          Stream.runForEach(output, (event) => send({ type: "event", event })).pipe(
            Effect.catchCause((cause) =>
              Cause.hasInterruptsOnly(cause)
                ? Effect.void
                : send({ type: "error", message: Cause.pretty(cause) }),
            ),
          ),
        );
        return;
      }
      case "write": {
        if (!canOperate) {
          yield* send({
            type: "error",
            ...(command.requestId === undefined ? {} : { requestId: command.requestId }),
            message: "Missing terminal:operate scope.",
          });
          return;
        }
        const result = yield* deps.terminalManager
          .write(command.input, viewerId)
          .pipe(Effect.result);
        if (result._tag === "Failure") {
          yield* send({
            type: "error",
            ...(command.requestId === undefined ? {} : { requestId: command.requestId }),
            message: result.failure.message,
          });
          return;
        }
        if (command.requestId !== undefined) {
          yield* send({ type: "ack", requestId: command.requestId });
        }
        return;
      }
      case "resize": {
        if (!canOperate) {
          yield* send({
            type: "error",
            ...(command.requestId === undefined ? {} : { requestId: command.requestId }),
            message: "Missing terminal:operate scope.",
          });
          return;
        }
        const result = yield* deps.terminalManager
          .resize(command.input, viewerId)
          .pipe(Effect.result);
        if (result._tag === "Failure") {
          yield* send({
            type: "error",
            ...(command.requestId === undefined ? {} : { requestId: command.requestId }),
            message: result.failure.message,
          });
          return;
        }
        if (command.requestId !== undefined) {
          yield* send({ type: "ack", requestId: command.requestId });
        }
        return;
      }
    }
  });

  const reader = yield* socket.reader;
  yield* Effect.forever(
    reader.pull.pipe(
      Effect.flatMap((frames) =>
        Effect.forEach(frames, (frame) => handleCommand(frame), { discard: true }),
      ),
    ),
  ).pipe(
    Effect.ignore,
    Effect.ensuring(
      Effect.suspend(() =>
        streamFiber === null ? Effect.void : Fiber.interrupt(streamFiber).pipe(Effect.ignore),
      ),
    ),
  );
});

/**
 * Capture a one-shot retained scrollback snapshot from `TerminalManager.observeStream`
 * so HTTP bulk clients (`quinn-bulk` Priority 0 + Zstd) can fetch large terminal history
 * out-of-band without congesting live PTY keystrokes.
 */
export const captureTerminalHistorySnapshot = Effect.fn("terminal.captureHistorySnapshot")(
  function* (
    terminalManager: Pick<TerminalManager.TerminalManager["Service"], "observeStream">,
    input: {
      readonly threadId: string;
      readonly terminalId: string;
      readonly maxHistoryBytes?: number;
    },
  ) {
    const firstSnapshot = yield* Deferred.make<TerminalSessionSnapshot>();
    const unsubscribe = yield* terminalManager.observeStream(
      {
        threadId: input.threadId,
        terminalId: input.terminalId,
        maxHistoryBytes: input.maxHistoryBytes ?? DEFAULT_MAX_TERMINAL_BUFFER_BYTES,
        supportsSnapshotSequenceState: true,
      },
      (event) =>
        event.type === "snapshot"
          ? Deferred.succeed(firstSnapshot, event.snapshot).pipe(Effect.asVoid)
          : Effect.void,
    );
    const snapshot = yield* Deferred.await(firstSnapshot).pipe(
      Effect.timeoutOption(HISTORY_SNAPSHOT_TIMEOUT),
      Effect.ensuring(Effect.sync(unsubscribe)),
    );
    return snapshot;
  },
);

export const routeLayer = Layer.unwrap(
  Effect.gen(function* () {
    const auth = yield* EnvironmentAuth.EnvironmentAuth;
    const terminalManager = yield* TerminalManager.TerminalManager;
    const threadManagementOption = yield* Effect.serviceOption(
      ThreadManagementService.ThreadManagementService,
    );
    const worktreeRestoreOption = yield* Effect.serviceOption(ThreadWorktreeRestore);
    const prepareTerminalLaunch =
      Option.isSome(threadManagementOption) && Option.isSome(worktreeRestoreOption)
        ? yield* makePrepareTerminalLaunch(threadManagementOption.value.getThreadShell).pipe(
            Effect.provideService(ThreadWorktreeRestore, worktreeRestoreOption.value),
          )
        : undefined;

    const wsRoute = HttpRouter.add(
      "GET",
      DEDICATED_TERMINAL_WS_PATH,
      Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        const session = yield* auth
          .authenticateWebSocketUpgrade(request, "media")
          .pipe(Effect.result);
        if (session._tag === "Failure") return HttpServerResponse.empty({ status: 401 });
        const scopes = session.success.scopes;
        if (!scopes.includes(AuthTerminalReadScope) && !scopes.includes(AuthTerminalOperateScope)) {
          return HttpServerResponse.empty({ status: 403 });
        }
        const socket = yield* request.upgrade;
        yield* runDedicatedTerminalSocket(
          socket,
          {
            terminalManager,
            ...(prepareTerminalLaunch === undefined ? {} : { prepareTerminalLaunch }),
          },
          scopes,
        ).pipe(Effect.scoped);
        return HttpServerResponse.empty();
      }),
    );

    const historyRoute = HttpRouter.add(
      "GET",
      `${TERMINAL_HISTORY_ROUTE_PREFIX}/:threadId/:terminalId/history`,
      Effect.gen(function* () {
        const request = yield* HttpServerRequest.HttpServerRequest;
        const session = yield* auth.authenticateHttpRequest(request).pipe(Effect.result);
        if (session._tag === "Failure") return HttpServerResponse.empty({ status: 401 });
        const scopes = session.success.scopes;
        if (!scopes.includes(AuthTerminalReadScope) && !scopes.includes(AuthTerminalOperateScope)) {
          return HttpServerResponse.empty({ status: 403 });
        }
        const params = yield* HttpRouter.params;
        const rawThreadId = params.threadId;
        const rawTerminalId = params.terminalId;
        if (!rawThreadId || !rawTerminalId) {
          return HttpServerResponse.empty({ status: 400 });
        }
        const threadId = decodeURIComponent(rawThreadId);
        const terminalId = decodeURIComponent(rawTerminalId);
        const url = HttpServerRequest.toURL(request);
        const rawMaxBytes = Option.isSome(url)
          ? url.value.searchParams.get("maxHistoryBytes")
          : null;
        const parsedMaxBytes =
          rawMaxBytes !== null && /^\d+$/.test(rawMaxBytes) ? Number(rawMaxBytes) : undefined;
        const maxHistoryBytes =
          parsedMaxBytes !== undefined && parsedMaxBytes > 0
            ? Math.min(parsedMaxBytes, 8 * 1024 * 1024)
            : DEFAULT_MAX_TERMINAL_BUFFER_BYTES;

        const snapshotResult = yield* captureTerminalHistorySnapshot(terminalManager, {
          threadId,
          terminalId,
          maxHistoryBytes,
        }).pipe(Effect.result);
        if (snapshotResult._tag === "Failure") {
          return HttpServerResponse.jsonUnsafe(
            { error: snapshotResult.failure.message },
            { status: 404 },
          );
        }
        if (Option.isNone(snapshotResult.success)) {
          return HttpServerResponse.empty({ status: 504 });
        }
        const snapshot = snapshotResult.success.value;
        const payload: TerminalHistorySnapshotResponse = {
          threadId: snapshot.threadId,
          terminalId: snapshot.terminalId,
          sessionGeneration: snapshot.sessionGeneration ?? null,
          lastSequence: snapshot.sequence ?? null,
          status: snapshot.status,
          cols: snapshot.cols ?? 120,
          rows: snapshot.rows ?? 30,
          history: snapshot.history,
          historyTruncated: snapshot.historySequenceState !== undefined,
        };
        return HttpServerResponse.jsonUnsafe(payload, {
          status: 200,
          headers: {
            "cache-control": "no-store",
            ...semanticBulkHeaders({
              transportClass: "bulk-snapshot",
              priority: "0",
              compression: "zstd",
            }),
          },
        });
      }),
    );

    return Layer.mergeAll(wsRoute, historyRoute);
  }),
);
