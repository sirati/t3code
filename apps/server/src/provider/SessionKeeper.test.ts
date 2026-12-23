// oxlint-disable effecttsgo/node-builtin-import -- The fixture probes a private socket and temporary session records.
import { assert, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as HostProcess from "@t3tools/shared/HostProcess";
import {
  ProviderDriverKind,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Deferred from "effect/Deferred";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as NodeNet from "node:net";
import * as NodeCrypto from "node:crypto";
import * as ServerConfig from "../config.ts";
import * as SessionKeeper from "./SessionKeeper.ts";

it.live("reattaches every conversation in a shared process before releasing its output", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const platform = yield* HostProcess.Platform;
      const config = yield* ServerConfig.ServerConfig;
      const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-kept-" });
      const socket =
        platform === "win32"
          ? `\\\\.\\pipe\\t3-kept-${NodeCrypto.randomUUID()}`
          : path.join(root, "s");
      yield* Effect.acquireRelease(
        Effect.promise(async () => {
          const server = NodeNet.createServer((client) =>
            client.once("data", () => client.end("alive")),
          );
          await new Promise<void>((resolve, reject) => {
            server.once("error", reject);
            server.listen(socket, resolve);
          });
          return server;
        }),
        (server) =>
          Effect.promise(() => new Promise<void>((resolve) => server.close(() => resolve()))),
      );
      const consumers = ["first", "second"].map((name) => ({
        threadId: ThreadId.make(`app-${name}`),
        providerThreadId: ProviderThreadId.make(`provider-${name}`),
        nativeTurnIds: [`native-${name}`],
      }));
      const sessionId = ProviderSessionId.make("shared-codex");
      const records = path.join(config.stateDir, "kept-sessions");
      yield* fs.makeDirectory(records, { recursive: true });
      yield* fs.writeFileString(
        path.join(records, "shared.json"),
        JSON.stringify({
          providerSessionId: sessionId,
          driver: "codex",
          ...consumers[1],
          nativeTurnIds: consumers.flatMap((consumer) => consumer.nativeTurnIds),
          consumers,
          socket,
          unit: null,
          pending: [],
          continueRun: true,
        }),
      );
      yield* Effect.gen(function* () {
        const keeper = yield* SessionKeeper.SessionKeeper;
        const continuations = yield* ProviderContinuationRequests.ProviderContinuationRequests;
        yield* keeper.resumeKept;
        assert.equal((yield* continuations.take).threadId, consumers[0]!.threadId);
        assert.equal((yield* continuations.take).threadId, consumers[1]!.threadId);
        const loaded = keeper.takeReattach(sessionId)!;
        const released = yield* Deferred.make<void>();
        const waiting = keeper.holdReattached(sessionId, loaded.nativeTurnIds, loaded.consumers);
        const releaseWait = yield* Effect.promise(() => waiting).pipe(
          Effect.andThen(Deferred.succeed(released, undefined)),
          Effect.forkScoped,
        );
        const second = keeper.reattachedTurns(sessionId, consumers[1]!.providerThreadId)!;
        assert.deepEqual(second.nativeTurnIds, ["native-second"]);
        assert.isUndefined(keeper.reattachedTurns(sessionId, consumers[1]!.providerThreadId));
        assert.isUndefined(keeper.reattachedTurns(sessionId, ProviderThreadId.make("unrelated")));
        yield* second.release;
        assert.isTrue(Option.isNone(yield* Deferred.poll(released)));
        const first = keeper.reattachedTurns(sessionId, consumers[0]!.providerThreadId)!;
        assert.deepEqual(first.nativeTurnIds, ["native-first"]);
        yield* first.release;
        yield* Fiber.join(releaseWait);
        const firstSocket = keeper.socketFor(sessionId);
        const secondSocket = keeper.socketFor(sessionId);
        assert.notEqual(firstSocket, secondSocket);
        assert.isTrue(path.basename(firstSocket).startsWith("t3-keeper-"));
        assert.isTrue(path.basename(secondSocket).startsWith("t3-keeper-"));
      }).pipe(
        Effect.provide(Layer.merge(SessionKeeper.layer, ProviderContinuationRequests.layer)),
        Effect.provideService(HostProcess.Environment, {
          T3CODE_KEEP_SESSIONS: "1",
          T3CODE_SESSION_KEEPER_PATH: "/unused",
          XDG_RUNTIME_DIR: root,
        }),
      );
    }),
  ).pipe(
    Effect.provide(
      ServerConfig.layerTest(process.cwd(), { prefix: "t3-kept-config-" }).pipe(
        Layer.provideMerge(NodeServices.layer),
      ),
    ),
  ),
);

it.live("reports pass-through liveness from registered keeper sockets", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const platform = yield* HostProcess.Platform;
      const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-keeper-alive-" });
      const liveSocket =
        platform === "win32"
          ? `\\\\.\\pipe\\t3-keeper-live-${NodeCrypto.randomUUID()}`
          : path.join(root, "live.sock");
      const silentSocket =
        platform === "win32"
          ? `\\\\.\\pipe\\t3-keeper-silent-${NodeCrypto.randomUUID()}`
          : path.join(root, "silent.sock");
      const probes: Array<Buffer> = [];
      const liveServer = yield* Effect.acquireRelease(
        Effect.promise(async () => {
          const server = NodeNet.createServer((client) =>
            client.once("data", (chunk) => {
              probes.push(Buffer.from(chunk));
              client.end(Buffer.from([8, 0, 0, 0, 0]));
            }),
          );
          await new Promise<void>((resolve, reject) => {
            server.once("error", reject);
            server.listen(liveSocket, resolve);
          });
          return server;
        }),
        (server) =>
          Effect.promise(() => new Promise<void>((resolve) => server.close(() => resolve()))),
      );
      const silentClients: Array<NodeNet.Socket> = [];
      yield* Effect.acquireRelease(
        Effect.promise(async () => {
          const server = NodeNet.createServer((client) => {
            silentClients.push(client);
          });
          await new Promise<void>((resolve, reject) => {
            server.once("error", reject);
            server.listen(silentSocket, resolve);
          });
          return server;
        }),
        (server) =>
          Effect.promise(async () => {
            for (const client of silentClients) client.destroy();
            await new Promise<void>((resolve) => server.close(() => resolve()));
          }),
      );
      yield* Effect.gen(function* () {
        const keeper = yield* SessionKeeper.SessionKeeper;
        const sessionId = ProviderSessionId.make("kept-antigravity");
        const silentSessionId = ProviderSessionId.make("silent-antigravity");
        assert.isFalse(yield* keeper.isSessionAlive(sessionId));

        const unregister = keeper.register({
          providerSessionId: sessionId,
          driver: ProviderDriverKind.make("antigravity"),
          pid: process.pid,
          socket: liveSocket,
          unit: undefined,
          pending: undefined,
          activity: () => undefined,
          exited: new Promise<void>(() => {}),
        });
        assert.isTrue(yield* keeper.isSessionAlive(sessionId));
        assert.lengthOf(probes, 1);
        assert.deepEqual([...probes[0]!], [8, 0, 0, 0, 0]);

        const unregisterSilent = keeper.register({
          providerSessionId: silentSessionId,
          driver: ProviderDriverKind.make("antigravity"),
          pid: process.pid,
          socket: silentSocket,
          unit: undefined,
          pending: undefined,
          activity: () => undefined,
          exited: new Promise<void>(() => {}),
        });
        assert.isFalse(yield* keeper.isSessionAlive(silentSessionId));
        unregisterSilent();

        unregister();
        assert.isFalse(yield* keeper.isSessionAlive(sessionId));

        const unregisterAfterClose = keeper.register({
          providerSessionId: sessionId,
          driver: ProviderDriverKind.make("antigravity"),
          pid: process.pid,
          socket: liveSocket,
          unit: undefined,
          pending: undefined,
          activity: () => undefined,
          exited: new Promise<void>(() => {}),
        });
        yield* Effect.promise(
          () => new Promise<void>((resolve) => liveServer.close(() => resolve())),
        );
        assert.isFalse(yield* keeper.isSessionAlive(sessionId));
        unregisterAfterClose();
      }).pipe(
        Effect.provide(Layer.merge(SessionKeeper.layer, ProviderContinuationRequests.layer)),
        Effect.provideService(HostProcess.Environment, {
          T3CODE_KEEP_SESSIONS: "1",
          T3CODE_SESSION_KEEPER_PATH: "/unused",
          XDG_RUNTIME_DIR: root,
        }),
      );
    }),
  ).pipe(
    Effect.provide(
      ServerConfig.layerTest(process.cwd(), { prefix: "t3-keeper-alive-config-" }).pipe(
        Layer.provideMerge(NodeServices.layer),
      ),
    ),
  ),
);

it.live(
  "carries unattached kept sessions and their MCP credentials across multi-hop restarts",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const platform = yield* HostProcess.Platform;
        const config = yield* ServerConfig.ServerConfig;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-multihop-" });
        const socket =
          platform === "win32"
            ? `\\\\.\\pipe\\t3-multihop-${NodeCrypto.randomUUID()}`
            : path.join(root, "hop.sock");
        yield* Effect.acquireRelease(
          Effect.promise(async () => {
            const server = NodeNet.createServer((client) =>
              client.once("data", () => client.end(Buffer.from([8, 0, 0, 0, 0]))),
            );
            await new Promise<void>((resolve, reject) => {
              server.once("error", reject);
              server.listen(socket, resolve);
            });
            return server;
          }),
          (server) =>
            Effect.promise(() => new Promise<void>((resolve) => server.close(() => resolve()))),
        );

        const sessionId = ProviderSessionId.make("multihop-antigravity");
        const threadId = ThreadId.make("thread-multihop");
        const providerThreadId = ProviderThreadId.make("provider-multihop");
        const mcpCredential = {
          tokenHash: "abc123hash",
          environmentId: "env-1",
          requestNamespace: "ns-1",
          threadId,
          providerSessionId: sessionId,
          providerInstanceId: "antigravity",
          subagent: false,
          capabilities: ["orchestration", "worktree", "pull-requests", "issues"],
          issuedAt: 1_000,
        };
        const records = path.join(config.stateDir, "kept-sessions");
        yield* fs.makeDirectory(records, { recursive: true });
        yield* fs.writeFileString(
          path.join(records, "hop1.json"),
          JSON.stringify({
            providerSessionId: sessionId,
            driver: "antigravity",
            threadId,
            providerThreadId,
            socket,
            unit: "t3code-hop.scope",
            pending: [],
            nativeTurnIds: ["turn-1"],
            continueRun: true,
            mcpCredentials: [mcpCredential],
          }),
        );

        const env = {
          T3CODE_KEEP_SESSIONS: "1",
          T3CODE_SESSION_KEEPER_PATH: "/unused",
          XDG_RUNTIME_DIR: root,
        };

        // Instance 2 boots, sees the kept credential, never calls takeReattach, then shuts down.
        yield* Effect.gen(function* () {
          const keeper = yield* SessionKeeper.SessionKeeper;
          assert.lengthOf(keeper.keptMcpCredentials?.() ?? [], 1);
          assert.equal(keeper.keptMcpCredentials?.()?.[0]?.tokenHash, "abc123hash");
          const keptIds = yield* keeper.detachBusy;
          assert.isTrue(keptIds.has(threadId));
        }).pipe(
          Effect.provide(Layer.merge(SessionKeeper.layer, ProviderContinuationRequests.layer)),
          Effect.provideService(HostProcess.Environment, env),
        );

        // Instance 3 boots and still receives the session, its scope unit, and its MCP credential.
        yield* Effect.gen(function* () {
          const keeper = yield* SessionKeeper.SessionKeeper;
          assert.lengthOf(keeper.keptMcpCredentials?.() ?? [], 1);
          assert.equal(keeper.keptMcpCredentials?.()?.[0]?.tokenHash, "abc123hash");
          const reattach = keeper.takeReattach(sessionId);
          assert.isDefined(reattach);
          assert.equal(reattach?.socket, socket);
          assert.equal(reattach?.unit, "t3code-hop.scope");
          assert.lengthOf(reattach?.mcpCredentials ?? [], 1);
        }).pipe(
          Effect.provide(Layer.merge(SessionKeeper.layer, ProviderContinuationRequests.layer)),
          Effect.provideService(HostProcess.Environment, env),
        );
      }),
    ).pipe(
      Effect.provide(
        ServerConfig.layerTest(process.cwd(), { prefix: "t3-multihop-config-" }).pipe(
          Layer.provideMerge(NodeServices.layer),
        ),
      ),
    ),
);

it.live(
  "preserves startup kept thread/session ids, turn snapshots, and idle reattach release",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const platform = yield* HostProcess.Platform;
        const config = yield* ServerConfig.ServerConfig;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-snapshot-" });
        const makeSocket = (name: string) =>
          Effect.gen(function* () {
            const socket =
              platform === "win32"
                ? `\\\\.\\pipe\\t3-snapshot-${name}-${NodeCrypto.randomUUID()}`
                : path.join(root, `${name}.sock`);
            yield* Effect.acquireRelease(
              Effect.promise(async () => {
                const server = NodeNet.createServer((client) =>
                  client.once("data", () => client.end("alive")),
                );
                await new Promise<void>((resolve, reject) => {
                  server.once("error", reject);
                  server.listen(socket, resolve);
                });
                return server;
              }),
              (server) =>
                Effect.promise(() => new Promise<void>((resolve) => server.close(() => resolve()))),
            );
            return socket;
          });

        const activeSocket = yield* makeSocket("active");
        const idleSocket = yield* makeSocket("idle");
        const activeSessionId = ProviderSessionId.make("session-active-acp");
        const idleSessionId = ProviderSessionId.make("session-idle-acp");
        const activeThreadId = ThreadId.make("thread-active-acp");
        const idleThreadId = ThreadId.make("thread-idle-acp");
        const activeProviderThreadId = ProviderThreadId.make("provider-active-acp");
        const idleProviderThreadId = ProviderThreadId.make("provider-idle-acp");
        const runId = RunId.make("run-active-acp");
        const attemptId = RunAttemptId.make("attempt-active-acp");
        const providerTurnId = ProviderTurnId.make("pturn-active-acp");

        const records = path.join(config.stateDir, "kept-sessions");
        yield* fs.makeDirectory(records, { recursive: true });
        yield* fs.writeFileString(
          path.join(records, "active.json"),
          JSON.stringify({
            providerSessionId: activeSessionId,
            driver: "antigravity",
            threadId: activeThreadId,
            providerThreadId: activeProviderThreadId,
            socket: activeSocket,
            unit: null,
            pending: [],
            nativeTurnIds: ["sess-1:turn:106"],
            consumers: [
              {
                threadId: activeThreadId,
                providerThreadId: activeProviderThreadId,
                nativeTurnIds: ["sess-1:turn:106"],
                runId,
                attemptId,
                providerTurnId,
                providerTurnOrdinal: 106,
                acpTurn: {
                  nativeTurnId: "sess-1:turn:106",
                  nextAssistantSegment: 6,
                  nextReasoningSegment: 2,
                  nextUserSegment: 1,
                  assistant: {
                    nativeItemId: "sess-1:turn:106:assistant:5",
                    startedAt: "2026-12-06T22:00:00.000Z",
                    sourceMessageId: null,
                    text: "- [PR 1A](t3-thread",
                  },
                  itemOrdinals: [["sess-1:turn:106:assistant:5", 42]],
                  openTools: [
                    {
                      toolCallId: "tool-1",
                      title: "Running verification",
                      status: "inProgress",
                      data: { command: "vp test" },
                      startedAt: "2026-12-06T22:00:01.000Z",
                    },
                  ],
                  runningBackgroundTaskIds: ["bg-task-1"],
                },
              },
            ],
            continueRun: true,
          }),
        );
        yield* fs.writeFileString(
          path.join(records, "idle.json"),
          JSON.stringify({
            providerSessionId: idleSessionId,
            driver: "antigravity",
            threadId: idleThreadId,
            providerThreadId: idleProviderThreadId,
            socket: idleSocket,
            unit: null,
            pending: [],
            nativeTurnIds: [],
            consumers: [
              {
                threadId: idleThreadId,
                providerThreadId: idleProviderThreadId,
                nativeTurnIds: [],
              },
            ],
            continueRun: false,
            acpRunningBackgroundTaskIds: ["bg-idle-1", "bg-idle-2"],
          }),
        );

        yield* Effect.gen(function* () {
          const keeper = yield* SessionKeeper.SessionKeeper;
          assert.isTrue(keeper.keptThreadIds().has(activeThreadId));
          assert.isTrue(keeper.keptThreadIds().has(idleThreadId));
          assert.isTrue(keeper.keptProviderSessionIds?.().has(activeSessionId));
          assert.isTrue(keeper.keptProviderSessionIds?.().has(idleSessionId));

          const pending = keeper.takePendingResumeSessions?.() ?? [];
          assert.lengthOf(pending, 2);
          assert.lengthOf(keeper.takePendingResumeSessions?.() ?? [], 0);
          assert.isFalse(keeper.isKeptForShutdown?.(activeSessionId));
          assert.isFalse(keeper.isKeptForShutdown?.(idleSessionId));

          // Per-thread reattach gate blocks only pending kept threads until marked reattached.
          const unrelatedThreadId = ThreadId.make("thread-unrelated");
          yield* keeper.awaitThreadReattached!(unrelatedThreadId);
          const activeWaitDone = yield* Deferred.make<void>();
          const activeThreadWaiter = yield* keeper.awaitThreadReattached!(activeThreadId).pipe(
            Effect.andThen(Deferred.succeed(activeWaitDone, undefined)),
            Effect.forkScoped,
          );
          const idleWaitDone = yield* Deferred.make<void>();
          const idleThreadWaiter = yield* keeper.awaitThreadReattached!(idleThreadId).pipe(
            Effect.andThen(Deferred.succeed(idleWaitDone, undefined)),
            Effect.forkScoped,
          );
          assert.isTrue(Option.isNone(yield* Deferred.poll(activeWaitDone)));
          assert.isTrue(Option.isNone(yield* Deferred.poll(idleWaitDone)));

          const activeRecord = keeper.takeReattach(activeSessionId);
          assert.isDefined(activeRecord);
          const activeWaiting = keeper.holdReattached(
            activeSessionId,
            activeRecord!.nativeTurnIds,
            activeRecord!.consumers,
          );
          const reattached = keeper.reattachedTurns(activeSessionId, activeProviderThreadId);
          assert.isDefined(reattached);
          assert.equal(reattached?.consumer?.runId, runId);
          assert.equal(reattached?.consumer?.attemptId, attemptId);
          assert.equal(reattached?.consumer?.providerTurnId, providerTurnId);
          assert.equal(reattached?.consumer?.providerTurnOrdinal, 106);
          assert.equal(reattached?.consumer?.acpTurn?.assistant?.text, "- [PR 1A](t3-thread");
          assert.deepEqual(reattached?.consumer?.acpTurn?.runningBackgroundTaskIds, ["bg-task-1"]);
          yield* reattached!.release;
          yield* Effect.promise(() => activeWaiting);

          keeper.markSessionReattached?.(activeSessionId, [activeThreadId]);
          yield* Fiber.join(activeThreadWaiter);
          assert.isFalse(keeper.keptThreadIds().has(activeThreadId));
          assert.isFalse(keeper.keptProviderSessionIds?.().has(activeSessionId));
          assert.isTrue(keeper.keptThreadIds().has(idleThreadId));
          assert.isTrue(Option.isNone(yield* Deferred.poll(idleWaitDone)));

          const idleRecord = keeper.takeReattach(idleSessionId);
          assert.isDefined(idleRecord);
          assert.equal(idleRecord?.continueRun, false);
          assert.deepEqual(idleRecord?.acpRunningBackgroundTaskIds, ["bg-idle-1", "bg-idle-2"]);
          const idleReleased = yield* Deferred.make<void>();
          const idleWaiting = keeper.holdReattached(idleSessionId, [], [], {
            idle: true,
            ...(idleRecord?.acpRunningBackgroundTaskIds === undefined
              ? {}
              : { acpRunningBackgroundTaskIds: idleRecord.acpRunningBackgroundTaskIds }),
          });
          const idleWaiter = yield* Effect.promise(() => idleWaiting).pipe(
            Effect.andThen(Deferred.succeed(idleReleased, undefined)),
            Effect.forkScoped,
          );
          assert.isTrue(Option.isNone(yield* Deferred.poll(idleReleased)));
          const idleMeta = keeper.releaseIdleReattach?.(idleSessionId);
          assert.deepEqual(idleMeta?.acpRunningBackgroundTaskIds, ["bg-idle-1", "bg-idle-2"]);
          yield* Fiber.join(idleWaiter);

          keeper.clearStartupKept?.();
          yield* Fiber.join(idleThreadWaiter);
          assert.equal(keeper.keptThreadIds().size, 0);
          assert.equal(keeper.keptProviderSessionIds?.().size, 0);
        }).pipe(
          Effect.provide(Layer.merge(SessionKeeper.layer, ProviderContinuationRequests.layer)),
          Effect.provideService(HostProcess.Environment, {
            T3CODE_KEEP_SESSIONS: "1",
            T3CODE_SESSION_KEEPER_PATH: "/unused",
            XDG_RUNTIME_DIR: root,
          }),
        );
      }),
    ).pipe(
      Effect.provide(
        ServerConfig.layerTest(process.cwd(), { prefix: "t3-snapshot-config-" }).pipe(
          Layer.provideMerge(NodeServices.layer),
        ),
      ),
    ),
);
