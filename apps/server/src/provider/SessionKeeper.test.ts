// oxlint-disable effecttsgo/node-builtin-import -- The fixture probes a private socket and temporary session records.
import { assert, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as HostProcess from "@t3tools/shared/HostProcess";
import {
  NodeId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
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
import * as NodeChildProcess from "node:child_process";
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
        assert.equal((yield* continuations.take).request.threadId, consumers[0]!.threadId);
        assert.equal((yield* continuations.take).request.threadId, consumers[1]!.threadId);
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
          const idleMeta = keeper.takeIdleReattach?.(idleSessionId);
          assert.isDefined(idleMeta);
          assert.deepEqual(idleMeta?.acpRunningBackgroundTaskIds, ["bg-idle-1", "bg-idle-2"]);
          // Output remains held until the explicit release Effect runs.
          assert.isTrue(Option.isNone(yield* Deferred.poll(idleReleased)));
          assert.isUndefined(keeper.takeIdleReattach?.(idleSessionId));
          assert.isUndefined(keeper.releaseIdleReattach?.(idleSessionId));
          yield* idleMeta!.release;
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

it.live(
  "detaches idle live sessions across 2 consecutive reloads, preserves reserved state files, and filters idle shared consumers",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        if ((yield* HostProcess.Platform) === "win32") return;
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const config = yield* ServerConfig.ServerConfig;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-idle-reload-" });
        const socket = path.join(root, "idle.sock");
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

        const spawnDetachableChild = () =>
          Effect.acquireRelease(
            Effect.promise(
              () =>
                new Promise<{
                  readonly child: NodeChildProcess.ChildProcess;
                  readonly exited: Promise<void>;
                }>((resolve, reject) => {
                  const child = NodeChildProcess.spawn(
                    process.execPath,
                    [
                      "-e",
                      'process.on("SIGUSR1", () => process.exit(75)); process.stdout.write("ready\\n"); setInterval(() => {}, 1000);',
                    ],
                    { stdio: ["ignore", "pipe", "ignore"] },
                  );
                  const exited = new Promise<void>((res) => {
                    child.once("exit", () => res());
                  });
                  child.once("error", reject);
                  child.stdout?.once("data", () => resolve({ child, exited }));
                }),
            ),
            ({ child }) =>
              Effect.sync(() => {
                try {
                  child.kill("SIGKILL");
                } catch {}
              }),
          );

        const env = {
          T3CODE_KEEP_SESSIONS: "1",
          T3CODE_SESSION_KEEPER_PATH: "/unused",
          XDG_RUNTIME_DIR: root,
        };
        const idleSessionId = ProviderSessionId.make("idle-live-acp");
        const idleThreadId = ThreadId.make("thread-idle-live");
        const idleProviderThreadId = ProviderThreadId.make("provider-idle-live");
        let onDetachCalled = 0;

        // Place reserved companion state files in kept-sessions/ to ensure SessionKeeper never deletes them.
        const records = path.join(config.stateDir, "kept-sessions");
        yield* fs.makeDirectory(records, { recursive: true });
        yield* fs.writeFileString(
          path.join(records, "mcp-gateway.json"),
          '{"version":1,"bindings":[]}',
        );
        yield* fs.writeFileString(
          path.join(records, "async-inbox.json"),
          '{"version":1,"listeners":[]}',
        );

        // Server 1: registers an IDLE live session (busy: false, continueRun: false) and shuts down.
        const proc1 = yield* spawnDetachableChild();
        yield* Effect.gen(function* () {
          const keeper = yield* SessionKeeper.SessionKeeper;
          assert.isTrue(yield* fs.exists(path.join(records, "mcp-gateway.json")));
          assert.isTrue(yield* fs.exists(path.join(records, "async-inbox.json")));
          keeper.register({
            providerSessionId: idleSessionId,
            driver: ProviderDriverKind.make("antigravity"),
            pid: proc1.child.pid!,
            socket,
            unit: "t3code-idle-live.scope",
            pending: undefined,
            activity: () => ({
              busy: false,
              continueRun: false,
              threadId: idleThreadId,
              providerThreadId: idleProviderThreadId,
              acpBackground: {
                runningBackgroundTaskIds: ["bg-30m"],
                holdExpiredCommandIds: ["call_30m"],
              },
            }),
            exited: proc1.exited,
            onDetach: () => {
              onDetachCalled += 1;
            },
          });
          const keptThreads = yield* keeper.detachBusy;
          assert.isTrue(keptThreads.has(idleThreadId));
          assert.equal(onDetachCalled, 1);
        }).pipe(
          Effect.provide(Layer.merge(SessionKeeper.layer, ProviderContinuationRequests.layer)),
          Effect.provideService(HostProcess.Environment, env),
        );

        // Server 2: boots, reattaches the idle session (continueRun: false), registers it again, and reloads a 2nd time!
        const proc2 = yield* spawnDetachableChild();
        yield* Effect.gen(function* () {
          const keeper = yield* SessionKeeper.SessionKeeper;
          const record = keeper.takeReattach(idleSessionId);
          assert.isDefined(record);
          assert.equal(record?.continueRun, false);
          assert.deepEqual(record?.acpBackground?.holdExpiredCommandIds, ["call_30m"]);
          assert.deepEqual(record?.acpBackground?.runningBackgroundTaskIds, ["bg-30m"]);
          const waiting = keeper.holdReattached(idleSessionId, [], [], {
            idle: true,
            ...(record?.acpBackground === undefined ? {} : { acpBackground: record.acpBackground }),
          });
          const released = keeper.releaseIdleReattach?.(idleSessionId);
          assert.deepEqual(released?.acpBackground?.holdExpiredCommandIds, ["call_30m"]);
          yield* Effect.promise(() => waiting);

          // Re-register on Server 2 and trigger Reload #2.
          keeper.register({
            providerSessionId: idleSessionId,
            driver: ProviderDriverKind.make("antigravity"),
            pid: proc2.child.pid!,
            socket,
            unit: "t3code-idle-live.scope",
            pending: undefined,
            activity: () => ({
              busy: false,
              continueRun: false,
              threadId: idleThreadId,
              providerThreadId: idleProviderThreadId,
              ...(released?.acpBackground === undefined
                ? {}
                : { acpBackground: released.acpBackground }),
            }),
            exited: proc2.exited,
          });
          const keptThreads2 = yield* keeper.detachBusy;
          assert.isTrue(keptThreads2.has(idleThreadId));
        }).pipe(
          Effect.provide(Layer.merge(SessionKeeper.layer, ProviderContinuationRequests.layer)),
          Effect.provideService(HostProcess.Environment, env),
        );

        // Server 3: still receives the idle live session + its full acpBackground after 2 consecutive reloads,
        // and verify mixed active + idle consumers only hold/continue the active consumer.
        yield* Effect.gen(function* () {
          const keeper = yield* SessionKeeper.SessionKeeper;
          const record3 = keeper.takeReattach(idleSessionId);
          assert.isDefined(record3);
          assert.equal(record3?.continueRun, false);
          assert.deepEqual(record3?.acpBackground?.holdExpiredCommandIds, ["call_30m"]);

          const mixedId = ProviderSessionId.make("mixed-codex");
          const activeThread = ProviderThreadId.make("provider-active");
          const idleThread = ProviderThreadId.make("provider-idle");
          const waiting = keeper.holdReattached(
            mixedId,
            ["turn-1"],
            [
              {
                threadId: ThreadId.make("app-active"),
                providerThreadId: activeThread,
                nativeTurnIds: ["turn-1"],
              },
              {
                threadId: ThreadId.make("app-idle"),
                providerThreadId: idleThread,
                nativeTurnIds: [],
                continueRun: false,
              },
            ],
          );
          // Only active consumer is tracked for turn handover; idle consumer is not held.
          assert.isUndefined(keeper.reattachedTurns(mixedId, idleThread));
          const activeTurn = keeper.reattachedTurns(mixedId, activeThread);
          assert.isDefined(activeTurn);
          yield* activeTurn!.release;
          yield* Effect.promise(() => waiting);
        }).pipe(
          Effect.provide(Layer.merge(SessionKeeper.layer, ProviderContinuationRequests.layer)),
          Effect.provideService(HostProcess.Environment, env),
        );
      }),
    ).pipe(
      Effect.provide(
        ServerConfig.layerTest(process.cwd(), { prefix: "t3-idle-reload-config-" }).pipe(
          Layer.provideMerge(NodeServices.layer),
        ),
      ),
    ),
);

it.live(
  "forgetKeptThread keeps shared session protection until its last tracked thread is forgotten and tracks mcpThreadIds separately",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        if ((yield* HostProcess.Platform) === "win32") return;
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const config = yield* ServerConfig.ServerConfig;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-shared-forget-" });
        const socket = path.join(root, "shared-codex.sock");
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

        const proc = yield* Effect.acquireRelease(
          Effect.promise(
            () =>
              new Promise<{
                readonly child: NodeChildProcess.ChildProcess;
                readonly exited: Promise<void>;
              }>((resolve, reject) => {
                const child = NodeChildProcess.spawn(
                  process.execPath,
                  [
                    "-e",
                    'process.on("SIGUSR1", () => process.exit(75)); process.stdout.write("ready\\n"); setInterval(() => {}, 1000);',
                  ],
                  { stdio: ["ignore", "pipe", "ignore"] },
                );
                const exited = new Promise<void>((res) => {
                  child.once("exit", () => res());
                });
                child.once("error", reject);
                child.stdout?.once("data", () => resolve({ child, exited }));
              }),
          ),
          ({ child }) =>
            Effect.sync(() => {
              try {
                child.kill("SIGKILL");
              } catch {}
            }),
        );

        const env = {
          T3CODE_KEEP_SESSIONS: "1",
          T3CODE_SESSION_KEEPER_PATH: "/unused",
          XDG_RUNTIME_DIR: root,
        };
        const sharedSessionId = ProviderSessionId.make(
          "provider-session:provider-instance:codex:shared",
        );
        const threadA = ThreadId.make("app-codex-a");
        const threadB = ThreadId.make("app-codex-b");
        const idleMcpThread = ThreadId.make("app-codex-idle-mcp");

        // Server 1: detach shared session with 2 active consumers + 1 extra loaded idle MCP thread.
        yield* Effect.gen(function* () {
          const keeper = yield* SessionKeeper.SessionKeeper;
          keeper.register({
            providerSessionId: sharedSessionId,
            driver: ProviderDriverKind.make("codex"),
            pid: proc.child.pid!,
            socket,
            unit: undefined,
            pending: undefined,
            activity: () => ({
              busy: true,
              continueRun: true,
              threadId: threadA,
              providerThreadId: ProviderThreadId.make("pt-a"),
              nativeTurnIds: ["turn-a", "turn-b"],
              consumers: [
                {
                  threadId: threadA,
                  providerThreadId: ProviderThreadId.make("pt-a"),
                  nativeTurnIds: ["turn-a"],
                },
                {
                  threadId: threadB,
                  providerThreadId: ProviderThreadId.make("pt-b"),
                  nativeTurnIds: ["turn-b"],
                },
              ],
              mcpThreadIds: [threadA, threadB, idleMcpThread],
            }),
            exited: proc.exited,
          });
          const keptThreads = yield* keeper.detachBusy;
          assert.isTrue(keptThreads.has(threadA));
          assert.isTrue(keptThreads.has(threadB));
          assert.isFalse(keptThreads.has(idleMcpThread));
          const mcpThreads = keeper.keptMcpThreadIds!();
          assert.isTrue(mcpThreads.has(threadA));
          assert.isTrue(mcpThreads.has(threadB));
          assert.isTrue(mcpThreads.has(idleMcpThread));
        }).pipe(
          Effect.provide(Layer.merge(SessionKeeper.layer, ProviderContinuationRequests.layer)),
          Effect.provideService(HostProcess.Environment, env),
        );

        // Server 2: forgetting one failed consumer keeps shared session protected for the survivor.
        yield* Effect.gen(function* () {
          const keeper = yield* SessionKeeper.SessionKeeper;
          const pending = keeper.takePendingResumeSessions!();
          assert.lengthOf(pending, 1);
          assert.isTrue(keeper.keptProviderSessionIds!().has(sharedSessionId));

          keeper.forgetKeptThread!(threadB, sharedSessionId);
          assert.isFalse(keeper.keptThreadIds().has(threadB));
          assert.isTrue(keeper.keptThreadIds().has(threadA));
          assert.isTrue(keeper.keptProviderSessionIds!().has(sharedSessionId));
          assert.isAbove(
            (yield* fs.readDirectory(path.join(config.stateDir, "kept-sessions"))).filter((f) =>
              f.endsWith(".json"),
            ).length,
            0,
          );

          keeper.forgetKeptThread!(threadA, sharedSessionId);
          assert.isFalse(keeper.keptThreadIds().has(threadA));
          assert.isFalse(keeper.keptProviderSessionIds!().has(sharedSessionId));
          assert.lengthOf(
            (yield* fs.readDirectory(path.join(config.stateDir, "kept-sessions"))).filter((f) =>
              f.endsWith(".json"),
            ),
            0,
          );
        }).pipe(
          Effect.provide(Layer.merge(SessionKeeper.layer, ProviderContinuationRequests.layer)),
          Effect.provideService(HostProcess.Environment, env),
        );
      }),
    ).pipe(
      Effect.provide(
        ServerConfig.layerTest(process.cwd(), { prefix: "t3-shared-forget-config-" }).pipe(
          Layer.provideMerge(NodeServices.layer),
        ),
      ),
    ),
);

it.live(
  "preserves kept-session records and never stops keeper sockets across repeated boot crashes before post-startup reap",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        if ((yield* HostProcess.Platform) === "win32") return;
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const config = yield* ServerConfig.ServerConfig;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-boot-crash-" });
        const stateHash = NodeCrypto.createHash("sha256")
          .update(config.stateDir)
          .digest("hex")
          .slice(0, 12);
        const socketPrefix = `t3-keeper-${stateHash}-`;
        const liveSocket = path.join(root, `${socketPrefix}live0001-aaaa.sock`);
        const orphanSocket = path.join(root, `${socketPrefix}orph0002-bbbb.sock`);
        const deadSocket = path.join(root, `${socketPrefix}dead0003-cccc.sock`);
        const stopLogPath = path.join(root, "stop-calls.log");
        const fakeKeeperPath = path.join(root, "fake-keeper.sh");

        yield* fs.writeFileString(
          fakeKeeperPath,
          `#!/bin/sh\nif [ "$1" = "stop" ]; then\n  printf '%s\\n' "$2" >> "${stopLogPath}"\nfi\nexit 0\n`,
        );
        yield* fs.chmod(fakeKeeperPath, 0o755);

        const listenProbeServer = (sockPath: string) =>
          Effect.acquireRelease(
            Effect.promise(async () => {
              const server = NodeNet.createServer((client) =>
                client.once("data", () => client.end(Buffer.from([8, 0, 0, 0, 0]))),
              );
              await new Promise<void>((resolve, reject) => {
                server.once("error", reject);
                server.listen(sockPath, resolve);
              });
              return server;
            }),
            (server) =>
              Effect.promise(() => new Promise<void>((resolve) => server.close(() => resolve()))),
          );

        yield* listenProbeServer(liveSocket);
        yield* listenProbeServer(orphanSocket);

        const sessionId = ProviderSessionId.make("surviving-agent-session");
        const threadId = ThreadId.make("thread-surviving-agent");
        const providerThreadId = ProviderThreadId.make("pthread-surviving-agent");
        const recordsDir = path.join(config.stateDir, "kept-sessions");
        yield* fs.makeDirectory(recordsDir, { recursive: true });
        const liveRecordPath = path.join(recordsDir, "live-session.json");
        const deadRecordPath = path.join(recordsDir, "dead-session.json");
        const corruptRecordPath = path.join(recordsDir, "corrupt-session.json");

        yield* fs.writeFileString(
          liveRecordPath,
          JSON.stringify({
            providerSessionId: sessionId,
            driver: "antigravity",
            threadId,
            providerThreadId,
            socket: liveSocket,
            unit: "t3code-surviving.scope",
            pending: [],
            nativeTurnIds: ["turn-1"],
            continueRun: true,
          }),
        );
        yield* fs.writeFileString(
          deadRecordPath,
          JSON.stringify({
            providerSessionId: ProviderSessionId.make("dead-agent-session"),
            driver: "antigravity",
            threadId: ThreadId.make("thread-dead-agent"),
            providerThreadId: ProviderThreadId.make("pthread-dead-agent"),
            socket: deadSocket,
            unit: null,
            pending: [],
            nativeTurnIds: [],
            continueRun: false,
          }),
        );
        yield* fs.writeFileString(corruptRecordPath, "{not valid json");

        const env = {
          T3CODE_KEEP_SESSIONS: "1",
          T3CODE_SESSION_KEEPER_PATH: fakeKeeperPath,
          XDG_RUNTIME_DIR: root,
        };
        const readStopCalls = () =>
          fs
            .exists(stopLogPath)
            .pipe(
              Effect.flatMap((exists) =>
                exists
                  ? fs
                      .readFileString(stopLogPath)
                      .pipe(Effect.map((raw) => raw.split("\n").filter(Boolean)))
                  : Effect.succeed([] as ReadonlyArray<string>),
              ),
            );

        // Attempt #1 & Attempt #2: SessionKeeper boots, then startup fails BEFORE markSessionReattached / reapOrphanKeepers.
        for (let attempt = 1; attempt <= 2; attempt += 1) {
          yield* Effect.gen(function* () {
            const keeper = yield* SessionKeeper.SessionKeeper;
            assert.isTrue(keeper.keptProviderSessionIds?.().has(sessionId));
            assert.isTrue(keeper.keptThreadIds().has(threadId));
          }).pipe(
            Effect.provide(Layer.merge(SessionKeeper.layer, ProviderContinuationRequests.layer)),
            Effect.provideService(HostProcess.Environment, env),
          );

          assert.isTrue(
            yield* fs.exists(liveRecordPath),
            `attempt ${attempt} must keep live record on disk`,
          );
          assert.isTrue(
            yield* fs.exists(deadRecordPath),
            `attempt ${attempt} must keep dead record untouched during make`,
          );
          assert.isTrue(
            yield* fs.exists(corruptRecordPath),
            `attempt ${attempt} must keep corrupt record untouched during make`,
          );
          assert.deepEqual(
            yield* readStopCalls(),
            [],
            `attempt ${attempt} must never stop keeper sockets during make`,
          );
        }

        // Attempt #3 (healthy boot): still sees live kept session, consumes its record on markSessionReattached,
        // and reaps only stale/corrupt records and unrecorded orphan sockets when reapOrphanKeepers runs.
        yield* Effect.gen(function* () {
          const keeper = yield* SessionKeeper.SessionKeeper;
          const pending = keeper.takePendingResumeSessions?.() ?? [];
          assert.lengthOf(pending, 1);
          assert.equal(pending[0]?.providerSessionId, sessionId);

          const reattach = keeper.takeReattach(sessionId);
          assert.isDefined(reattach);
          assert.equal(reattach?.socket, liveSocket);
          // Record remains on disk until markSessionReattached settles the session.
          assert.isTrue(yield* fs.exists(liveRecordPath));

          const unregister = keeper.register({
            providerSessionId: sessionId,
            driver: ProviderDriverKind.make("antigravity"),
            pid: process.pid,
            socket: liveSocket,
            unit: "t3code-surviving.scope",
            pending: undefined,
            activity: () => undefined,
            exited: new Promise<void>(() => {}),
          });

          // Simulate a concurrent fresh session socket allocated before reapOrphanKeepers runs.
          const newlyAllocatedSocket = keeper.socketFor(ProviderSessionId.make("fresh-session"));
          yield* fs.writeFileString(newlyAllocatedSocket, "");

          keeper.markSessionReattached?.(sessionId, [threadId]);
          assert.isFalse(yield* fs.exists(liveRecordPath));
          // Stale/corrupt files and orphan sockets wait for post-startup reapOrphanKeepers.
          assert.isTrue(yield* fs.exists(deadRecordPath));
          assert.isTrue(yield* fs.exists(corruptRecordPath));
          assert.deepEqual(yield* readStopCalls(), []);

          yield* keeper.reapOrphanKeepers!;
          assert.isFalse(yield* fs.exists(deadRecordPath));
          assert.isFalse(yield* fs.exists(corruptRecordPath));
          assert.deepEqual(yield* readStopCalls(), [orphanSocket]);
          unregister();
        }).pipe(
          Effect.provide(Layer.merge(SessionKeeper.layer, ProviderContinuationRequests.layer)),
          Effect.provideService(HostProcess.Environment, env),
        );
      }),
    ).pipe(
      Effect.provide(
        ServerConfig.layerTest(process.cwd(), { prefix: "t3-boot-crash-config-" }).pipe(
          Layer.provideMerge(NodeServices.layer),
        ),
      ),
    ),
);

it.live(
  "decodes legacy records without subagents and holds mixed/idle consumers with codexSubagents until restored",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const platform = yield* HostProcess.Platform;
        const config = yield* ServerConfig.ServerConfig;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-subagent-keeper-" });
        const legacySocket =
          platform === "win32"
            ? `\\\\.\\pipe\\t3-legacy-${NodeCrypto.randomUUID()}`
            : path.join(root, "legacy.sock");
        const modernSocket =
          platform === "win32"
            ? `\\\\.\\pipe\\t3-modern-${NodeCrypto.randomUUID()}`
            : path.join(root, "modern.sock");
        for (const sock of [legacySocket, modernSocket]) {
          yield* Effect.acquireRelease(
            Effect.promise(async () => {
              const server = NodeNet.createServer((client) =>
                client.once("data", () => client.end("alive")),
              );
              await new Promise<void>((resolve, reject) => {
                server.once("error", reject);
                server.listen(sock, resolve);
              });
              return server;
            }),
            (server) =>
              Effect.promise(() => new Promise<void>((resolve) => server.close(() => resolve()))),
          );
        }

        const now = DateTime.makeUnsafe("2026-12-27T12:00:00.000Z");
        const childThreadId = ThreadId.make("app-sub-child");
        const childProviderThreadId = ProviderThreadId.make("provider-sub-child");
        const subagentNodeId = NodeId.make("node-sub-1");
        const childRootNodeId = NodeId.make("node-sub-root-1");
        const turnItemId = TurnItemId.make("item-sub-1");
        const idleProviderThreadId = ProviderThreadId.make("provider-idle-with-sub");
        const sampleCodexSubagent: SessionKeeper.KeptCodexSubagentSnapshot = {
          nativeThreadId: "native-sub-1",
          parentNativeThreadId: null,
          parentTurn: {
            nativeTurnId: "root-turn-1",
            providerTurnId: ProviderTurnId.make("provider-turn-root-1"),
            providerTurnOrdinal: 1,
            rootNodeId: NodeId.make("root-node-1"),
            itemParentNodeId: NodeId.make("root-node-1"),
            runId: RunId.make("run-root-1"),
            attemptId: RunAttemptId.make("attempt-root-1"),
          },
          providerThread: {
            id: childProviderThreadId,
            driver: ProviderDriverKind.make("codex"),
            providerInstanceId: ProviderInstanceId.make("codex"),
            providerSessionId: ProviderSessionId.make("modern-codex"),
            appThreadId: childThreadId,
            ownerNodeId: null,
            nativeThreadRef: {
              driver: ProviderDriverKind.make("codex"),
              nativeId: "native-sub-1",
              strength: "strong",
            },
            nativeConversationHeadRef: null,
            status: "active",
            firstRunOrdinal: null,
            lastRunOrdinal: null,
            handoffIds: [],
            forkedFrom: null,
            pendingBackgroundTasks: [],
            contextUsage: null,
            nativeMetadata: null,
            goal: null,
            createdAt: now,
            updatedAt: now,
          },
          childThread: {
            id: childThreadId,
            projectId: ProjectId.make("proj-1"),
            title: "Worker 1",
            providerInstanceId: ProviderInstanceId.make("codex"),
            modelSelection: {
              instanceId: ProviderInstanceId.make("codex"),
              model: "gpt-5.4",
            },
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: null,
            activeProviderThreadId: childProviderThreadId,
            lineage: {
              parentThreadId: ThreadId.make("app-idle-with-sub"),
              relationshipToParent: "subagent",
              rootThreadId: ThreadId.make("app-idle-with-sub"),
            },
            forkedFrom: null,
            createdBy: "agent",
            creationSource: "provider",
            createdAt: now,
            updatedAt: now,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
          subagentNodeId,
          childRootNodeId,
          childThreadId,
          nativeTurnIds: ["child-turn-1"],
          startedAt: DateTime.formatIso(now),
          turnItemId,
          turnItemOrdinal: 101,
          task: {
            id: subagentNodeId,
            threadId: ThreadId.make("app-idle-with-sub"),
            runId: RunId.make("run-root-1"),
            parentNodeId: NodeId.make("root-node-1"),
            origin: "provider_native",
            createdBy: "agent",
            driver: ProviderDriverKind.make("codex"),
            providerInstanceId: ProviderInstanceId.make("codex"),
            providerThreadId: childProviderThreadId,
            childThreadId,
            nativeTaskRef: {
              driver: ProviderDriverKind.make("codex"),
              nativeId: "item-spawn:native-sub-1",
              strength: "strong",
            },
            prompt: "Work",
            title: "/root/worker",
            model: "gpt-5.4",
            status: "running",
            result: null,
            startedAt: now,
            completedAt: null,
            updatedAt: now,
          },
        };

        const records = path.join(config.stateDir, "kept-sessions");
        yield* fs.makeDirectory(records, { recursive: true });
        // Legacy record with no codexSubagents or claudeSubagents keys.
        const legacySessionId = ProviderSessionId.make("legacy-codex-session");
        yield* fs.writeFileString(
          path.join(records, "legacy.json"),
          JSON.stringify({
            providerSessionId: legacySessionId,
            driver: "codex",
            threadId: ThreadId.make("app-legacy"),
            providerThreadId: ProviderThreadId.make("provider-legacy"),
            socket: legacySocket,
            unit: null,
            pending: [],
            nativeTurnIds: ["turn-legacy"],
            consumers: [
              {
                threadId: ThreadId.make("app-legacy"),
                providerThreadId: ProviderThreadId.make("provider-legacy"),
                nativeTurnIds: ["turn-legacy"],
              },
            ],
            continueRun: true,
          }),
        );

        yield* Effect.gen(function* () {
          const keeper = yield* SessionKeeper.SessionKeeper;
          // 1. Legacy record decodes cleanly without codexSubagents.
          const legacyRecord = keeper.takeReattach(legacySessionId);
          assert.isDefined(legacyRecord);
          assert.isUndefined(legacyRecord?.consumers?.[0]?.codexSubagents);

          // 2. Mixed session (active + idle-with-subagents + idle-without-subagents):
          // output stays held until BOTH active consumer AND idle-with-subagents consumer release.
          const mixedId = ProviderSessionId.make("mixed-codex-subagents");
          const activeThread = ProviderThreadId.make("provider-active");
          const plainIdleThread = ProviderThreadId.make("provider-idle-plain");
          const mixedReleased = yield* Deferred.make<void>();
          const waiting = keeper.holdReattached(
            mixedId,
            ["turn-active"],
            [
              {
                threadId: ThreadId.make("app-active"),
                providerThreadId: activeThread,
                nativeTurnIds: ["turn-active"],
              },
              {
                threadId: ThreadId.make("app-idle-with-sub"),
                providerThreadId: idleProviderThreadId,
                nativeTurnIds: [],
                continueRun: false,
                codexSubagents: [sampleCodexSubagent],
              },
              {
                threadId: ThreadId.make("app-idle-plain"),
                providerThreadId: plainIdleThread,
                nativeTurnIds: [],
                continueRun: false,
              },
            ],
          );
          const mixedWait = yield* Effect.promise(() => waiting).pipe(
            Effect.andThen(Deferred.succeed(mixedReleased, undefined)),
            Effect.forkScoped,
          );
          const activeTurn = keeper.reattachedTurns(mixedId, activeThread);
          assert.isDefined(activeTurn);
          yield* activeTurn!.release;
          // Plain idle consumer release must not unblock the idle consumer that still needs subagents restored.
          keeper.releaseIdleReattach?.(mixedId, plainIdleThread);
          assert.isTrue(Option.isNone(yield* Deferred.poll(mixedReleased)));
          const idleHandover = keeper.reattachedIdleConsumer?.(mixedId, idleProviderThreadId);
          assert.isDefined(idleHandover);
          assert.equal(idleHandover?.consumer.codexSubagents?.[0]?.nativeThreadId, "native-sub-1");
          yield* idleHandover!.release;
          yield* Fiber.join(mixedWait);

          // 3. Pure idle session with 2 idle subagent consumers holds until both release.
          const pureIdleId = ProviderSessionId.make("idle-multi-subagents");
          const idleB = ProviderThreadId.make("provider-idle-b");
          const idleC = ProviderThreadId.make("provider-idle-c");
          const pureIdleReleased = yield* Deferred.make<void>();
          const idleWaiting = keeper.holdReattached(
            pureIdleId,
            [],
            [
              {
                threadId: ThreadId.make("app-idle-b"),
                providerThreadId: idleB,
                nativeTurnIds: [],
                continueRun: false,
                codexSubagents: [sampleCodexSubagent],
              },
              {
                threadId: ThreadId.make("app-idle-c"),
                providerThreadId: idleC,
                nativeTurnIds: [],
                continueRun: false,
                codexSubagents: [{ ...sampleCodexSubagent, nativeThreadId: "native-sub-2" }],
              },
            ],
            { idle: true },
          );
          const idleWait = yield* Effect.promise(() => idleWaiting).pipe(
            Effect.andThen(Deferred.succeed(pureIdleReleased, undefined)),
            Effect.forkScoped,
          );
          const handoverB = keeper.reattachedIdleConsumer?.(pureIdleId, idleB);
          assert.isDefined(handoverB);
          yield* handoverB!.release;
          assert.isTrue(Option.isNone(yield* Deferred.poll(pureIdleReleased)));
          const handoverC = keeper.reattachedIdleConsumer?.(pureIdleId, idleC);
          assert.isDefined(handoverC);
          yield* handoverC!.release;
          yield* Fiber.join(idleWait);

          // 4. End-to-end JSON encode + decode round-trip through detachBusy for both codexSubagents and claudeSubagents.
          const proc = yield* Effect.acquireRelease(
            Effect.promise(
              () =>
                new Promise<{
                  readonly child: NodeChildProcess.ChildProcess;
                  readonly exited: Promise<void>;
                }>((resolve, reject) => {
                  const child = NodeChildProcess.spawn(
                    process.execPath,
                    [
                      "-e",
                      'process.on("SIGUSR1", () => process.exit(75)); process.stdout.write("ready\\n"); setInterval(() => {}, 1000);',
                    ],
                    { stdio: ["ignore", "pipe", "ignore"] },
                  );
                  const exited = new Promise<void>((res) => {
                    child.once("exit", () => res());
                  });
                  child.once("error", reject);
                  child.stdout?.once("data", () => resolve({ child, exited }));
                }),
            ),
            ({ child }) =>
              Effect.sync(() => {
                try {
                  child.kill("SIGKILL");
                } catch {}
              }),
          );
          const roundTripSessionId = ProviderSessionId.make("roundtrip-subagents");
          const sampleClaudeSubagent: SessionKeeper.KeptClaudeSubagentSnapshot = {
            taskId: "claude-task-1",
            task: {
              ...sampleCodexSubagent.task,
              driver: ProviderDriverKind.make("claudeAgent"),
              providerThreadId: null,
            },
            rootNodeId: NodeId.make("root-node-1"),
            childThreadId,
            childThread: sampleCodexSubagent.childThread,
            childRootNodeId,
            turnItemId,
            turnItemOrdinal: 102,
            providerTurnId: ProviderTurnId.make("provider-turn-claude-1"),
            runToolUseId: "toolu_1",
            nextChildItemOrdinal: 100,
            resultNativeItemId: "task:claude-task-1:result",
            resultItemOrdinal: null,
            lastAssistantText: null,
            lastAssistantMessageId: null,
            inActiveTurn: true,
          };
          keeper.register({
            providerSessionId: roundTripSessionId,
            driver: ProviderDriverKind.make("codex"),
            pid: proc.child.pid!,
            socket: modernSocket,
            unit: undefined,
            pending: undefined,
            activity: () => ({
              busy: true,
              continueRun: false,
              threadId: ThreadId.make("app-idle-with-sub"),
              providerThreadId: idleProviderThreadId,
              consumers: [
                {
                  threadId: ThreadId.make("app-idle-with-sub"),
                  providerThreadId: idleProviderThreadId,
                  nativeTurnIds: [],
                  continueRun: false,
                  codexSubagents: [sampleCodexSubagent],
                  claudeSubagents: [sampleClaudeSubagent],
                },
              ],
            }),
            exited: proc.exited,
          });
          const detached = yield* keeper.detachBusy;
          assert.isTrue(detached.has(ThreadId.make("app-idle-with-sub")));
        }).pipe(
          Effect.provide(Layer.merge(SessionKeeper.layer, ProviderContinuationRequests.layer)),
          Effect.provideService(HostProcess.Environment, {
            T3CODE_KEEP_SESSIONS: "1",
            T3CODE_SESSION_KEEPER_PATH: "/unused",
            XDG_RUNTIME_DIR: root,
          }),
        );

        // Fresh SessionKeeper boots and decodes the persisted codexSubagents + claudeSubagents JSON cleanly.
        yield* Effect.gen(function* () {
          const keeper2 = yield* SessionKeeper.SessionKeeper;
          const decoded = keeper2.takeReattach(ProviderSessionId.make("roundtrip-subagents"));
          assert.isDefined(decoded);
          assert.equal(
            decoded?.consumers?.[0]?.codexSubagents?.[0]?.nativeThreadId,
            "native-sub-1",
          );
          assert.equal(
            decoded?.consumers?.[0]?.codexSubagents?.[0]?.parentTurn?.nativeTurnId,
            "root-turn-1",
          );
          assert.equal(decoded?.consumers?.[0]?.claudeSubagents?.[0]?.taskId, "claude-task-1");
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
        ServerConfig.layerTest(process.cwd(), { prefix: "t3-subagent-keeper-config-" }).pipe(
          Layer.provideMerge(NodeServices.layer),
        ),
      ),
    ),
);
