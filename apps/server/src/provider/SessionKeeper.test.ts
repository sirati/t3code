// @effect-diagnostics nodeBuiltinImport:off -- The fixture probes a private socket and temporary session records.
import { assert, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as HostProcess from "@t3tools/shared/HostProcess";
import {
  ProviderDriverKind,
  ProviderSessionId,
  ProviderThreadId,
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
