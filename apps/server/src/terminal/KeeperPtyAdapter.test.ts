// oxlint-disable effecttsgo/node-builtin-import -- Integration tests inspect real Unix sockets, files, and shell PIDs.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { DEFAULT_TERMINAL_ID, type TerminalEvent } from "@t3tools/contracts/terminal";
import { AgentScope } from "@t3tools/shared/AgentScope";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as PtyAdapter from "@t3tools/shared/PtyAdapter";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Scope from "effect/Scope";
import { expect } from "vite-plus/test";

import * as ServerConfig from "../config.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as KeeperPtyAdapter from "./KeeperPtyAdapter.ts";
import * as TerminalManager from "./Manager.ts";

const node = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
const services = Layer.mergeAll(node, ProcessRunner.layer.pipe(Layer.provide(node)));

const HOST_PLATFORM = HostProcess.Platform.defaultValue();
const HOST_ENV = HostProcess.Environment.defaultValue();

const detectPtyKeeperBinary = (): string | undefined => {
  if (HOST_PLATFORM === "win32") return undefined;
  const candidate = KeeperPtyAdapter.resolveTerminalKeeperPath(
    { ...HOST_ENV, T3CODE_KEEP_SESSIONS: "1" },
    HOST_PLATFORM,
  );
  if (candidate === undefined) return undefined;
  const probe = NodeChildProcess.spawnSync(candidate, ["pty-start"], { encoding: "utf8" });
  const output = `${probe.stdout ?? ""}${probe.stderr ?? ""}`;
  return output.includes("pty-start") || output.includes("expected --") ? candidate : undefined;
};

const PTY_KEEPER_BIN = detectPtyKeeperBinary();

const isPidAlive = (pid: number): boolean => {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
};

const waitForFile = (filePath: string) =>
  Effect.callback<void>((resume) => {
    if (NodeFS.existsSync(filePath)) {
      resume(Effect.void);
      return;
    }
    const dir = NodePath.dirname(filePath);
    const targetName = NodePath.basename(filePath);
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      watcher.close();
      resume(Effect.void);
    };
    const watcher = NodeFS.watch(dir, (_eventType, filename) => {
      if (filename === null || filename.toString() === targetName || NodeFS.existsSync(filePath)) {
        if (NodeFS.existsSync(filePath)) finish();
      }
    });
    if (NodeFS.existsSync(filePath)) finish();
    return Effect.sync(() => {
      done = true;
      watcher.close();
    });
  });

const waitForSocketRemoved = (socketPath: string) =>
  Effect.callback<void>((resume) => {
    if (!NodeFS.existsSync(socketPath)) {
      resume(Effect.void);
      return;
    }
    const dir = NodePath.dirname(socketPath);
    const targetName = NodePath.basename(socketPath);
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      watcher.close();
      resume(Effect.void);
    };
    const watcher = NodeFS.watch(dir, (_eventType, filename) => {
      if (
        filename === null ||
        filename.toString() === targetName ||
        !NodeFS.existsSync(socketPath)
      ) {
        if (!NodeFS.existsSync(socketPath)) finish();
      }
    });
    if (!NodeFS.existsSync(socketPath)) finish();
    return Effect.sync(() => {
      done = true;
      watcher.close();
    });
  });

const waitForOutput = (
  manager: TerminalManager.TerminalManager["Service"],
  threadId: string,
  terminalId: string,
  needle: string,
) =>
  Effect.gen(function* () {
    const matched = yield* Deferred.make<string>();
    let buffer = "";
    const check = (chunk: string) => {
      buffer += chunk;
      if (buffer.includes(needle)) {
        Deferred.doneUnsafe(matched, Effect.succeed(buffer));
      }
    };
    const stop = yield* manager.observeStream({ threadId, terminalId }, (event) =>
      Effect.sync(() => {
        if (event.type === "snapshot") {
          check(event.snapshot.history);
        } else if (event.type === "output") {
          check(event.data);
        }
      }),
    );
    return yield* Deferred.await(matched).pipe(Effect.ensuring(Effect.sync(stop)));
  });

const makeFakeFallbackAdapter = (): PtyAdapter.PtyAdapter["Service"] => ({
  spawn: () =>
    Effect.succeed({
      pid: 7777,
      write: () => {},
      resize: () => {},
      kill: () => {},
      onData: () => () => {},
      onExit: () => () => {},
    }),
});

it.layer(services, { excludeTestServices: true })(
  "KeeperPtyAdapter activation and fallback",
  (it) => {
    it.effect("falls back to node-pty when T3CODE_KEEP_SESSIONS is disabled or on win32", () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const cwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-keeper-fallback-" });
        const fallback = makeFakeFallbackAdapter();

        const disabled = yield* PtyAdapter.PtyAdapter.pipe(
          Effect.provide(
            KeeperPtyAdapter.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  Layer.succeed(PtyAdapter.PtyAdapter, fallback),
                  Layer.succeed(HostProcess.Platform, "linux"),
                  Layer.succeed(HostProcess.Environment, {
                    T3CODE_KEEP_SESSIONS: "0",
                    T3CODE_SESSION_KEEPER_PATH: "/bin/sh",
                  }),
                  ServerConfig.layerTest(cwd, { prefix: "t3-keeper-cfg-" }).pipe(
                    Layer.provide(NodeServices.layer),
                  ),
                ),
              ),
            ),
          ),
        );
        assert.strictEqual(disabled, fallback);
        assert.isFalse(KeeperPtyAdapter.isKeeperPtyAdapter(disabled));

        const windows = yield* PtyAdapter.PtyAdapter.pipe(
          Effect.provide(
            KeeperPtyAdapter.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  Layer.succeed(PtyAdapter.PtyAdapter, fallback),
                  Layer.succeed(HostProcess.Platform, "win32"),
                  Layer.succeed(HostProcess.Environment, {
                    T3CODE_KEEP_SESSIONS: "1",
                    T3CODE_SESSION_KEEPER_PATH: "/bin/sh",
                  }),
                  ServerConfig.layerTest(cwd, { prefix: "t3-keeper-cfg-win-" }).pipe(
                    Layer.provide(NodeServices.layer),
                  ),
                ),
              ),
            ),
          ),
        );
        assert.strictEqual(windows, fallback);
        assert.isFalse(KeeperPtyAdapter.isKeeperPtyAdapter(windows));
      }),
    );

    it.effect("kills non-keeper terminals normally on shutdown", () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const cwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-nonkept-shutdown-" });
        const killedSignals: Array<string | undefined> = [];
        const exitListeners = new Set<(event: PtyAdapter.PtyExitEvent) => void>();

        const hostEnv = yield* HostProcess.Environment;
        const scope = yield* Scope.make();
        const manager = yield* TerminalManager.makeWithOptions({
          logsDir: path.join(cwd, "logs"),
          env: { PATH: hostEnv.PATH ?? "/usr/bin:/bin" },
          shellResolver: () => "/bin/sh",
          ptyAdapter: {
            spawn: () =>
              Effect.succeed({
                pid: 5555,
                write: () => {},
                resize: () => {},
                kill: (signal?: string) => {
                  killedSignals.push(signal);
                  if (signal === "SIGTERM") {
                    for (const listener of exitListeners) listener({ exitCode: 0, signal: 15 });
                  }
                },
                onData: () => () => {},
                onExit: (listener) => {
                  exitListeners.add(listener);
                  return () => exitListeners.delete(listener);
                },
              }),
          },
        }).pipe(Scope.provide(scope));

        yield* manager.open({ threadId: "t-nonkept", terminalId: DEFAULT_TERMINAL_ID, cwd });
        yield* Scope.close(scope, Exit.void);

        expect(killedSignals).toContain("SIGTERM");
      }),
    );

    it.effect(
      "decodes split multi-byte UTF-8 frames, forwards resize/signal, and survives reload over Unix keeper socket",
      () =>
        Effect.gen(function* () {
          if ((yield* HostProcess.Platform) === "win32") return;
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const tmp = yield* fs.makeTempDirectoryScoped({ prefix: "t3-kpa-proto-" });
          const stateDir = path.join(tmp, "state");
          const logsDir = path.join(stateDir, "logs", "terminals");
          const socketDir = path.join(tmp, "sock");
          yield* fs.makeDirectory(socketDir, { recursive: true });

          const encodeFrame = (kind: number, payload: Buffer = Buffer.alloc(0)) => {
            const out = Buffer.allocUnsafe(5 + payload.length);
            out[0] = kind;
            out.writeUInt32BE(payload.length, 1);
            payload.copy(out, 5);
            return out;
          };

          const childPid = 42424;
          const heldChunks: Array<Buffer> = [];
          const receivedInputs: Array<string> = [];
          const receivedResizes: Array<{ cols: number; rows: number }> = [];
          const receivedSignals: Array<number> = [];
          let activeSocket: NodeNet.Socket | null = null;
          let detached = false;

          const mockSocketPath = path.join(socketDir, "mock-pty.sock");
          const server = NodeNet.createServer((socket) => {
            let buf = Buffer.alloc(0);
            socket.on("data", (chunk: Buffer) => {
              buf = Buffer.concat([buf, chunk]);
              while (buf.length >= 5) {
                const kind = buf[0]!;
                const len = buf.readUInt32BE(1);
                if (buf.length < 5 + len) break;
                const payload = buf.subarray(5, 5 + len);
                buf = buf.subarray(5 + len);
                if (kind === 8) {
                  const pidBuf = Buffer.alloc(4);
                  pidBuf.writeInt32BE(childPid, 0);
                  socket.write(encodeFrame(8, pidBuf));
                } else if (kind === 7) {
                  activeSocket = socket;
                  detached = false;
                  const pidBuf = Buffer.alloc(4);
                  pidBuf.writeInt32BE(childPid, 0);
                  socket.write(encodeFrame(10, pidBuf));
                  socket.write(encodeFrame(11, Buffer.from("/dev/pts/mock")));
                  for (const held of heldChunks.splice(0)) {
                    socket.write(encodeFrame(1, held));
                  }
                } else if (kind === 0) {
                  receivedInputs.push(payload.toString("utf8"));
                } else if (kind === 9 && payload.length >= 4) {
                  receivedResizes.push({
                    cols: payload.readUInt16BE(0),
                    rows: payload.readUInt16BE(2),
                  });
                } else if (kind === 4 && payload.length >= 4) {
                  const sig = payload.readInt32BE(0);
                  receivedSignals.push(sig);
                  if (sig === 15) {
                    const exitBuf = Buffer.alloc(8);
                    exitBuf.writeInt32BE(-1, 0);
                    exitBuf.writeInt32BE(15, 4);
                    socket.write(encodeFrame(3, exitBuf));
                  }
                } else if (kind === 5) {
                  detached = true;
                  activeSocket = null;
                  socket.write(encodeFrame(6));
                }
              }
            });
          });
          yield* Effect.acquireRelease(
            Effect.promise(
              () =>
                new Promise<void>((resolve, reject) => {
                  server.once("error", reject);
                  server.listen(mockSocketPath, () => resolve());
                }),
            ),
            () =>
              Effect.promise(
                () =>
                  new Promise<void>((resolve) => {
                    activeSocket?.destroy();
                    server.close(() => resolve());
                  }),
              ),
          );

          const baseAdapter = KeeperPtyAdapter.makeKeeperPtyAdapter({
            keeperPath: "/bin/sh",
            stateDir,
            runtimeDir: socketDir,
            agentScope: AgentScope.defaultValue(),
          });
          const stoppedSockets: Array<string> = [];
          const mockAdapter: KeeperPtyAdapter.KeeperPtyAdapterService = {
            keeper: {
              ...baseAdapter.keeper,
              stopSocket: (sock) =>
                Effect.sync(() => {
                  stoppedSockets.push(sock);
                }),
            },
            spawn: () => baseAdapter.keeper.attach({ socket: mockSocketPath, unit: "mock.scope" }),
          };

          const scope1 = yield* Scope.make();
          const mgr1 = yield* TerminalManager.makeWithOptions({
            logsDir,
            ptyAdapter: mockAdapter,
            shellResolver: () => "/bin/sh",
            subprocessInspector: () =>
              Effect.succeed({ hasRunningSubprocess: false, childCommand: null, processIds: [] }),
          }).pipe(Scope.provide(scope1));

          const snap1 = yield* mgr1.open({
            threadId: "t-proto",
            terminalId: DEFAULT_TERMINAL_ID,
            cwd: tmp,
            cols: 100,
            rows: 30,
          });
          assert.strictEqual(snap1.pid, childPid);

          // Split a 4-byte UTF-8 emoji across two separate STDOUT frames.
          const emojiBytes = Buffer.from("HI:🚀:END\n", "utf8");
          const rocketOffset = emojiBytes.indexOf(0xf0);
          activeSocket!.write(encodeFrame(1, emojiBytes.subarray(0, rocketOffset + 2)));
          activeSocket!.write(encodeFrame(1, emojiBytes.subarray(rocketOffset + 2)));
          const seen1 = yield* waitForOutput(mgr1, "t-proto", DEFAULT_TERMINAL_ID, "HI:🚀:END");
          expect(seen1).toContain("HI:🚀:END");

          yield* Scope.close(scope1, Exit.void);
          assert.isTrue(detached);

          // Buffer output while detached across server restart.
          heldChunks.push(Buffer.from("REPLAY_AFTER_RELOAD\n", "utf8"));

          // Place an unrecorded orphan terminal keeper socket in socketDir.
          const orphanSocketPath = path.join(
            socketDir,
            `${baseAdapter.keeper.socketPrefix}orphan0001.sock`,
          );
          NodeFS.writeFileSync(orphanSocketPath, "");

          // Simulate two repeated crashed boots (constructing TerminalManager without restoreKeptTerminals / reapOrphanKeepers).
          for (let attempt = 1; attempt <= 2; attempt += 1) {
            const crashedScope = yield* Scope.make();
            yield* TerminalManager.makeWithOptions({
              logsDir,
              ptyAdapter: mockAdapter,
              shellResolver: () => "/bin/sh",
              subprocessInspector: () =>
                Effect.succeed({ hasRunningSubprocess: false, childCommand: null, processIds: [] }),
            }).pipe(Scope.provide(crashedScope));
            yield* Scope.close(crashedScope, Exit.void);
            assert.isTrue(detached, `attempt ${attempt} must leave PTY keeper detached`);
            expect(
              NodeFS.readdirSync(baseAdapter.keeper.recordsDir).filter((f) => f.endsWith(".json")),
            ).toHaveLength(1);
            expect(receivedSignals).toEqual([]);
            expect(stoppedSockets).toEqual([]);
          }

          const scope2 = yield* Scope.make();
          const mgr2 = yield* TerminalManager.makeWithOptions({
            logsDir,
            ptyAdapter: mockAdapter,
            shellResolver: () => "/bin/sh",
            subprocessInspector: () =>
              Effect.succeed({ hasRunningSubprocess: false, childCommand: null, processIds: [] }),
          }).pipe(Scope.provide(scope2));
          yield* mgr2.restoreKeptTerminals!;
          expect(stoppedSockets).toEqual([]);
          yield* mgr2.reapOrphanKeepers!;
          expect(
            NodeFS.readdirSync(baseAdapter.keeper.recordsDir).filter((f) => f.endsWith(".json")),
          ).toHaveLength(0);
          expect(stoppedSockets).toEqual([orphanSocketPath]);

          const seen2 = yield* waitForOutput(
            mgr2,
            "t-proto",
            DEFAULT_TERMINAL_ID,
            "REPLAY_AFTER_RELOAD",
          );
          expect(seen2).toContain("HI:🚀:END");
          expect(seen2).toContain("REPLAY_AFTER_RELOAD");

          yield* mgr2.resize({
            threadId: "t-proto",
            terminalId: DEFAULT_TERMINAL_ID,
            cols: 140,
            rows: 42,
          });
          yield* mgr2.write({
            threadId: "t-proto",
            terminalId: DEFAULT_TERMINAL_ID,
            data: "cmd\n",
          });
          yield* mgr2.close({ threadId: "t-proto", terminalId: DEFAULT_TERMINAL_ID });
          yield* Scope.close(scope2, Exit.void);

          expect(receivedResizes).toContainEqual({ cols: 140, rows: 42 });
          expect(receivedInputs).toContain("cmd\n");
          expect(receivedSignals).toContain(15);
        }),
    );
  },
);

if (PTY_KEEPER_BIN !== undefined) {
  const keeperPath = PTY_KEEPER_BIN;

  it.layer(services, { excludeTestServices: true })(
    "KeeperPtyAdapter and TerminalManager smooth reload persistence",
    (it) => {
      it.effect("streams UTF-8, resizes, detaches, buffers output, and reattaches directly", () =>
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const tmp = yield* fs.makeTempDirectoryScoped({ prefix: "t3-kpa-direct-" });
          const stateDir = path.join(tmp, "state");
          const socketDir = path.join(tmp, "sock");
          yield* fs.makeDirectory(socketDir, { recursive: true });
          const trigger = path.join(tmp, "trigger");
          const done = path.join(tmp, "done");

          const adapter = KeeperPtyAdapter.makeKeeperPtyAdapter({
            keeperPath,
            stateDir,
            runtimeDir: socketDir,
            agentScope: AgentScope.defaultValue(),
          });

          const proc1 = yield* adapter.spawn({
            shell: "/bin/sh",
            args: [
              "-c",
              [
                'printf "UTF8=🚀 café 日本語\\n"',
                'printf "SIZE1=%s\\n" "$(stty size)"',
                `while [ ! -e "${trigger}" ]; do sleep 0.02; done`,
                'printf "DETACHED_BUF=ok\\n"',
                `touch "${done}"`,
                "IFS= read -r line",
                'printf "ECHO=%s SIZE2=%s\\n" "$line" "$(stty size)"',
                "exit 9",
              ].join("; "),
            ],
            cwd: tmp,
            cols: 88,
            rows: 26,
            env: { ...process.env },
          });
          assert.isTrue(KeeperPtyAdapter.isKeeperPtyProcess(proc1));
          if (!KeeperPtyAdapter.isKeeperPtyProcess(proc1)) return;
          assert.isAbove(proc1.pid, 0);
          assert.isTrue(proc1.device?.startsWith("/dev/") ?? false);

          const gotReady = yield* Deferred.make<string>();
          let out1 = "";
          const stop1 = proc1.onData((chunk) => {
            out1 += chunk;
            if (out1.includes("SIZE1=26 88")) {
              Deferred.doneUnsafe(gotReady, Effect.succeed(out1));
            }
          });
          const initialOut = yield* Deferred.await(gotReady);
          stop1();
          expect(initialOut).toContain("UTF8=🚀 café 日本語");

          const detachResult = yield* Effect.promise(() => proc1.detach());
          assert.isTrue(detachResult.detached);
          assert.isFalse(detachResult.exited);
          assert.isTrue(isPidAlive(proc1.pid));

          NodeFS.writeFileSync(trigger, "");
          yield* waitForFile(done);

          const probe = yield* adapter.keeper.probe(proc1.keeperSocket);
          assert.isTrue(probe.alive);
          assert.strictEqual(probe.childPid, proc1.pid);

          const proc2 = yield* adapter.keeper.attach({
            socket: proc1.keeperSocket,
            unit: proc1.keeperUnit,
          });
          assert.strictEqual(proc2.pid, proc1.pid);

          const gotBuffered = yield* Deferred.make<void>();
          const gotExit = yield* Deferred.make<PtyAdapter.PtyExitEvent>();
          let out2 = "";
          proc2.onData((chunk) => {
            out2 += chunk;
            if (out2.includes("DETACHED_BUF=ok")) {
              Deferred.doneUnsafe(gotBuffered, Effect.void);
            }
          });
          proc2.onExit((event) => Deferred.doneUnsafe(gotExit, Effect.succeed(event)));

          yield* Deferred.await(gotBuffered);
          proc2.resize(132, 41);
          proc2.write("after-reattach\n");
          const exitEvent = yield* Deferred.await(gotExit);

          expect(out2).toContain("DETACHED_BUF=ok");
          expect(out2).toContain("ECHO=after-reattach SIZE2=41 132");
          expect(exitEvent).toEqual({ exitCode: 9, signal: null });
          yield* waitForSocketRemoved(proc1.keeperSocket);
        }),
      );

      it.effect(
        "survives two consecutive TerminalManager reloads preserving live shell, buffered output, resize, write, and subprocess tracking",
        () =>
          Effect.gen(function* () {
            const fs = yield* FileSystem.FileSystem;
            const path = yield* Path.Path;
            const tmp = yield* fs.makeTempDirectoryScoped({ prefix: "t3-tm-reload-" });
            const stateDir = path.join(tmp, "state");
            const logsDir = path.join(stateDir, "logs", "terminals");
            const socketDir = path.join(tmp, "sock");
            yield* fs.makeDirectory(socketDir, { recursive: true });

            const trigger1 = path.join(tmp, "trigger1");
            const done1 = path.join(tmp, "done1");
            const trigger2 = path.join(tmp, "trigger2");
            const done2 = path.join(tmp, "done2");

            const threadId = "thread-reload-1";
            const terminalId = DEFAULT_TERMINAL_ID;
            const openEnv = { SECRET_API_KEY: "super-secret-value" };

            const createReloadableManager = (
              subprocessInspector?: (
                pid: number,
                shell: string | null,
              ) => Effect.Effect<{
                readonly hasRunningSubprocess: boolean;
                readonly childCommand: string | null;
                readonly processIds: ReadonlyArray<number>;
              }>,
            ) =>
              Effect.gen(function* () {
                const scope = yield* Scope.make();
                const adapter = KeeperPtyAdapter.makeKeeperPtyAdapter({
                  keeperPath,
                  stateDir,
                  runtimeDir: socketDir,
                  agentScope: AgentScope.defaultValue(),
                });
                const hostEnv = yield* HostProcess.Environment;
                const manager = yield* TerminalManager.makeWithOptions({
                  logsDir,
                  ptyAdapter: adapter,
                  shellResolver: () => "/bin/sh",
                  env: {
                    PATH: hostEnv.PATH ?? "/usr/bin:/bin",
                    HOME: hostEnv.HOME ?? tmp,
                    TERM: "xterm-256color",
                  },
                  subprocessPollIntervalMs: 50,
                  ...(subprocessInspector !== undefined ? { subprocessInspector } : {}),
                }).pipe(Scope.provide(scope));
                return { scope, manager, adapter };
              });

            const server1 = yield* createReloadableManager();
            const snap1 = yield* server1.manager.open({
              threadId,
              terminalId,
              cwd: tmp,
              cols: 96,
              rows: 28,
              env: openEnv,
            });
            assert.strictEqual(snap1.status, "running");
            const shellPid = snap1.pid!;
            assert.isAbove(shellPid, 0);

            yield* server1.manager.write({
              threadId,
              terminalId,
              data: 'KEEP_VAR=alive-across-reloads; printf "P1:%s:%s\\n" "$$" "$KEEP_VAR"\n',
            });
            yield* waitForOutput(
              server1.manager,
              threadId,
              terminalId,
              `P1:${shellPid}:alive-across-reloads`,
            );

            // Arm output that will be produced after Server 1 shuts down.
            yield* server1.manager.write({
              threadId,
              terminalId,
              data: `(while [ ! -e "${trigger1}" ]; do sleep 0.02; done; printf "DETACHED_1\\n"; touch "${done1}") &\n`,
            });
            yield* server1.manager.write({
              threadId,
              terminalId,
              data: 'printf "ARMED_1\\n"\n',
            });
            yield* waitForOutput(server1.manager, threadId, terminalId, "ARMED_1");

            // Smooth shutdown of Server 1: must detach instead of killing shellPid.
            yield* Scope.close(server1.scope, Exit.void);
            assert.isTrue(
              isPidAlive(shellPid),
              "shell PID must remain alive after Server 1 shutdown",
            );

            const recordFiles = NodeFS.readdirSync(server1.adapter.keeper.recordsDir).filter((f) =>
              f.endsWith(".json"),
            );
            expect(recordFiles).toHaveLength(1);
            const recordPath = path.join(server1.adapter.keeper.recordsDir, recordFiles[0]!);
            const recordRaw = NodeFS.readFileSync(recordPath, "utf8");
            expect(recordRaw).not.toContain("super-secret-value");
            expect(recordRaw).not.toContain("SECRET_API_KEY");
            expect(NodeFS.statSync(recordPath).mode & 0o777).toBe(0o600);

            // Emit output while NO server is running.
            NodeFS.writeFileSync(trigger1, "");
            yield* waitForFile(done1);

            const observedSubprocessPids: Array<number> = [];
            let reportSubprocessActive = false;
            const server2 = yield* createReloadableManager((pid) =>
              Effect.sync(() => {
                observedSubprocessPids.push(pid);
                return reportSubprocessActive
                  ? {
                      hasRunningSubprocess: true,
                      childCommand: "sleep",
                      processIds: [pid],
                    }
                  : {
                      hasRunningSubprocess: false,
                      childCommand: null,
                      processIds: [pid],
                    };
              }),
            );
            yield* server2.manager.restoreKeptTerminals!;
            yield* server2.manager.reapOrphanKeepers!;

            const meta2 = yield* server2.manager.listMetadata;
            expect(meta2).toEqual([
              expect.objectContaining({
                threadId,
                terminalId,
                status: "running",
                pid: shellPid,
                cwd: tmp,
              }),
            ]);

            // Calling open with the same env must keep the existing live shell, not restart it.
            const reopened2 = yield* server2.manager.open({
              threadId,
              terminalId,
              cwd: tmp,
              cols: 96,
              rows: 28,
              env: openEnv,
            });
            assert.strictEqual(reopened2.pid, shellPid);
            assert.strictEqual(reopened2.status, "running");

            const outAfterReload1 = yield* waitForOutput(
              server2.manager,
              threadId,
              terminalId,
              "DETACHED_1",
            );
            expect(outAfterReload1).toContain(`P1:${shellPid}:alive-across-reloads`);
            expect(outAfterReload1).toContain("DETACHED_1");

            // Subprocess activity polling must track the reattached real shell PID.
            const activitySeen = yield* Deferred.make<TerminalEvent>();
            const unsubActivity = yield* server2.manager.subscribe((event) =>
              event.type === "activity" && event.hasRunningSubprocess
                ? Deferred.succeed(activitySeen, event).pipe(Effect.asVoid)
                : Effect.void,
            );
            reportSubprocessActive = true;
            const activityEvent = yield* Deferred.await(activitySeen).pipe(
              Effect.ensuring(Effect.sync(unsubActivity)),
            );
            expect(activityEvent).toMatchObject({
              type: "activity",
              threadId,
              terminalId,
              hasRunningSubprocess: true,
              label: "sleep",
            });
            expect(observedSubprocessPids).toContain(shellPid);

            // Verify resize + live write + preserved shell variable on Server 2.
            yield* server2.manager.resize({ threadId, terminalId, cols: 124, rows: 38 });
            yield* server2.manager.write({
              threadId,
              terminalId,
              data: 'printf "P2:%s:%s:%s\\n" "$$" "$KEEP_VAR" "$(stty size)"\n',
            });
            yield* waitForOutput(
              server2.manager,
              threadId,
              terminalId,
              `P2:${shellPid}:alive-across-reloads:38 124`,
            );

            // Arm output for the 2nd consecutive reload.
            yield* server2.manager.write({
              threadId,
              terminalId,
              data: `(while [ ! -e "${trigger2}" ]; do sleep 0.02; done; printf "DETACHED_2\\n"; touch "${done2}") &\n`,
            });
            yield* server2.manager.write({
              threadId,
              terminalId,
              data: 'printf "ARMED_2\\n"\n',
            });
            yield* waitForOutput(server2.manager, threadId, terminalId, "ARMED_2");

            // Smooth shutdown of Server 2.
            yield* Scope.close(server2.scope, Exit.void);
            assert.isTrue(isPidAlive(shellPid), "shell PID must survive 2nd reload");

            NodeFS.writeFileSync(trigger2, "");
            yield* waitForFile(done2);

            const server3 = yield* createReloadableManager();
            yield* server3.manager.restoreKeptTerminals!;
            yield* server3.manager.reapOrphanKeepers!;
            const meta3 = yield* server3.manager.listMetadata;
            expect(meta3).toEqual([
              expect.objectContaining({
                threadId,
                terminalId,
                status: "running",
                pid: shellPid,
              }),
            ]);

            const outAfterReload2 = yield* waitForOutput(
              server3.manager,
              threadId,
              terminalId,
              "DETACHED_2",
            );
            expect(outAfterReload2).toContain(`P1:${shellPid}:alive-across-reloads`);
            expect(outAfterReload2).toContain("DETACHED_1");
            expect(outAfterReload2).toContain(`P2:${shellPid}:alive-across-reloads:38 124`);
            expect(outAfterReload2).toContain("DETACHED_2");

            yield* server3.manager.write({
              threadId,
              terminalId,
              data: 'printf "P3:%s:%s\\n" "$$" "$KEEP_VAR"\n',
            });
            yield* waitForOutput(
              server3.manager,
              threadId,
              terminalId,
              `P3:${shellPid}:alive-across-reloads`,
            );

            // Explicit close must actually terminate the kept shell and unlink its socket.
            yield* server3.manager.close({ threadId, terminalId });
            const exitedSockets = NodeFS.readdirSync(socketDir).filter((name) =>
              name.startsWith(server3.adapter.keeper.socketPrefix),
            );
            for (const name of exitedSockets) {
              yield* waitForSocketRemoved(path.join(socketDir, name));
            }
            yield* Scope.close(server3.scope, Exit.void);
          }),
      );

      it.effect("cleans up orphaned terminal keeper sockets on startup", () =>
        Effect.gen(function* () {
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const tmp = yield* fs.makeTempDirectoryScoped({ prefix: "t3-tm-orphan-" });
          const stateDir = path.join(tmp, "state");
          const logsDir = path.join(stateDir, "logs", "terminals");
          const socketDir = path.join(tmp, "sock");
          yield* fs.makeDirectory(socketDir, { recursive: true });

          const adapter = KeeperPtyAdapter.makeKeeperPtyAdapter({
            keeperPath,
            stateDir,
            runtimeDir: socketDir,
            agentScope: AgentScope.defaultValue(),
          });

          // Spawn and detach a keeper without writing any kept-terminals record.
          const orphanProc = yield* adapter.spawn({
            shell: "/bin/sh",
            args: ["-c", "exec sleep 600"],
            cwd: tmp,
            cols: 80,
            rows: 24,
            env: { ...process.env },
          });
          assert.isTrue(KeeperPtyAdapter.isKeeperPtyProcess(orphanProc));
          if (!KeeperPtyAdapter.isKeeperPtyProcess(orphanProc)) return;
          yield* Effect.promise(() => orphanProc.detach());
          assert.isTrue((yield* adapter.keeper.probe(orphanProc.keeperSocket)).alive);

          // Constructing TerminalManager alone must NOT reap sockets before startup completes.
          const scope = yield* Scope.make();
          const manager = yield* TerminalManager.makeWithOptions({
            logsDir,
            ptyAdapter: adapter,
            shellResolver: () => "/bin/sh",
          }).pipe(Scope.provide(scope));
          assert.isTrue((yield* adapter.keeper.probe(orphanProc.keeperSocket)).alive);

          // Post-startup orphan cleanup stops the unrecorded orphan socket.
          yield* manager.restoreKeptTerminals!;
          yield* manager.reapOrphanKeepers!;

          yield* waitForSocketRemoved(orphanProc.keeperSocket);
          assert.isFalse((yield* adapter.keeper.probe(orphanProc.keeperSocket)).alive);
          yield* Scope.close(scope, Exit.void);
        }),
      );

      it.effect(
        "replays buffered output and exit status when a kept terminal exited while detached",
        () =>
          Effect.gen(function* () {
            const fs = yield* FileSystem.FileSystem;
            const path = yield* Path.Path;
            const tmp = yield* fs.makeTempDirectoryScoped({ prefix: "t3-tm-exit-detached-" });
            const stateDir = path.join(tmp, "state");
            const logsDir = path.join(stateDir, "logs", "terminals");
            const socketDir = path.join(tmp, "sock");
            yield* fs.makeDirectory(socketDir, { recursive: true });
            const trigger = path.join(tmp, "trigger");
            const exitedFile = path.join(tmp, "exited");
            const threadId = "thread-exit-detached";
            const terminalId = DEFAULT_TERMINAL_ID;

            const adapter = KeeperPtyAdapter.makeKeeperPtyAdapter({
              keeperPath,
              stateDir,
              runtimeDir: socketDir,
              agentScope: AgentScope.defaultValue(),
            });

            const hostEnv = yield* HostProcess.Environment;
            const scope1 = yield* Scope.make();
            const mgr1 = yield* TerminalManager.makeWithOptions({
              logsDir,
              ptyAdapter: adapter,
              shellResolver: () => "/bin/sh",
              env: {
                PATH: hostEnv.PATH ?? "/usr/bin:/bin",
                HOME: hostEnv.HOME ?? tmp,
                TERM: "xterm-256color",
              },
              subprocessInspector: () =>
                Effect.succeed({ hasRunningSubprocess: false, childCommand: null, processIds: [] }),
            }).pipe(Scope.provide(scope1));

            yield* mgr1.open({ threadId, terminalId, cwd: tmp, cols: 80, rows: 24 });
            yield* mgr1.write({
              threadId,
              terminalId,
              data: `printf "BEFORE_EXIT\\n"; while [ ! -e "${trigger}" ]; do sleep 0.02; done; printf "FINAL_LINE\\n"; touch "${exitedFile}"; exit 7\n`,
            });
            yield* waitForOutput(mgr1, threadId, terminalId, "BEFORE_EXIT");

            yield* Scope.close(scope1, Exit.void);

            NodeFS.writeFileSync(trigger, "");
            yield* waitForFile(exitedFile);

            const scope2 = yield* Scope.make();
            const mgr2 = yield* TerminalManager.makeWithOptions({
              logsDir,
              ptyAdapter: adapter,
              shellResolver: () => "/bin/sh",
              env: {
                PATH: hostEnv.PATH ?? "/usr/bin:/bin",
                HOME: hostEnv.HOME ?? tmp,
                TERM: "xterm-256color",
              },
              subprocessInspector: () =>
                Effect.succeed({ hasRunningSubprocess: false, childCommand: null, processIds: [] }),
            }).pipe(Scope.provide(scope2));
            yield* mgr2.restoreKeptTerminals!;
            yield* mgr2.reapOrphanKeepers!;

            const exitedDeferred = yield* Deferred.make<{
              readonly history: string;
              readonly status: string;
              readonly exitCode: number | null;
            }>();
            let collectedHistory = "";
            const stop = yield* mgr2.observeStream({ threadId, terminalId }, (event) =>
              Effect.sync(() => {
                if (event.type === "snapshot") {
                  collectedHistory += event.snapshot.history;
                  if (event.snapshot.status === "exited") {
                    Deferred.doneUnsafe(
                      exitedDeferred,
                      Effect.succeed({
                        history: collectedHistory,
                        status: event.snapshot.status,
                        exitCode: event.snapshot.exitCode,
                      }),
                    );
                  }
                } else if (event.type === "output") {
                  collectedHistory += event.data;
                } else if (event.type === "exited") {
                  Deferred.doneUnsafe(
                    exitedDeferred,
                    Effect.succeed({
                      history: collectedHistory,
                      status: "exited",
                      exitCode: event.exitCode,
                    }),
                  );
                }
              }),
            );
            const finalState = yield* Deferred.await(exitedDeferred).pipe(
              Effect.ensuring(Effect.sync(stop)),
            );
            expect(finalState.status).toBe("exited");
            expect(finalState.exitCode).toBe(7);
            expect(finalState.history).toContain("BEFORE_EXIT");
            expect(finalState.history).toContain("FINAL_LINE");

            yield* Scope.close(scope2, Exit.void);
          }),
      );
    },
  );
}
