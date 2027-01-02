import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Sink from "effect/Sink";
import * as TestClock from "effect/testing/TestClock";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as HostProcess from "@t3tools/shared/HostProcess";

import {
  makeAcpClientTerminals,
  resolveEmbeddedTerminalContent,
  type AcpClientTerminals,
} from "./clientTerminals.ts";

const withTerminals = <A, E>(use: (terminals: AcpClientTerminals) => Effect.Effect<A, E>) =>
  Effect.gen(function* () {
    const terminals = yield* makeAcpClientTerminals({
      defaultCwd: process.cwd(),
      providerSessionId: "provider/session",
    });
    return yield* use(terminals).pipe(Effect.ensuring(terminals.disposeAll));
  }).pipe(Effect.provide(NodeServices.layer));

describe("AcpClientTerminals", () => {
  it.live("sends EOF to the command and reports its output and exit status", () =>
    withTerminals((terminals) =>
      Effect.gen(function* () {
        const created = yield* terminals.create({
          sessionId: "session",
          command: process.execPath,
          args: [
            "-e",
            "process.stdin.on('end', () => { console.log('hello from acp'); process.exitCode = 3; }).resume();",
          ],
        });

        const exit = yield* terminals.waitForExit({
          sessionId: "session",
          terminalId: created.terminalId,
        });
        expect(exit.exitCode).toBe(3);

        const output = yield* terminals.output({
          sessionId: "session",
          terminalId: created.terminalId,
        });
        expect(output.output).toContain("hello from acp");
        expect(output.truncated).toBe(false);
        expect(output.exitStatus?.exitCode).toBe(3);
      }),
    ),
  );

  it.live("resolves terminal environment from the requesting ACP session", () =>
    Effect.gen(function* () {
      const inheritedEnvironment = yield* HostProcess.Environment;
      const terminals = yield* makeAcpClientTerminals({
        defaultCwd: process.cwd(),
        providerSessionId: "provider/session",
        environmentForSession: (sessionId) =>
          sessionId === "unknown"
            ? undefined
            : {
                T3_ACP_MCP_AUTHORIZATION: sessionId === "session-a" ? "token-a" : "token-b",
                T3CODE_THREAD_ID: sessionId,
              },
      });
      yield* Effect.addFinalizer(() => terminals.disposeAll);
      inheritedEnvironment.T3_TEST_INHERITED = "refreshed";

      for (const [sessionId, expected] of [
        [
          "session-a",
          "token-a||session-a|refreshed|T3CODE_LISTENER_OWNER=provider%2Fsession|T3_TEST_OVERRIDE=request",
        ],
        [
          "session-b",
          "token-b||session-b|refreshed|T3CODE_LISTENER_OWNER=provider%2Fsession|T3_TEST_OVERRIDE=request",
        ],
        [
          "unknown",
          "|||refreshed|T3CODE_LISTENER_OWNER=provider%2Fsession|T3_TEST_OVERRIDE=inherited",
        ],
      ] as const) {
        const created = yield* terminals.create({
          sessionId,
          command: process.execPath,
          args: [
            "-e",
            "const env = process.env; process.stdout.write([env.T3_ACP_MCP_AUTHORIZATION ?? '', env.t3_Acp_Mcp_Endpoint ?? '', env.T3CODE_THREAD_ID ?? '', env.T3_TEST_INHERITED, ...Object.keys(env).filter((name) => ['T3_TEST_OVERRIDE', 'T3CODE_LISTENER_OWNER'].includes(name.toUpperCase())).map((name) => name + '=' + env[name])].join('|'))",
          ],
          ...(sessionId === "unknown"
            ? {}
            : {
                env: [
                  { name: "T3Code_Listener_Owner", value: "request-owner" },
                  { name: "T3_TEST_OVERRIDE", value: "first" },
                  { name: "t3_Test_Override", value: "second" },
                  { name: "T3_TEST_OVERRIDE", value: "request" },
                ],
              }),
        });
        yield* terminals.waitForExit({ sessionId, terminalId: created.terminalId });
        const output = yield* terminals.output({ sessionId, terminalId: created.terminalId });
        expect(output.output).toBe(expected);
      }
    }).pipe(
      Effect.provideService(HostProcess.Environment, {
        ...process.env,
        T3_ACP_MCP_AUTHORIZATION: "launching-thread-token",
        t3_Acp_Mcp_Endpoint: "launching-thread-endpoint",
        T3CODE_THREAD_ID: "launching-thread",
        T3CODE_LISTENER_OWNER: "launching-session",
        T3_TEST_INHERITED: "kept",
        T3_TEST_OVERRIDE: "inherited",
      }),
      // Exercise Windows' case-insensitive variable names on every OS.
      Effect.provideService(HostProcess.Platform, "win32"),
      Effect.provide(NodeServices.layer),
    ),
  );

  it.live("runs Devin shell source with arguments, pipes, and session fallback variables", () =>
    Effect.gen(function* () {
      const terminals = yield* makeAcpClientTerminals({
        defaultCwd: process.cwd(),
        providerSessionId: "provider/session",
        shellCommands: true,
        environmentForSession: () => ({ T3_ACP_MCP_NODE: "mailbox-probe" }),
      });
      yield* Effect.addFinalizer(() => terminals.disposeAll);
      const terminal = yield* terminals.create({
        sessionId: "devin",
        command: 'printf "%s\\n" "$T3_ACP_MCP_NODE" | tr a-z A-Z',
      });
      const exit = yield* terminals.waitForExit({ sessionId: "devin", ...terminal });
      const output = yield* terminals.output({ sessionId: "devin", ...terminal });
      expect(exit.exitCode).toBe(0);
      expect(output.output.trim()).toBe("MAILBOX-PROBE");
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.live.each([{ text: "a".repeat(64) + "TAIL", limit: 16 }])(
    "truncates buffered output from the beginning at the $limit byte limit",
    ({ text, limit }) =>
      withTerminals((terminals) =>
        Effect.gen(function* () {
          const created = yield* terminals.create({
            sessionId: "session",
            command: process.execPath,
            // One write per timer tick so the buffer trims across many chunks.
            args: [
              "-e",
              `const t = ${JSON.stringify(text)}; let i = 0; const w = () => { if (i < t.length) { process.stdout.write(t[i++]); setTimeout(w); } }; w();`,
            ],
            outputByteLimit: limit,
          });
          yield* terminals.waitForExit({ sessionId: "session", terminalId: created.terminalId });

          const output = yield* terminals.output({
            sessionId: "session",
            terminalId: created.terminalId,
          });
          expect(output.truncated).toBe(true);
          expect(output.output).toBe(text.slice(-limit));
        }),
      ),
  );

  it.live("trims released snapshots before output the agent can still request", () =>
    withTerminals((terminals) =>
      Effect.gen(function* () {
        const sessionId = "session";
        const limit = 8 * 1024 * 1024;
        const run = Effect.fnUntraced(function* (bytes: number) {
          const terminal = yield* terminals.create({
            sessionId,
            command: process.execPath,
            args: ["-e", `process.stdout.write(Buffer.alloc(${bytes}, 97))`],
            outputByteLimit: limit,
          });
          const request = { sessionId, ...terminal };
          yield* terminals.waitForExit(request);
          return request;
        });
        const pending = yield* run(4);
        const released = yield* run(limit);
        yield* terminals.release(released);
        yield* run(limit);

        const result = yield* terminals.output(pending);
        expect(result.output).toBe("aaaa");
        expect(result.truncated).toBe(false);
        const snapshot = terminals.readOutputSnapshot(sessionId, released.terminalId);
        expect(snapshot?.truncated).toBe(true);
        expect(snapshot?.output.length).toBe(limit - 4);
      }),
    ),
  );

  it.live("kills long-running commands and rejects released terminal handles", () =>
    withTerminals((terminals) =>
      Effect.gen(function* () {
        const created = yield* terminals.create({
          sessionId: "session",
          command: process.execPath,
          args: ["-e", "setInterval(() => {}, 1000);"],
        });
        yield* terminals.kill({ sessionId: "session", terminalId: created.terminalId });
        const exit = yield* terminals.waitForExit({
          sessionId: "session",
          terminalId: created.terminalId,
        });
        expect(exit.exitCode === 0 ? null : exit.exitCode).not.toBe(0);
        // Windows has no signals: a killed process only reports an exit code.
        if (yield* HostProcess.isWindows) {
          expect(exit.signal).toBeNull();
        } else {
          expect(exit.signal).toBe("SIGTERM");
        }

        yield* terminals.release({ sessionId: "session", terminalId: created.terminalId });
        const rejected = yield* Effect.flip(
          terminals.output({ sessionId: "session", terminalId: created.terminalId }),
        );
        expect(rejected.message).toContain("unknown terminal ID");

        expect(terminals.readOutputSnapshot("session", created.terminalId)).toBeDefined();
      }),
    ),
  );

  it.effect("answers wait_for_exit when a background child keeps the output pipes open", () =>
    Effect.gen(function* () {
      // Models `sh -c "setsid server & echo done"`: sh exits, the orphan inherits stdout/stderr.
      const orphanExited = yield* Deferred.make<void>();
      const heldOpen = Stream.fromEffectDrain(Deferred.await(orphanExited));
      const child = ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(1),
        exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(0)),
        exitStatus: Effect.succeed({ _tag: "Exited", code: ChildProcessSpawner.ExitCode(0) }),
        isRunning: Effect.succeed(false),
        kill: () => Effect.void,
        stdin: Sink.drain,
        stdout: Stream.make(new TextEncoder().encode("done\n")).pipe(Stream.concat(heldOpen)),
        stderr: heldOpen,
        all: Stream.empty,
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
        unref: Effect.succeed(Effect.void),
      });
      const terminals = yield* makeAcpClientTerminals({
        defaultCwd: process.cwd(),
        providerSessionId: "provider/session",
      }).pipe(
        Effect.provideService(
          ChildProcessSpawner.ChildProcessSpawner,
          ChildProcessSpawner.make(() => Effect.succeed(child)),
        ),
      );
      yield* Effect.addFinalizer(() =>
        Deferred.succeed(orphanExited, undefined).pipe(Effect.andThen(terminals.disposeAll)),
      );
      const terminal = yield* terminals.create({ sessionId: "session", command: "fixture" });
      const request = { sessionId: "session", ...terminal };
      const waiting = yield* terminals.waitForExit(request).pipe(Effect.forkChild);

      yield* TestClock.adjust("5 seconds");
      expect(waiting.pollUnsafe()).toBeDefined();
      expect(yield* Fiber.join(waiting)).toEqual({ exitCode: 0, signal: null });
      const output = yield* terminals.output(request);
      expect(output.output).toBe("done\n");
      expect(output.exitStatus).toEqual({ exitCode: 0, signal: null });
    }),
  );

  it.effect.each([{ deadline: "default", forceKillAfter: undefined, deadlineMillis: 5000 }])(
    "waits for the $deadline deadline before force-killing a SIGTERM-ignoring terminal",
    ({ forceKillAfter, deadlineMillis }) =>
      Effect.gen(function* () {
        const exited = yield* Deferred.make<ChildProcessSpawner.ExitCode>();
        const child = ChildProcessSpawner.makeHandle({
          pid: ChildProcessSpawner.ProcessId(1),
          exitCode: Deferred.await(exited),
          exitStatus: Effect.map(Deferred.await(exited), (code) => ({
            _tag: "Exited",
            code,
          })),
          isRunning: Deferred.isDone(exited).pipe(Effect.map((done) => !done)),
          // Model a process that only exits when the spawner escalates after its deadline.
          kill: (options) =>
            options?.forceKillAfter === undefined
              ? Deferred.await(exited).pipe(Effect.asVoid)
              : Effect.sleep(options.forceKillAfter).pipe(
                  Effect.andThen(Deferred.succeed(exited, ChildProcessSpawner.ExitCode(137))),
                  Effect.asVoid,
                ),
          stdin: Sink.drain,
          stdout: Stream.empty,
          stderr: Stream.empty,
          all: Stream.empty,
          getInputFd: () => Sink.drain,
          getOutputFd: () => Stream.empty,
          unref: Effect.succeed(Effect.void),
        });
        const terminals = yield* makeAcpClientTerminals({
          defaultCwd: process.cwd(),
          providerSessionId: "provider/session",
          ...(forceKillAfter === undefined ? {} : { forceKillAfter }),
        }).pipe(
          Effect.provideService(
            ChildProcessSpawner.ChildProcessSpawner,
            ChildProcessSpawner.make(() => Effect.succeed(child)),
          ),
        );
        yield* Effect.addFinalizer(() =>
          Deferred.succeed(exited, ChildProcessSpawner.ExitCode(137)).pipe(
            Effect.andThen(terminals.disposeAll),
          ),
        );
        const terminal = yield* terminals.create({
          sessionId: "session",
          command: "ignores-SIGTERM",
        });
        const request = { sessionId: "session", ...terminal };
        const killing = yield* terminals.kill(request).pipe(Effect.forkChild);
        const waiting = yield* terminals.waitForExit(request).pipe(Effect.forkChild);

        yield* TestClock.adjust(deadlineMillis - 1);
        expect(yield* child.isRunning).toBe(true);
        expect(killing.pollUnsafe()).toBeUndefined();
        expect(waiting.pollUnsafe()).toBeUndefined();
        yield* TestClock.adjust("1 millis");
        expect(yield* child.isRunning).toBe(false);
        yield* Fiber.join(killing);
        expect(yield* Fiber.join(waiting)).toEqual({ exitCode: 137, signal: null });
      }),
  );

  it.live("rejects terminal handles from a different ACP session", () =>
    withTerminals((terminals) =>
      Effect.gen(function* () {
        const created = yield* terminals.create({
          sessionId: "owner-session",
          command: process.execPath,
          args: ["-e", "process.stdout.write('owned');"],
        });
        const foreignRequest = {
          sessionId: "foreign-session",
          terminalId: created.terminalId,
        };
        const results = yield* Effect.forEach(
          [
            terminals.output(foreignRequest),
            terminals.waitForExit(foreignRequest),
            terminals.kill(foreignRequest),
            terminals.release(foreignRequest),
          ],
          (effect) => effect.pipe(Effect.result),
          { concurrency: "unbounded" },
        );

        expect(results.every(Result.isFailure)).toBe(true);
        expect(terminals.readOutputSnapshot("foreign-session", created.terminalId)).toBeUndefined();
        expect(terminals.readOutputSnapshot("owner-session", created.terminalId)).toBeDefined();
      }),
    ),
  );

  it.live(
    "detaches and restores keeper-backed client terminals across reload without killing them",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          if ((yield* HostProcess.Platform) === "win32") return;
          const fs = yield* FileSystem.FileSystem;
          const path = yield* Path.Path;
          const dir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-acp-term-keeper-" });
          const keeperScript = path.join(dir, "fake-keeper.mjs");
          const socketPath = path.join(dir, "term-1.sock");
          const gateFile = path.join(dir, "finish.flag");
          const shim = `
import * as fs from "node:fs";
import * as net from "node:net";
import { spawn } from "node:child_process";

const mode = process.argv[2];
const sock = process.argv[3];
if (mode === "launch") {
  const sep = process.argv.indexOf("--");
  const serveCmd = process.argv.slice(sep + 1);
  const serveSep = serveCmd.indexOf("--");
  const childCmd = serveCmd.slice(serveSep + 1);
  const bg = spawn(process.execPath, [process.argv[1], "daemon", sock, "--", ...childCmd], {
    detached: true,
    stdio: "ignore",
  });
  bg.unref();
  for (let i = 0; i < 100; i++) {
    if (fs.existsSync(sock)) break;
    await new Promise((r) => setTimeout(r, 15));
  }
  attach(sock);
} else if (mode === "attach") {
  attach(sock);
} else if (mode === "daemon") {
  const sep = process.argv.indexOf("--");
  const [cmd, ...args] = process.argv.slice(sep + 1);
  let frontend = null;
  let exitCode = null;
  const held = [];
  const child = spawn(cmd, args, { stdio: ["ignore", "pipe", "pipe"] });
  const push = (buf) => {
    const line = JSON.stringify({ t: "out", d: buf.toString("utf8") }) + "\\n";
    if (frontend) frontend.write(line);
    else held.push(line);
  };
  child.stdout.on("data", push);
  child.stderr.on("data", push);
  child.once("exit", (code) => {
    exitCode = code ?? 0;
    const line = JSON.stringify({ t: "exit", c: exitCode }) + "\\n";
    if (frontend) {
      frontend.write(line);
      frontend.end();
      server.close();
      try { fs.unlinkSync(sock); } catch {}
      process.exit(0);
    } else {
      held.push(line);
    }
  });
  const server = net.createServer((client) => {
    frontend = client;
    while (held.length > 0) client.write(held.shift());
    if (exitCode !== null) {
      client.end();
      server.close();
      try { fs.unlinkSync(sock); } catch {}
      process.exit(0);
    }
    client.on("close", () => {
      if (frontend === client) frontend = null;
    });
  });
  server.listen(sock);
}

function attach(sockPath) {
  const client = net.connect(sockPath);
  let detached = false;
  process.on("SIGUSR1", () => {
    detached = true;
    client.end();
    process.exit(75);
  });
  let buf = "";
  client.setEncoding("utf8").on("data", (chunk) => {
    buf += chunk;
    const lines = buf.split("\\n");
    buf = lines.pop() ?? "";
    for (const line of lines) {
      if (!line) continue;
      const msg = JSON.parse(line);
      if (msg.t === "out") process.stdout.write(msg.d);
      if (msg.t === "exit") process.exit(msg.c);
    }
  });
  client.on("error", () => {
    if (!detached) process.exit(125);
  });
}
`;
          yield* fs.writeFileString(keeperScript, `#!/usr/bin/env node\n${shim}`, { mode: 0o755 });
          const keeper = {
            keeperPath: keeperScript,
            socketForTerminal: () => socketPath,
          };
          const terminals1 = yield* makeAcpClientTerminals({
            defaultCwd: dir,
            providerSessionId: "provider/session-reload",
            keeper,
          });
          const childScript = `
const fs = require("node:fs");
process.stdout.write("phase-1\\n");
const t = setInterval(() => {
  if (fs.existsSync(${JSON.stringify(gateFile)})) {
    clearInterval(t);
    process.stdout.write("phase-2\\n");
    process.exit(0);
  }
}, 20);
`;
          const created = yield* terminals1.create({
            sessionId: "sess-reload",
            command: process.execPath,
            args: ["-e", childScript],
          });
          yield* Effect.promise(() =>
            expect
              .poll(
                () =>
                  terminals1.readOutputSnapshot("sess-reload", created.terminalId)?.output ?? "",
              )
              .toContain("phase-1"),
          );
          expect(terminals1.hasLiveTerminals()).toBe(true);

          terminals1.detachLiveNow();
          const snapshots = terminals1.snapshot();
          yield* terminals1.detachAll;
          expect(snapshots).toHaveLength(1);
          expect(snapshots[0]?.socket).toBe(socketPath);
          expect(snapshots[0]?.output).toContain("phase-1");

          const terminals2 = yield* makeAcpClientTerminals({
            defaultCwd: dir,
            providerSessionId: "provider/session-reload",
            keeper,
          });
          yield* Effect.addFinalizer(() => terminals2.disposeAll);
          yield* terminals2.restoreSnapshot(snapshots);
          expect(terminals2.hasLiveTerminals()).toBe(true);
          yield* fs.writeFileString(gateFile, "go");
          const exitStatus = yield* terminals2.waitForExit({
            sessionId: "sess-reload",
            terminalId: created.terminalId,
          });
          expect(exitStatus).toEqual({ exitCode: 0, signal: null });
          const out2 = yield* terminals2.output({
            sessionId: "sess-reload",
            terminalId: created.terminalId,
          });
          expect(out2.output).toContain("phase-1");
          expect(out2.output).toContain("phase-2");
          expect(terminals2.hasLiveTerminals()).toBe(false);
        }).pipe(Effect.provide(NodeServices.layer)),
      ),
  );
});

describe("resolveEmbeddedTerminalContent", () => {
  it("rewrites terminal content into text from the buffered snapshot", () => {
    const notification = {
      sessionId: "session",
      update: {
        sessionUpdate: "tool_call_update" as const,
        toolCallId: "call-1",
        content: [
          { type: "content" as const, content: { type: "text" as const, text: "before" } },
          { type: "terminal" as const, terminalId: "t3-term-1" },
          { type: "terminal" as const, terminalId: "t3-term-unknown" },
        ],
      },
    };

    const resolved = resolveEmbeddedTerminalContent(notification, (sessionId, terminalId) =>
      sessionId === "session" && terminalId === "t3-term-1"
        ? { output: "compiled 3 files", truncated: false, exitStatus: undefined }
        : undefined,
    );

    expect(resolved.update).toMatchObject({
      content: [
        { type: "content", content: { type: "text", text: "before" } },
        { type: "content", content: { type: "text", text: "compiled 3 files" } },
        { type: "content", content: { type: "text", text: "[terminal t3-term-unknown]" } },
      ],
    });
  });
});
