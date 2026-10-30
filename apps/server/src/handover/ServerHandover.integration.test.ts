// @effect-diagnostics nodeBuiltinImport:off - Runs real server processes that hand native handles to each other.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeReadline from "node:readline";

import { afterEach, describe, expect, it } from "@effect/vitest";

const next = (
  emitter: { once(event: string, listener: (...args: Array<unknown>) => void): unknown },
  event: string,
) => new Promise<Array<unknown>>((resolve) => emitter.once(event, (...args) => resolve(args)));

import { handoverSocketPath, type ReloadResult } from "./ServerHandover.ts";

const FIXTURE = NodePath.join(import.meta.dirname, "testkit", "replaceableServer.ts");

interface Serving {
  readonly serving: number;
  readonly port: number;
  readonly provider: number;
}

const started: Array<number> = [];

afterEach(() => {
  for (const pid of started.splice(0)) {
    try {
      process.kill(pid, "SIGKILL");
    } catch {}
  }
});

const startServer = () => {
  const stateDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-handover-"));
  const env: NodeJS.ProcessEnv = { ...process.env, T3_TEST_STATE_DIR: stateDir };
  delete env.XDG_RUNTIME_DIR;
  delete env.NOTIFY_SOCKET;
  const server = NodeChildProcess.spawn(process.execPath, [FIXTURE], {
    env,
    stdio: ["ignore", "pipe", "inherit"],
  });
  started.push(server.pid ?? 0);
  // Successors inherit this stdout, so every server in the chain reports here.
  const reports = NodeReadline.createInterface({ input: server.stdout });
  const serving = async (): Promise<Serving> => {
    const [line] = (await next(reports, "line")) as [string];
    const report = JSON.parse(line) as Serving;
    started.push(report.serving, report.provider);
    return report;
  };
  return { server, env, stateDir, serving };
};

const reload = (stateDir: string, env: NodeJS.ProcessEnv) =>
  new Promise<ReloadResult>((resolve, reject) => {
    // The fixture runs without XDG_RUNTIME_DIR, so its socket lives in the state dir.
    const socket = NodeNet.connect(handoverSocketPath(stateDir, ""));
    let reply = "";
    socket.setEncoding("utf8");
    socket.on("data", (chunk: string) => {
      reply += chunk;
    });
    socket.on("end", () => resolve(JSON.parse(reply) as ReloadResult));
    socket.on("error", reject);
    socket.write(`${JSON.stringify({ command: process.execPath, args: [FIXTURE], env })}\n`);
  });

const ask = (port: number) =>
  new Promise<string>((resolve, reject) => {
    const socket = NodeNet.connect(port, "127.0.0.1");
    let reply = "";
    socket.setEncoding("utf8");
    socket.on("data", (chunk: string) => {
      reply += chunk;
    });
    socket.on("end", () => resolve(reply.trim()));
    socket.on("error", reject);
  });

describe("server handover", () => {
  it("hands its listener and provider to a new process, then only relays the provider's exit", async () => {
    const { server, env, stateDir, serving } = startServer();
    const first = await serving();
    expect(await ask(first.port)).toBe(`${first.serving} ${first.provider} echo-${first.serving}`);

    const successor = serving();
    expect(await reload(stateDir, env)).toEqual({ ok: true });
    const second = await successor;
    expect(second.serving).not.toBe(first.serving);
    expect(second.provider).toBe(first.provider);
    expect(await ask(first.port)).toBe(
      `${second.serving} ${first.provider} echo-${second.serving}`,
    );

    const predecessorExit = next(server, "exit");
    process.kill(first.provider, "SIGTERM");
    await predecessorExit;
  });

  it("serves again on its own listener and provider when the new process dies", async () => {
    const { env, stateDir, serving } = startServer();
    const first = await serving();

    // The successor dies after the predecessor stopped serving and handed everything over.
    const resumed = serving();
    const failingSuccessor = { ...env, T3_TEST_FAIL_AFTER_TAKEOVER: "1" };
    const result = await reload(stateDir, failingSuccessor);
    expect(result.ok).toBe(false);
    const again = await resumed;
    // The failing successor reports before it exits; the predecessor reports after it resumes.
    const report = again.serving === first.serving ? again : await serving();
    expect(report.serving).toBe(first.serving);
    expect(report.provider).toBe(first.provider);
    expect(await ask(first.port)).toBe(`${first.serving} ${first.provider} echo-${first.serving}`);
  });
});
