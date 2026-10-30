// @effect-diagnostics nodeBuiltinImport:off - Exercises native child stdio handles.
import * as NodeChildProcess from "node:child_process";

import { afterEach, describe, expect, it } from "@effect/vitest";

const next = (
  emitter: { once(event: string, listener: (...args: Array<unknown>) => void): unknown },
  event: string,
) => new Promise<Array<unknown>>((resolve) => emitter.once(event, (...args) => resolve(args)));

import { ProviderChild } from "./providerChild.ts";

const spawned: Array<NodeChildProcess.ChildProcess> = [];

const spawnCat = () => {
  const child = NodeChildProcess.spawn("cat", [], { stdio: ["pipe", "pipe", "ignore"] });
  spawned.push(child);
  return child;
};

const nextChunk = async (child: ProviderChild) => String((await next(child.stdout, "data"))[0]);

afterEach(() => {
  for (const child of spawned.splice(0)) child.kill("SIGKILL");
});

describe("ProviderChild", () => {
  it("delivers output only up to the last complete line", async () => {
    const child = ProviderChild.fromSpawned(spawnCat());
    child.stdin.write('{"a":1}\n{"b":');
    expect(await nextChunk(child)).toBe('{"a":1}\n');
    child.stdin.write("2}\n");
    expect(await nextChunk(child)).toBe('{"b":2}\n');
  });

  it("hands over unread output and ignores the old adapter afterwards", async () => {
    const raw = spawnCat();
    const child = ProviderChild.fromSpawned(raw);
    child.stdin.write("first\nsecond-half");
    expect(await nextChunk(child)).toBe("first\n");
    const streams = await child.detach();
    expect(streams.pending.toString()).toBe("second-half");
    // Teardown of the old adapter must neither reach nor stop the process.
    child.stdin.write("dropped\n");
    expect(child.kill()).toBe(false);

    const adopted = ProviderChild.adopt(raw.pid ?? 0, streams);
    adopted.activate();
    adopted.stdin.write("-done\n");
    expect(await nextChunk(adopted)).toBe("second-half-done\n");
    expect(adopted.pid).toBe(raw.pid);
  });

  it("keeps an adopted process untouched until its takeover is confirmed", async () => {
    const raw = spawnCat();
    const streams = await ProviderChild.fromSpawned(raw).detach();
    const adopted = ProviderChild.adopt(raw.pid ?? 0, streams);
    expect(adopted.kill()).toBe(false);
    adopted.stdin.write("held\n");
    const delivered = nextChunk(adopted);
    adopted.activate();
    expect(await delivered).toBe("held\n");
    adopted.exited({ code: 0, signal: null });
    expect(adopted.exitCode).toBe(0);
  });
});
