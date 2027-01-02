import { describe, expect, it } from "@effect/vitest";
import { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";

import { resolveThreadSpawner, type ThreadSpawnerThread } from "./threadSpawner.ts";

const threadId = ThreadId.make("thread:child");
const spawnerId = ThreadId.make("thread:spawner");
const otherId = ThreadId.make("thread:other");
const remoteEnvId = EnvironmentId.make("env:remote");

function topLevelThread(overrides: Partial<ThreadSpawnerThread> = {}): ThreadSpawnerThread {
  return {
    id: threadId,
    createdBy: "agent",
    lineage: {
      parentThreadId: null,
    },
    ...overrides,
  };
}

describe("resolveThreadSpawner", () => {
  it("returns explicit spawnedBy for local and linked top-level threads", () => {
    expect(
      resolveThreadSpawner(
        topLevelThread({
          spawnedBy: { threadId: spawnerId, title: "Coordinator" },
        }),
      ),
    ).toEqual({
      threadId: spawnerId,
      environmentId: null,
      fallbackTitle: "Coordinator",
    });

    expect(
      resolveThreadSpawner(
        topLevelThread({
          spawnedBy: { threadId: spawnerId, environmentId: remoteEnvId, title: "Remote boss" },
        }),
      ),
    ).toEqual({
      threadId: spawnerId,
      environmentId: remoteEnvId,
      fallbackTitle: "Remote boss",
    });
  });

  it("falls back to the earliest user message senderThreadId or linkedSender for legacy agent-created threads", () => {
    const tEarly = DateTime.makeUnsafe("2026-10-01T10:00:00.000Z");
    const tLate = DateTime.makeUnsafe("2026-10-01T11:00:00.000Z");

    expect(
      resolveThreadSpawner(topLevelThread(), [
        { role: "assistant", createdAt: tEarly },
        { role: "user", createdAt: tLate, senderThreadId: otherId },
        { role: "user", createdAt: tEarly, senderThreadId: spawnerId },
      ]),
    ).toEqual({
      threadId: spawnerId,
      environmentId: null,
      fallbackTitle: null,
    });

    expect(
      resolveThreadSpawner(topLevelThread(), [
        {
          role: "user",
          createdAt: "2026-10-01T10:00:00.000Z",
          linkedSender: {
            environmentId: remoteEnvId,
            threadId: spawnerId,
            title: "Linked agent",
          },
        },
      ]),
    ).toEqual({
      threadId: spawnerId,
      environmentId: remoteEnvId,
      fallbackTitle: "Linked agent",
    });
  });

  it("returns null for idle/user-created threads without spawnedBy", () => {
    expect(resolveThreadSpawner(topLevelThread(), [])).toBeNull();
    expect(
      resolveThreadSpawner(topLevelThread({ createdBy: "user" }), [
        { role: "user", senderThreadId: spawnerId },
      ]),
    ).toBeNull();
  });

  it("returns null for subagents, forks, side chats, workflow runs, and remote delegated threads", () => {
    const withSpawner = { spawnedBy: { threadId: spawnerId, title: "Boss" } };

    expect(
      resolveThreadSpawner(
        topLevelThread({
          ...withSpawner,
          lineage: { parentThreadId: spawnerId },
        }),
      ),
    ).toBeNull();

    expect(
      resolveThreadSpawner(
        topLevelThread({
          ...withSpawner,
          lineage: { parentThreadId: null, sideChat: true },
        }),
      ),
    ).toBeNull();

    expect(
      resolveThreadSpawner(
        topLevelThread({
          ...withSpawner,
          lineage: { parentThreadId: null, workflowStep: true },
        }),
      ),
    ).toBeNull();

    expect(
      resolveThreadSpawner(
        topLevelThread({
          ...withSpawner,
          delegatedFrom: { environmentId: remoteEnvId, threadId: spawnerId, title: "Boss" },
        }),
      ),
    ).toBeNull();

    expect(
      resolveThreadSpawner(
        topLevelThread({
          ...withSpawner,
          workflowRun: {
            environmentId: remoteEnvId,
            runId: "run:1",
            workflow: "ci",
            step: "lint",
          },
        }),
      ),
    ).toBeNull();
  });
});
