import { describe, expect, it } from "vite-plus/test";
import { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as DateTime from "effect/DateTime";

import {
  deriveThreadRelationshipGraph,
  immediateThreadRelationships,
  resolveMergeBackTargetThreadId,
  selectLatestSubagentsByChildThread,
  threadRelationshipRowStatus,
} from "./threadRelationships.ts";

describe("thread relationships", () => {
  it.each([["running", "completed"]])(
    "keeps parent %s independent of child %s",
    (parentStatus, childStatus) => {
      const parent = ThreadId.make("parent");
      const child = ThreadId.make("child");
      const graph = deriveThreadRelationshipGraph({
        threads: [
          {
            id: parent,
            activityRunStatus: parentStatus,
            status: "cancelled",
            lineage: { parentThreadId: null },
          },
          {
            id: child,
            activityRunStatus: childStatus,
            lineage: { parentThreadId: parent, relationshipToParent: "fork" },
          },
        ] as never,
        projection: null,
      });
      expect(
        threadRelationshipRowStatus(graph, immediateThreadRelationships(graph, child)[0]!),
      ).toBe(parentStatus);
      expect(
        threadRelationshipRowStatus(graph, immediateThreadRelationships(graph, parent)[0]!),
      ).toBe(childStatus);
    },
  );

  it.each(["fork", "subagent"] as const)(
    "keeps the parent edge of an opened %s omitted from the shell",
    (relationshipToParent) => {
      const parent = ThreadId.make("parent");
      const child = ThreadId.make("omitted-child");
      const projection = {
        thread: {
          id: child,
          forkedFrom:
            relationshipToParent === "fork"
              ? { type: "run", threadId: parent, runId: "source-run" }
              : null,
          lineage: { rootThreadId: parent, parentThreadId: parent, relationshipToParent },
        },
        subagents: [],
        contextTransfers: [],
      } as never;
      const graph = deriveThreadRelationshipGraph({ threads: [], projection });
      expect(immediateThreadRelationships(graph, child)).toEqual([
        expect.objectContaining({
          threadId: parent,
          edge: expect.objectContaining({
            sourceThreadId: parent,
            targetThreadId: child,
            kind: relationshipToParent,
          }),
        }),
      ]);
      expect(resolveMergeBackTargetThreadId(projection)).toBe(
        relationshipToParent === "fork" ? parent : null,
      );
    },
  );

  it("combines subagent and transfer edges with archived shell state", () => {
    const parent = ThreadId.make("thread-parent");
    const child = ThreadId.make("thread-child");
    const transferTarget = ThreadId.make("thread-transfer");
    const graph = deriveThreadRelationshipGraph({
      threads: [
        {
          id: parent,
          title: "Parent",
          status: "completed",
          archivedAt: null,
          forkedFrom: null,
          lineage: { rootThreadId: parent, parentThreadId: null, relationshipToParent: null },
        },
        {
          id: child,
          title: "Subagent",
          status: "completed",
          archivedAt: "2026-06-24T00:00:00.000Z",
          forkedFrom: null,
          lineage: {
            rootThreadId: parent,
            parentThreadId: parent,
            relationshipToParent: "subagent",
          },
        },
      ] as never,
      projection: {
        thread: { id: parent },
        subagents: [{ childThreadId: child, status: "completed" }],
        contextTransfers: [
          {
            sourceThreadId: child,
            targetThreadId: transferTarget,
            status: "completed",
          },
        ],
      } as never,
    });

    expect(graph.nodes.get(child)?.thread?.archivedAt).not.toBeNull();
    expect(graph.nodes.get(transferTarget)?.missing).toBe(true);
    expect(graph.edges).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          sourceThreadId: parent,
          targetThreadId: child,
          kind: "subagent",
        }),
        expect.objectContaining({
          sourceThreadId: child,
          targetThreadId: transferTarget,
          kind: "transfer",
        }),
      ]),
    );
  });

  it("resolves merge-back only for forks and prefers the recorded fork source", () => {
    const source = ThreadId.make("thread-source");
    const fallbackParent = ThreadId.make("thread-parent");
    const fork = ThreadId.make("thread-fork");

    expect(
      resolveMergeBackTargetThreadId({
        thread: {
          id: fork,
          forkedFrom: { type: "run", threadId: source, runId: "run-source" },
          lineage: {
            rootThreadId: source,
            parentThreadId: fallbackParent,
            relationshipToParent: "fork",
          },
        },
      } as never),
    ).toBe(source);
    expect(
      resolveMergeBackTargetThreadId({
        thread: {
          id: fork,
          forkedFrom: null,
          lineage: {
            rootThreadId: source,
            parentThreadId: fallbackParent,
            relationshipToParent: "fork",
          },
        },
      } as never),
    ).toBe(fallbackParent);
    expect(
      resolveMergeBackTargetThreadId({
        thread: {
          id: fork,
          forkedFrom: null,
          lineage: {
            rootThreadId: source,
            parentThreadId: fallbackParent,
            relationshipToParent: "subagent",
          },
        },
      } as never),
    ).toBeNull();
  });

  it("never emits transfer/fork rows for archived or live implicit job forks or asSubagent forks", () => {
    const owner = ThreadId.make("thread:owner");
    const postboxBase = ThreadId.make("postbox-base:owner");
    const genuineFork = ThreadId.make("thread:user-fork");
    const archivedForkSend = ThreadId.make("fork-send:old-1");
    const archivedForkLoop = ThreadId.make("agent-city:fork-loop:old-2");
    const archivedTriage = ThreadId.make("postbox-triage:old-3");
    const archivedEscalation = ThreadId.make("postbox-escalation:old-4");
    const archivedReminder = ThreadId.make("t3-reminder-fork:old-5");
    const archivedVerifier = ThreadId.make("t3-verifier:old-6");
    const liveSubagentFork = ThreadId.make("thread:custom-subagent-fork");
    const liveEscalation = ThreadId.make("postbox-escalation:live-1");

    const graph = deriveThreadRelationshipGraph({
      threads: [
        {
          id: owner,
          title: "Owner",
          status: "completed",
          archivedAt: null,
          forkedFrom: null,
          lineage: { rootThreadId: owner, parentThreadId: null, relationshipToParent: null },
        },
        {
          id: postboxBase,
          title: "[postbox]",
          status: "idle",
          archivedAt: null,
          forkedFrom: null,
          lineage: { rootThreadId: owner, parentThreadId: owner, relationshipToParent: "subagent" },
        },
        {
          id: liveSubagentFork,
          title: "[Task] Worker",
          status: "completed",
          archivedAt: null,
          forkedFrom: { type: "run", threadId: owner, runId: "run:1" },
          lineage: { rootThreadId: owner, parentThreadId: owner, relationshipToParent: "subagent" },
        },
        {
          id: liveEscalation,
          title: "[Escalation] Storage change",
          status: "running",
          archivedAt: null,
          forkedFrom: { type: "run", threadId: owner, runId: "run:1" },
          lineage: {
            rootThreadId: owner,
            parentThreadId: postboxBase,
            relationshipToParent: "subagent",
          },
        },
      ] as never,
      projection: {
        thread: {
          id: owner,
          forkedFrom: null,
          lineage: { rootThreadId: owner, parentThreadId: null, relationshipToParent: null },
        },
        subagents: [],
        contextTransfers: [
          { type: "fork", sourceThreadId: owner, targetThreadId: genuineFork, status: "consumed" },
          {
            type: "fork",
            sourceThreadId: owner,
            targetThreadId: archivedForkSend,
            status: "consumed",
          },
          {
            type: "fork",
            sourceThreadId: owner,
            targetThreadId: archivedForkLoop,
            status: "consumed",
          },
          {
            type: "fork",
            sourceThreadId: owner,
            targetThreadId: archivedTriage,
            status: "consumed",
          },
          {
            type: "fork",
            sourceThreadId: owner,
            targetThreadId: archivedEscalation,
            status: "consumed",
          },
          {
            type: "fork",
            sourceThreadId: owner,
            targetThreadId: archivedReminder,
            status: "consumed",
          },
          {
            type: "fork",
            sourceThreadId: owner,
            targetThreadId: archivedVerifier,
            status: "consumed",
          },
          {
            type: "fork",
            sourceThreadId: owner,
            targetThreadId: liveSubagentFork,
            status: "consumed",
          },
          {
            type: "fork",
            sourceThreadId: owner,
            targetThreadId: liveEscalation,
            status: "consumed",
          },
        ],
      } as never,
    });

    const ownerRelationships = immediateThreadRelationships(graph, owner);
    const transferTargets = ownerRelationships
      .filter((row) => row.edge.kind === "transfer" || row.edge.kind === "fork")
      .map((row) => row.threadId);
    expect(transferTargets).toEqual([genuineFork]);

    // Live subagent fork attaches as subagent under owner (never transfer/fork).
    expect(ownerRelationships.find((row) => row.threadId === liveSubagentFork)?.edge.kind).toBe(
      "subagent",
    );

    // Live postbox escalation attaches as subagent under postboxBase, NOT directly under owner.
    expect(ownerRelationships.some((row) => row.threadId === liveEscalation)).toBe(false);
    expect(immediateThreadRelationships(graph, postboxBase)).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          threadId: liveEscalation,
          edge: expect.objectContaining({
            sourceThreadId: postboxBase,
            targetThreadId: liveEscalation,
            kind: "subagent",
          }),
        }),
      ]),
    );
  });

  it("treats legacy implicit job fork shells with relationshipToParent fork and sideChat as subagents, never forks", () => {
    const owner = ThreadId.make("thread:owner");
    const legacyForkSend = ThreadId.make("fork-send:legacy-1");
    const legacyLoop = ThreadId.make("agent-city:fork-loop:legacy-2");

    const graph = deriveThreadRelationshipGraph({
      threads: [
        {
          id: owner,
          title: "Owner",
          status: "completed",
          archivedAt: null,
          forkedFrom: null,
          lineage: { rootThreadId: owner, parentThreadId: null, relationshipToParent: null },
        },
        {
          id: legacyForkSend,
          title: "[Fork] Legacy task",
          status: "completed",
          archivedAt: null,
          forkedFrom: { type: "run", threadId: owner, runId: "run:1" },
          lineage: {
            rootThreadId: owner,
            parentThreadId: owner,
            relationshipToParent: "fork",
            sideChat: true,
          },
        },
        {
          id: legacyLoop,
          title: "Legacy loop",
          status: "completed",
          archivedAt: null,
          forkedFrom: { type: "run", threadId: owner, runId: "run:1" },
          lineage: {
            rootThreadId: owner,
            parentThreadId: owner,
            relationshipToParent: "fork",
            sideChat: true,
          },
        },
      ] as never,
      projection: null,
    });

    const ownerRows = immediateThreadRelationships(graph, owner);
    expect(ownerRows.find((row) => row.threadId === legacyForkSend)?.edge.kind).toBe("subagent");
    expect(ownerRows.find((row) => row.threadId === legacyLoop)?.edge.kind).toBe("subagent");
    expect(ownerRows.filter((row) => row.edge.kind === "fork")).toEqual([]);
    expect(
      resolveMergeBackTargetThreadId({
        thread: {
          id: legacyForkSend,
          forkedFrom: { type: "run", threadId: owner, runId: "run:1" },
          lineage: {
            rootThreadId: owner,
            parentThreadId: owner,
            relationshipToParent: "fork",
            sideChat: true,
          },
        },
      } as never),
    ).toBeNull();
  });
});

const current = ThreadId.make("thread-current");

describe("web thread lineage ordering", () => {
  it("prefers a newer pending follow-up over a completed task, but keeps a running task over a queued follow-up stamped later", () => {
    const childA = ThreadId.make("thread-child-followup");
    const childB = ThreadId.make("thread-child-running");
    const earlier = DateTime.makeUnsafe("2026-06-01T10:00:00.000Z");
    const later = DateTime.makeUnsafe("2026-06-01T10:05:00.000Z");

    const selected = selectLatestSubagentsByChildThread([
      {
        id: "pending-after-completed",
        childThreadId: childA,
        status: "pending",
        startedAt: null,
        updatedAt: later,
      },
      {
        id: "completed-older",
        childThreadId: childA,
        status: "completed",
        startedAt: earlier,
        updatedAt: earlier,
      },
      {
        id: "queued-behind-running",
        childThreadId: childB,
        status: "pending",
        startedAt: later,
        updatedAt: later,
      },
      {
        id: "still-running",
        childThreadId: childB,
        status: "running",
        startedAt: earlier,
        updatedAt: earlier,
      },
    ]);

    expect(selected.get(childA)?.id).toBe("pending-after-completed");
    expect(selected.get(childB)?.id).toBe("still-running");

    const graph = deriveThreadRelationshipGraph({
      threads: [],
      projection: {
        thread: {
          id: current,
          forkedFrom: null,
          lineage: { rootThreadId: current, parentThreadId: null, relationshipToParent: null },
        },
        subagents: [
          {
            childThreadId: childA,
            status: "pending",
            startedAt: null,
            updatedAt: later,
          },
          {
            childThreadId: childA,
            status: "completed",
            startedAt: earlier,
            updatedAt: earlier,
          },
          {
            childThreadId: childB,
            status: "pending",
            startedAt: later,
            updatedAt: later,
          },
          {
            childThreadId: childB,
            status: "running",
            startedAt: earlier,
            updatedAt: earlier,
          },
        ],
        contextTransfers: [],
      } as never,
    });
    expect(graph.edges).toEqual([
      {
        sourceThreadId: current,
        targetThreadId: childA,
        kind: "subagent",
        status: "pending",
      },
      {
        sourceThreadId: current,
        targetThreadId: childB,
        kind: "subagent",
        status: "running",
      },
    ]);
  });
});
