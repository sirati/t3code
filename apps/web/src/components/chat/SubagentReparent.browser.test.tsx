import { NodeId, ThreadId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2ProjectedTurnItem } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { describe, expect, it } from "vite-plus/test";

import { deriveTimelineEntriesFromVisibleTurnItems } from "../../session-logic";
import { makeStreamingTimelineFixture } from "../../test-fixtures";
import { deriveMessagesTimelineRows } from "./MessagesTimeline.logic";

const mainThreadId = ThreadId.make("thread-main");
const handlerBThreadId = ThreadId.make("thread-handler-b");
const noisyAThreadId = ThreadId.make("thread-noisy-a");
const taskAId = NodeId.make("node-task-a");
const taskBId = NodeId.make("node-task-b");
const movedTaskAId = NodeId.make("node-task-a-moved");

describe("vanilla UI subagent reparenting", () => {
  it("hides paired delegate_task rows cleanly before and after reparent and keeps moved subagent unfolded on target parent", () => {
    const fixture = makeStreamingTimelineFixture();
    const source = fixture.visibleTurnItems[0]!;
    const now = source.item.updatedAt;
    const baseItem = {
      threadId: mainThreadId,
      runId: fixture.runId,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      startedAt: now,
      completedAt: now,
      updatedAt: now,
    };
    const delegateToolA: OrchestrationV2ProjectedTurnItem = {
      ...source,
      item: {
        ...baseItem,
        id: TurnItemId.make("tool-delegate-a"),
        ordinal: 2,
        status: "completed",
        title: "delegate_task",
        type: "dynamic_tool",
        toolName: "mcp__t3-code__delegate_task",
        input: { task: "Noisy worker A" },
        output: { taskId: taskAId, childThreadId: noisyAThreadId },
      },
    };
    const subagentCardA: OrchestrationV2ProjectedTurnItem = {
      ...source,
      item: {
        ...baseItem,
        id: TurnItemId.make("subagent-card-a"),
        ordinal: 3,
        status: "running",
        title: "Noisy worker A",
        type: "subagent",
        subagentId: taskAId,
        origin: "app_owned",
        driver: ProviderDriverKind.make("codex"),
        providerInstanceId: ProviderInstanceId.make("codex"),
        childThreadId: noisyAThreadId,
        prompt: "Noisy worker A",
        result: null,
      },
    };
    const subagentCardB: OrchestrationV2ProjectedTurnItem = {
      ...source,
      item: {
        ...baseItem,
        id: TurnItemId.make("subagent-card-b"),
        ordinal: 4,
        status: "running",
        title: "Handler B",
        type: "subagent",
        subagentId: taskBId,
        origin: "app_owned",
        driver: ProviderDriverKind.make("codex"),
        providerInstanceId: ProviderInstanceId.make("codex"),
        childThreadId: handlerBThreadId,
        prompt: "Handler B",
        result: null,
      },
    };

    const deriveRows = (items: ReadonlyArray<OrchestrationV2ProjectedTurnItem>) =>
      deriveMessagesTimelineRows({
        timelineEntries: deriveTimelineEntriesFromVisibleTurnItems({
          visibleTurnItems: items.map((entry, position) => ({
            ...entry,
            position,
            sourceItemId: entry.item.id,
          })),
          optimisticMessages: [],
        }),
        isWorking: true,
        runningRunId: fixture.runId,
        activeTurnStartedAt: fixture.time(0),
        turnDiffSummaries: [],
        supportsConversationRollback: false,
      });

    // Before reparent: M shows A and B cards and hides the paired delegate_task tool row.
    const mainBeforeRows = deriveRows([source, delegateToolA, subagentCardA, subagentCardB]);
    expect(
      mainBeforeRows.some(
        (row) =>
          row.kind === "event" &&
          row.projectedItem.item.type === "subagent" &&
          row.projectedItem.item.childThreadId === noisyAThreadId,
      ),
    ).toBe(true);
    expect(
      mainBeforeRows.some(
        (row) =>
          row.kind === "work" &&
          row.groupedEntries.some(
            (w) =>
              w.id === delegateToolA.item.id || w.projectedItem?.item.id === delegateToolA.item.id,
          ),
      ),
    ).toBe(false);

    // After reparent snapshot on M: server removed BOTH subagentCardA AND delegateToolA.
    // Verify M shows ONLY Handler B and leaks zero delegate_task work rows.
    const mainAfterRows = deriveRows([source, subagentCardB]);
    expect(
      mainAfterRows.some(
        (row) =>
          row.kind === "event" &&
          row.projectedItem.item.type === "subagent" &&
          row.projectedItem.item.childThreadId === noisyAThreadId,
      ),
    ).toBe(false);
    expect(
      mainAfterRows.some(
        (row) =>
          row.kind === "event" &&
          row.projectedItem.item.type === "subagent" &&
          row.projectedItem.item.childThreadId === handlerBThreadId,
      ),
    ).toBe(true);
    expect(
      mainAfterRows.some(
        (row) =>
          row.kind === "work" &&
          row.groupedEntries.some(
            (w) =>
              w.id === delegateToolA.item.id || w.projectedItem?.item.id === delegateToolA.item.id,
          ),
      ),
    ).toBe(false);

    // After reparent snapshot on B: server inserted moved subagent card at tail of B's run.
    const movedCardOnB: OrchestrationV2ProjectedTurnItem = {
      ...source,
      item: {
        ...baseItem,
        threadId: handlerBThreadId,
        id: TurnItemId.make("subagent-card-a-on-b"),
        ordinal: 10,
        status: "running",
        title: "Noisy worker A",
        type: "subagent",
        subagentId: movedTaskAId,
        origin: "app_owned",
        driver: ProviderDriverKind.make("codex"),
        providerInstanceId: ProviderInstanceId.make("codex"),
        childThreadId: noisyAThreadId,
        prompt: "Noisy worker A",
        result: null,
      },
    };
    const bAfterRows = deriveRows([source, movedCardOnB]);
    expect(
      bAfterRows.some(
        (row) =>
          row.kind === "event" &&
          row.projectedItem.item.type === "subagent" &&
          row.projectedItem.item.subagentId === movedTaskAId &&
          row.projectedItem.item.childThreadId === noisyAThreadId,
      ),
    ).toBe(true);
  });
});
