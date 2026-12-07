import "~/index.css";
import {
  EnvironmentId,
  NodeId,
  ProviderDriverKind,
  ProviderInstanceId,
  RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2ProjectedTurnItem,
  type OrchestrationV2Subagent,
  type OrchestrationV2ThreadFamily,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadShell,
  type ServerProvider,
} from "@t3tools/contracts";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import * as Cause from "effect/Cause";
import { AsyncResult } from "effect/reactivity";
import { describe, expect, it, vi } from "vite-plus/test";

const state = vi.hoisted(() => ({
  projections: new Map<ThreadId, OrchestrationV2ThreadProjection>(),
  relatedShells: [] as Array<OrchestrationV2ThreadShell>,
  family: null as OrchestrationV2ThreadFamily | null,
  familyQuery: {},
  providers: new Map<EnvironmentId, ReadonlyArray<ServerProvider>>(),
  threadTitles: {} as Record<string, string>,
}));

vi.mock(import("../../state/query"), async (original) => ({
  ...(await original()),
  useEnvironmentQuery: ((atom: unknown) =>
    atom === null
      ? { data: null, isSuccess: false, isPending: false }
      : {
          data: atom === state.familyQuery ? state.family : state.threadTitles,
          isSuccess: true,
          isPending: false,
        }) as never,
}));

vi.mock(import("../../state/orchestration"), async (original) => {
  const actual = await original();
  return {
    ...actual,
    orchestrationEnvironment: {
      ...actual.orchestrationEnvironment,
      threadFamily: () => state.familyQuery as never,
    },
  };
});

vi.mock(import("@effect/atom-react"), async (original) => ({
  ...(await original()),
  useAtomValue: (() => false) as never,
}));

vi.mock(import("../../state/entities"), () => ({
  useReopenedRemoteTasks: () => new Set(),
  useQuietThreadShell: ((ref: { threadId: ThreadId } | null) =>
    ref ? (state.relatedShells.find((shell) => shell.id === ref.threadId) ?? null) : null) as never,
  useQuietThreadProjection: ((ref: { threadId: ThreadId } | null) => {
    if (ref === null) return null;
    const projection = state.projections.get(ref.threadId);
    return projection === undefined ? null : { projection };
  }) as never,
  useThreadRelationshipShells: (() => state.relatedShells) as never,
  useProjects: (() => []) as never,
  useHiddenThreadKeys: (() => new Set()) as never,
  useAnyEnvironmentHiding: (() => false) as never,
}));

vi.mock(import("../../state/environments"), () => ({
  useEnvironments: (() => []) as never,
  usePrimaryEnvironment: (() => null) as never,
  useEnvironment: (() => null) as never,
  useEnvironmentProviders: () => state.providers,
}));

vi.mock(import("../../state/peerLinks"), () => ({
  peerLinkEnvironment: { readThread: {} } as never,
  useLinkedEnvironments: (() => new Map()) as never,
}));

vi.mock(import("../../lib/archivedThreadsState"), () => ({
  useArchivedThreadSnapshots: (() => ({ snapshots: [] })) as never,
}));

vi.mock(import("../../state/use-atom-command"), () => ({
  useAtomCommand: (() => async () => AsyncResult.failure(Cause.fail(new Error("unused")))) as never,
}));

import { render } from "../../../test/render";
import { selectThreadRightPanelState, useRightPanelStore } from "../../rightPanelStore";
import { deriveTimelineEntriesFromVisibleTurnItems } from "../../session-logic";
import { makeStreamingTimelineFixture, makeThreadProjectionFixture } from "../../test-fixtures";
import { deriveMessagesTimelineRows } from "./MessagesTimeline.logic";
import { ThreadRelationshipsPanel } from "./ThreadRelationshipsControl";

const environmentId = EnvironmentId.make("local");
const mainThreadId = ThreadId.make("thread-main");
const handlerBThreadId = ThreadId.make("thread-handler-b");
const noisyAThreadId = ThreadId.make("thread-noisy-a");
const taskAId = NodeId.make("node-task-a");
const taskBId = NodeId.make("node-task-b");
const movedTaskAId = NodeId.make("node-task-a-moved");

function makeSubagentRecord(input: {
  readonly id: NodeId;
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly childThreadId: ThreadId;
  readonly title: string;
  readonly updatedAt: OrchestrationV2ThreadProjection["thread"]["updatedAt"];
}): OrchestrationV2Subagent {
  return {
    id: input.id,
    threadId: input.threadId,
    runId: input.runId,
    parentNodeId: NodeId.make("node-parent"),
    origin: "app_owned",
    createdBy: "agent",
    driver: ProviderDriverKind.make("codex"),
    providerInstanceId: ProviderInstanceId.make("codex"),
    providerThreadId: null,
    childThreadId: input.childThreadId,
    nativeTaskRef: null,
    prompt: input.title,
    title: input.title,
    model: "gpt-5.4",
    status: "running",
    result: null,
    startedAt: input.updatedAt,
    completedAt: null,
    updatedAt: input.updatedAt,
  };
}

function makeShellFromProjection(
  projection: OrchestrationV2ThreadProjection,
): OrchestrationV2ThreadShell {
  return {
    ...projection.thread,
    activityRunStatus: "running",
    status: "running",
    latestRunId: projection.runs[0]?.id ?? null,
    latestRunStatus: projection.runs[0]?.status ?? null,
    latestRunCompletedAt: null,
    latestTurnStartedAt: projection.thread.createdAt,
    pendingRuntimeRequestCount: 0,
    pendingApprovalCount: 0,
    pendingUserInputCount: 0,
    activeSubagentCount: projection.subagents.filter((s) => s.status === "running").length,
    subagentCount: projection.subagents.length,
    messageCount: projection.messages.length,
  } as unknown as OrchestrationV2ThreadShell;
}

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

  it("renders reparented subagent moving from Main to Handler B in ThreadRelationshipsPanel and opens intact child thread", async () => {
    useRightPanelStore.setState(useRightPanelStore.getInitialState());
    state.projections.clear();
    state.relatedShells = [];
    state.family = null;
    state.providers = new Map();

    const base = makeThreadProjectionFixture();
    const runMainId = RunId.make("run-main");
    const runBId = RunId.make("run-b");
    const runAId = RunId.make("run-a");

    const mainProjectionAfter: OrchestrationV2ThreadProjection = {
      ...base,
      thread: {
        ...base.thread,
        id: mainThreadId,
        title: "Main thread",
        lineage: {
          parentThreadId: null,
          relationshipToParent: null,
          rootThreadId: mainThreadId,
        },
        forkedFrom: null,
      },
      runs: [{ ...base.runs[0]!, id: runMainId, threadId: mainThreadId }],
      subagents: [
        makeSubagentRecord({
          id: taskBId,
          threadId: mainThreadId,
          runId: runMainId,
          childThreadId: handlerBThreadId,
          title: "Handler B",
          updatedAt: base.thread.updatedAt,
        }),
      ],
    };
    const bProjectionAfter: OrchestrationV2ThreadProjection = {
      ...base,
      thread: {
        ...base.thread,
        id: handlerBThreadId,
        title: "Handler B",
        lineage: {
          parentThreadId: mainThreadId,
          relationshipToParent: "subagent",
          rootThreadId: mainThreadId,
        },
        forkedFrom: { type: "node", nodeId: taskBId },
      },
      runs: [{ ...base.runs[0]!, id: runBId, threadId: handlerBThreadId }],
      subagents: [
        makeSubagentRecord({
          id: movedTaskAId,
          threadId: handlerBThreadId,
          runId: runBId,
          childThreadId: noisyAThreadId,
          title: "Noisy worker A",
          updatedAt: base.thread.updatedAt,
        }),
      ],
    };
    const aProjectionAfter: OrchestrationV2ThreadProjection = {
      ...base,
      thread: {
        ...base.thread,
        id: noisyAThreadId,
        title: "Noisy worker A",
        lineage: {
          parentThreadId: handlerBThreadId,
          relationshipToParent: "subagent",
          rootThreadId: mainThreadId,
        },
        forkedFrom: { type: "node", nodeId: movedTaskAId },
      },
      runs: [{ ...base.runs[0]!, id: runAId, threadId: noisyAThreadId }],
      subagents: [],
    };

    state.projections.set(mainThreadId, mainProjectionAfter);
    state.projections.set(handlerBThreadId, bProjectionAfter);
    state.projections.set(noisyAThreadId, aProjectionAfter);
    state.relatedShells = [
      makeShellFromProjection(mainProjectionAfter),
      makeShellFromProjection(bProjectionAfter),
      makeShellFromProjection(aProjectionAfter),
    ];
    state.threadTitles = {
      [mainThreadId]: "Main thread",
      [handlerBThreadId]: "Handler B",
      [noisyAThreadId]: "Noisy worker A",
    };

    // 1. Handler B's panel shows Noisy worker A as an active child and clicking opens childThreadId intact.
    {
      await using screenB = await render(
        <ThreadRelationshipsPanel
          environmentId={environmentId}
          threadId={handlerBThreadId}
          showLineage
          showSideChats
        />,
      );
      const movedChildButton = screenB.getByRole("button", { name: /^Noisy worker A/ });
      await expect.element(movedChildButton).toBeVisible();
      await movedChildButton.click();
      const panel = selectThreadRightPanelState(
        useRightPanelStore.getState().byThreadKey,
        scopeThreadRef(environmentId, handlerBThreadId),
      );
      expect(panel).toMatchObject({
        isOpen: true,
        activeSurfaceId: `thread:${noisyAThreadId}`,
        surfaces: [{ kind: "thread", threadId: noisyAThreadId }],
      });
    }

    // 2. Child A's panel now points to Handler B as its parent (not Main thread).
    {
      await using screenA = await render(
        <ThreadRelationshipsPanel
          environmentId={environmentId}
          threadId={noisyAThreadId}
          showLineage
          showSideChats
        />,
      );
      await expect.element(screenA.getByText("Handler B")).toBeVisible();
    }
  });
});
