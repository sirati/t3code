import { assert, it } from "@effect/vitest";
import {
  CommandId,
  ContextTransferId,
  EnvironmentId,
  GitRefName,
  MessageId,
  ProjectId,
  ProviderThreadId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2Actor,
  OrchestrationV2AppThread,
  OrchestrationV2CreationSource,
  OrchestrationV2Run,
  OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import * as ThreadForkService from "./ThreadForkService.ts";

const sourceThreadId = ThreadId.make("thread:fork-snoozed-source");
const targetThreadId = ThreadId.make("thread:fork-awake-target");
const sourceRunId = RunId.make("run:fork-snoozed-source");
const providerInstanceId = ProviderInstanceId.make("codex");
const modelSelection = {
  instanceId: providerInstanceId,
  model: "gpt-5.4",
} satisfies ModelSelection;
const sourceCreatedAt = DateTime.makeUnsafe("2026-07-24T09:00:00.000Z");
const snoozedAt = DateTime.makeUnsafe("2026-07-24T09:05:00.000Z");
const snoozedUntil = DateTime.makeUnsafe("2026-07-25T09:00:00.000Z");
const forkCreatedAt = DateTime.makeUnsafe("2026-07-24T09:10:00.000Z");

function makeSourceThread(): OrchestrationV2AppThread {
  return {
    createdBy: "user",
    creationSource: "web",
    id: sourceThreadId,
    projectId: ProjectId.make("project:fork-snooze"),
    title: "Snoozed source",
    providerInstanceId,
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "plan",
    branch: "feature/source",
    worktreePath: "/tmp/source-worktree",
    activeProviderThreadId: ProviderThreadId.make("provider-thread:fork-snoozed-source"),
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: sourceThreadId,
    },
    forkedFrom: null,
    createdAt: sourceCreatedAt,
    updatedAt: snoozedAt,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    snoozedUntil,
    snoozedAt,
    deletedAt: null,
  };
}

function makeSourceRun(status: OrchestrationV2Run["status"]): OrchestrationV2Run {
  return {
    id: sourceRunId,
    threadId: sourceThreadId,
    ordinal: 1,
    providerInstanceId,
    modelSelection,
    providerThreadId: ProviderThreadId.make("provider-thread:fork-snoozed-source"),
    userMessageId: MessageId.make("message:fork-snoozed-source"),
    rootNodeId: null,
    activeAttemptId: null,
    status,
    queuePosition: null,
    requestedAt: sourceCreatedAt,
    startedAt: sourceCreatedAt,
    completedAt: snoozedAt,
    checkpointId: null,
    contextHandoffId: null,
  };
}

function makeSourceProjection(sourceRun: OrchestrationV2Run): OrchestrationV2ThreadProjection {
  return {
    thread: makeSourceThread(),
    runs: [sourceRun],
    attempts: [],
    nodes: [],
    subagents: [],
    providerSessions: [],
    providerThreads: [],
    providerTurns: [],
    runtimeRequests: [],
    messages: [],
    plans: [],
    turnItems: [],
    checkpointScopes: [],
    checkpoints: [],
    contextHandoffs: [],
    contextTransfers: [],
    visibleTurnItems: [],
    updatedAt: snoozedAt,
  };
}

const planFork = (
  sourceRun: OrchestrationV2Run,
  sourceProjection = makeSourceProjection(sourceRun),
  options: {
    readonly sideChat?: boolean;
    readonly asSubagent?: boolean;
    readonly attachParentThreadId?: ThreadId;
    readonly createdBy?: OrchestrationV2Actor;
    readonly creationSource?: OrchestrationV2CreationSource;
    readonly targetThreadId?: ThreadId;
  } = {},
) =>
  Effect.gen(function* () {
    const service = yield* ThreadForkService.ThreadForkServiceV2;
    const {
      createdBy = "user",
      creationSource = "mobile",
      targetThreadId: customTargetThreadId = targetThreadId,
      ...rest
    } = options;
    return yield* service.plan({
      sourceProjection,
      sourceRun,
      sourceProviderThread: undefined,
      canonicalSourcePoint: {
        threadId: sourceProjection.thread.id,
        runId: sourceRun.id,
      },
      transferId: ContextTransferId.make("context-transfer:fork-snoozed-source"),
      targetThreadId: customTargetThreadId,
      title: "Awake fork",
      ...rest,
      createdBy,
      creationSource,
      createdAt: forkCreatedAt,
    });
  }).pipe(Effect.provide(ThreadForkService.layer));

it.effect("resets a fork's pin, snooze, settle and delegation state but keeps its origin", () =>
  Effect.gen(function* () {
    const linkOrigin = { sessionId: "mcp-session:fork-source", label: "Linked laptop" };
    const watch = {
      startedAt: "2026-06-10T12:00:00.000Z",
      headSha: "abc123",
      failedChecks: [],
      passed: false,
      passedChecks: [],
      remarksThrough: "2026-06-10T12:00:00.000Z",
      remarkIds: [],
      conflicting: false,
      wakes: 0,
    };
    const sourceThread: OrchestrationV2AppThread = {
      ...makeSourceThread(),
      lastSnoozeWakeAt: snoozedAt,
      pinnedAt: snoozedAt,
      pinOrderKey: "a0",
      activeOrderKey: "a1",
      autoSettleDisabledAt: snoozedAt,
      delegatedFrom: {
        environmentId: EnvironmentId.make("linked-environment"),
        threadId: ThreadId.make("linked-parent"),
        title: "Linked parent",
      },
      launchedFrom: { threadId: ThreadId.make("launching-thread") },
      handoff: {
        state: "departed",
        handoffId: "handoff:fork-source",
        environmentId: EnvironmentId.make("linked-environment"),
        label: "Linked laptop",
        threadId: ThreadId.make("linked-moved-source"),
      },
      movedFrom: {
        environmentId: EnvironmentId.make("linked-environment"),
        threadId: ThreadId.make("linked-original"),
      },
      pullRequests: [
        {
          host: "github.com",
          repository: "acme/app",
          number: 42,
          url: "https://github.com/acme/app/pull/42",
          source: "agent",
          reviewTarget: true,
          linkedAt: "2026-06-10T12:00:00.000Z",
          snapshot: null,
          stack: null,
          watch,
          endedWatch: watch,
        },
      ],
      historyOrigin: "v1_import",
      linkOrigin,
      tags: ["private"],
    };
    const sourceRun = makeSourceRun("completed");
    const result = yield* planFork(sourceRun, {
      ...makeSourceProjection(sourceRun),
      thread: sourceThread,
    });

    assert.isNull(result.targetThread.snoozedUntil);
    assert.isNull(result.targetThread.snoozedAt);
    assert.isNull(result.targetThread.lastSnoozeWakeAt);
    assert.isNull(result.targetThread.pinnedAt);
    assert.isNull(result.targetThread.pinOrderKey);
    assert.isNull(result.targetThread.activeOrderKey);
    assert.isNull(result.targetThread.autoSettleDisabledAt);
    assert.equal(result.targetThread.pullRequests?.[0]?.number, 42);
    assert.isUndefined(result.targetThread.pullRequests?.[0]?.reviewTarget);
    assert.isUndefined(result.targetThread.pullRequests?.[0]?.watch);
    assert.isUndefined(result.targetThread.pullRequests?.[0]?.endedWatch);
    assert.isUndefined(result.targetThread.delegatedFrom);
    assert.isUndefined(result.targetThread.launchedFrom);
    assert.isUndefined(result.targetThread.handoff);
    assert.isUndefined(result.targetThread.movedFrom);
    assert.equal(result.targetThread.historyOrigin, "v1_import");
    assert.deepEqual(result.targetThread.linkOrigin, linkOrigin);
    assert.deepEqual(result.targetThread.tags, ["private"]);
    assert.equal(result.targetThread.projectId, sourceThread.projectId);
    assert.equal(result.targetThread.providerInstanceId, sourceThread.providerInstanceId);
    assert.deepEqual(result.targetThread.modelSelection, sourceThread.modelSelection);
    assert.equal(result.targetThread.runtimeMode, sourceThread.runtimeMode);
    assert.equal(result.targetThread.interactionMode, sourceThread.interactionMode);
    assert.equal(result.targetThread.branch, sourceThread.branch);
    assert.equal(result.targetThread.worktreePath, sourceThread.worktreePath);
    assert.isNull(result.targetThread.activeProviderThreadId);
    assert.deepEqual(result.targetThread.lineage, {
      parentThreadId: sourceThreadId,
      relationshipToParent: "fork",
      rootThreadId: sourceThreadId,
    });
    assert.deepEqual(result.targetThread.forkedFrom, {
      type: "run",
      threadId: sourceThreadId,
      runId: sourceRunId,
    });
  }),
);

it.effect("does not carry the source's rollback, limit recovery, move or title job state", () =>
  Effect.gen(function* () {
    const sourceRun = makeSourceRun("completed");
    const sourceThread: OrchestrationV2AppThread = {
      ...makeSourceThread(),
      rollbackRequestId: CommandId.make("command:source-rollback"),
      rollbackFailure: {
        requestId: CommandId.make("command:source-rollback-failed"),
        message: "Rollback failed",
      },
      rollbackUnrestored: {
        requestId: CommandId.make("command:source-rollback-unrestored"),
        repositories: ["repo-a"],
      },
      limitRecovery: {
        runId: sourceRunId,
        resetAt: "2026-07-25T09:00:00.000Z",
        autoResume: true,
      },
      movedSubagentBranches: [GitRefName.make("subagent/source-branch")],
      unsettledAt: sourceCreatedAt,
      lastTitleRegeneration: {
        requestId: CommandId.make("command:source-title"),
        completedAt: snoozedAt,
        status: "renamed",
      },
    };
    const result = yield* planFork(sourceRun, {
      ...makeSourceProjection(sourceRun),
      thread: sourceThread,
    });

    const sourceOnlyFields = [
      "rollbackRequestId",
      "rollbackFailure",
      "rollbackUnrestored",
      "limitRecovery",
      "movedSubagentBranches",
      "unsettledAt",
      "lastTitleRegeneration",
    ] as const;
    assert.deepEqual(
      sourceOnlyFields.filter((field) => result.targetThread[field] != null),
      [],
    );
  }),
);

it.effect("rejects in-progress and rolled-back fork sources", () =>
  Effect.gen(function* () {
    for (const status of ["running", "rolled_back"] as const) {
      const sourceRun = makeSourceRun(status);
      const error = yield* planFork(sourceRun).pipe(Effect.flip);
      assert.equal(error._tag, "ThreadForkPlanError");
      assert.equal(error.sourceThreadId, sourceThreadId);
      assert.equal(error.targetThreadId, targetThreadId);
      assert.equal(error.cause, ThreadForkService.forkableSourceRunStatusError(sourceRun));
    }
  }),
);

it.effect("marks only requested forks as side chats and inherits parent permissions", () =>
  Effect.gen(function* () {
    const sourceRun = makeSourceRun("completed");
    const sideChat = yield* planFork(sourceRun, makeSourceProjection(sourceRun), {
      sideChat: true,
    });
    assert.isTrue(sideChat.targetThread.lineage.sideChat);
    assert.equal(sideChat.targetThread.runtimeMode, "full-access");
    for (const runtimeMode of [
      "approval-required",
      "auto-accept-edits",
      "auto",
      "full-access",
    ] as const) {
      const source = makeSourceProjection(sourceRun);
      const inherited = yield* planFork(
        sourceRun,
        {
          ...source,
          thread: { ...source.thread, runtimeMode },
        },
        { sideChat: true },
      );
      assert.equal(inherited.targetThread.runtimeMode, runtimeMode);
    }

    const sideChatSource = makeSourceProjection(sourceRun);
    const contextThreadId = ThreadId.make("thread:context-source");
    const sideChatProjection = {
      ...sideChatSource,
      thread: {
        ...sideChatSource.thread,
        lineage: {
          rootThreadId: ThreadId.make("thread:family-root"),
          parentThreadId: contextThreadId,
          relationshipToParent: "fork" as const,
          sideChat: true,
        },
      },
    };
    const forkOfSideChat = yield* planFork(sourceRun, sideChatProjection);
    assert.isUndefined(forkOfSideChat.targetThread.lineage.sideChat);
    assert.equal(forkOfSideChat.targetThread.lineage.sideChatContextThreadId, contextThreadId);
    assert.equal(forkOfSideChat.targetThread.lineage.parentThreadId, sourceThreadId);
    assert.equal(forkOfSideChat.targetThread.runtimeMode, "full-access");

    const nested = yield* planFork(sourceRun, sideChatProjection, { sideChat: true }).pipe(
      Effect.flip,
    );
    assert.equal(nested.cause, "A side chat cannot start another side chat.");

    const subagentSource = makeSourceProjection(sourceRun);
    const fromSubagent = yield* planFork(
      sourceRun,
      {
        ...subagentSource,
        thread: {
          ...subagentSource.thread,
          lineage: { ...subagentSource.thread.lineage, relationshipToParent: "subagent" },
        },
      },
      { sideChat: true },
    ).pipe(Effect.flip);
    assert.equal(fromSubagent.cause, "A subagent cannot start a side chat.");

    const delegatedSource = makeSourceProjection(sourceRun);
    const fromDelegated = yield* planFork(
      sourceRun,
      {
        ...delegatedSource,
        thread: {
          ...delegatedSource.thread,
          delegatedFrom: {
            environmentId: EnvironmentId.make("linked-environment"),
            threadId: ThreadId.make("linked-parent"),
            title: "Linked parent",
          },
        },
      },
      { sideChat: true },
    ).pipe(Effect.flip);
    assert.equal(fromDelegated.cause, "A subagent cannot start a side chat.");
  }),
);

it.effect(
  "allows server-initiated side-chat forks from subagent threads while rejecting user/agent subagent side chats and nested side chats",
  () =>
    Effect.gen(function* () {
      const ownerRootId = ThreadId.make("thread:owner-root");
      const postboxBaseId = ThreadId.make("postbox-base:test-subagent");
      const triageForkId = ThreadId.make("postbox-triage:test-fork");
      const sourceRun: OrchestrationV2Run = {
        ...makeSourceRun("completed"),
        threadId: postboxBaseId,
      };
      const postboxBaseProjection: OrchestrationV2ThreadProjection = {
        ...makeSourceProjection(sourceRun),
        thread: {
          ...makeSourceThread(),
          id: postboxBaseId,
          title: "[Postbox] Owner",
          interactionMode: "plan",
          lineage: {
            parentThreadId: ownerRootId,
            relationshipToParent: "subagent",
            rootThreadId: ownerRootId,
          },
        },
      };

      const serverFork = yield* planFork(sourceRun, postboxBaseProjection, {
        sideChat: true,
        createdBy: "system",
        creationSource: "server",
        targetThreadId: triageForkId,
      });
      assert.deepEqual(serverFork.targetThread.lineage, {
        parentThreadId: postboxBaseId,
        relationshipToParent: "fork",
        rootThreadId: ownerRootId,
        sideChat: true,
      });
      assert.deepEqual(serverFork.targetThread.forkedFrom, {
        type: "run",
        threadId: postboxBaseId,
        runId: sourceRun.id,
      });

      // Agent or user side chats from a subagent remain blocked.
      const agentFork = yield* planFork(sourceRun, postboxBaseProjection, {
        sideChat: true,
        createdBy: "agent",
        creationSource: "mcp",
        targetThreadId: triageForkId,
      }).pipe(Effect.flip);
      assert.equal(agentFork.cause, "A subagent cannot start a side chat.");

      // Even server-initiated forks cannot nest a side chat inside a side chat.
      const nestedServerFork = yield* planFork(
        sourceRun,
        {
          ...postboxBaseProjection,
          thread: serverFork.targetThread,
        },
        {
          sideChat: true,
          createdBy: "system",
          creationSource: "server",
          targetThreadId: ThreadId.make("postbox-triage:nested"),
        },
      ).pipe(Effect.flip);
      assert.equal(nestedServerFork.cause, "A side chat cannot start another side chat.");
    }),
);

it.effect("ThreadForkServiceV2.plan supports server-only asSubagent forks (postbox triage)", () =>
  Effect.gen(function* () {
    const ownerRootId = ThreadId.make("thread:owner-root-as-subagent");
    const postboxBaseId = ThreadId.make("postbox-base:owner-root-as-subagent");
    const triageForkId = ThreadId.make("postbox-triage:subagent-fork-1");
    const sourceRun = {
      ...makeSourceRun("completed"),
      threadId: postboxBaseId,
    };
    const postboxBaseProjection: OrchestrationV2ThreadProjection = {
      ...makeSourceProjection(sourceRun),
      thread: {
        ...makeSourceThread(),
        id: postboxBaseId,
        lineage: {
          parentThreadId: ownerRootId,
          relationshipToParent: "subagent",
          rootThreadId: ownerRootId,
        },
      },
    };

    const subagentFork = yield* planFork(sourceRun, postboxBaseProjection, {
      asSubagent: true,
      createdBy: "system",
      creationSource: "server",
      targetThreadId: triageForkId,
    });
    assert.deepEqual(subagentFork.targetThread.lineage, {
      parentThreadId: postboxBaseId,
      relationshipToParent: "subagent",
      rootThreadId: ownerRootId,
    });
    assert.deepEqual(subagentFork.targetThread.forkedFrom, {
      type: "run",
      threadId: postboxBaseId,
      runId: sourceRun.id,
    });
  }),
);

it.effect(
  "ThreadForkServiceV2.plan supports attachParentThreadId and ForkAttachParentOverride on server asSubagent forks (postbox escalation)",
  () =>
    Effect.gen(function* () {
      const ownerRun = makeSourceRun("completed");
      const ownerProjection = makeSourceProjection(ownerRun);
      const postboxBaseId = ThreadId.make("postbox-base:owner-escalation");
      const escalationId = ThreadId.make("postbox-escalation:subagent-1");

      const directAttached = yield* planFork(ownerRun, ownerProjection, {
        asSubagent: true,
        attachParentThreadId: postboxBaseId,
        createdBy: "system",
        creationSource: "server",
        targetThreadId: escalationId,
      });
      assert.deepEqual(directAttached.targetThread.lineage, {
        parentThreadId: postboxBaseId,
        relationshipToParent: "subagent",
        rootThreadId: sourceThreadId,
      });
      assert.deepEqual(directAttached.targetThread.forkedFrom, {
        type: "run",
        threadId: sourceThreadId,
        runId: ownerRun.id,
      });

      const viaOverride = yield* planFork(ownerRun, ownerProjection, {
        asSubagent: true,
        createdBy: "system",
        creationSource: "server",
        targetThreadId: ThreadId.make("postbox-escalation:subagent-2"),
      }).pipe(Effect.provideService(ThreadForkService.ForkAttachParentOverride, postboxBaseId));
      assert.deepEqual(viaOverride.targetThread.lineage, {
        parentThreadId: postboxBaseId,
        relationshipToParent: "subagent",
        rootThreadId: sourceThreadId,
      });
      assert.deepEqual(viaOverride.targetThread.forkedFrom, {
        type: "run",
        threadId: sourceThreadId,
        runId: ownerRun.id,
      });

      const rejectedNonSubagent = yield* planFork(ownerRun, ownerProjection, {
        attachParentThreadId: postboxBaseId,
        createdBy: "system",
        creationSource: "server",
      }).pipe(Effect.flip);
      assert.equal(rejectedNonSubagent._tag, "ThreadForkPlanError");
    }),
);
