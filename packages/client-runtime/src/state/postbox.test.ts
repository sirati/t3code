import {
  MailboxMessageId,
  PostboxId,
  type PostboxMailItem,
  type PostboxThreadState,
} from "@t3tools/contracts/agentCity";
import {
  EnvironmentId,
  MessageId,
  NodeId,
  ProjectId,
  ThreadId,
  TrimmedNonEmptyString,
} from "@t3tools/contracts/baseSchemas";
import { POSTBOX_UI_CAPABILITY } from "@t3tools/contracts/environment";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import { describe, expect, it } from "vite-plus/test";

import { appendOrchestrationProtocol } from "../connection/compatibility.ts";
import { withProxyLimitRecoveryCapability } from "../rpc/http.ts";
import { resolveUserMessagePresentation } from "../userMessage.ts";
import {
  isPostboxBaseThreadId,
  isPostboxEscalationThreadId,
  isPostboxManagedSubagent,
  isPostboxManagedThreadShell,
  isPostboxTriageThreadId,
  postboxDeliveryModeLabel,
  postboxStatusLabel,
  selectTimelinePostboxItems,
} from "./postbox.ts";
import {
  deriveThreadRelationshipGraph,
  filterPostboxManagedRelationshipRows,
  immediateThreadRelationships,
} from "./threadRelationships.ts";
import { deriveThreadSubagentsOverview, hasAnyThreadSubagents } from "./threadSubagents.ts";

const NOW = DateTime.makeUnsafe("2026-12-24T12:00:00.000Z");
const ENV_ID = EnvironmentId.make("env-local");
const PROJECT_ID = ProjectId.make("proj-1");

function makeShell(input: {
  readonly id: ThreadId;
  readonly title: string;
  readonly parentThreadId?: ThreadId | null;
  readonly rootThreadId?: ThreadId;
  readonly relationshipToParent?: "root" | "subagent" | "fork";
}): OrchestrationV2ThreadShell {
  return {
    id: input.id,
    projectId: PROJECT_ID,
    title: input.title,
    modelSelection: {
      instanceId: ProviderInstanceId.make("codex"),
      model: "gpt-5.4",
    },
    providerInstanceId: ProviderInstanceId.make("codex"),
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    workspaceFolderName: null,
    status: "idle",
    lineage: {
      parentThreadId: input.parentThreadId ?? null,
      rootThreadId: input.rootThreadId ?? input.id,
      relationshipToParent: input.relationshipToParent ?? "root",
    },
    activeRunId: null,
    activityRunStatus: null,
    activityRunStartedAt: null,
    latestRunId: null,
    latestRunStatus: null,
    latestRunStartedAt: null,
    latestRunCompletedAt: null,
    pendingApprovalCount: 0,
    pendingUserInputCount: 0,
    runningSubagentCount: 0,
    hasPendingUserInput: false,
    lastError: null,
    lastErrorClass: null,
    limitRecovery: null,
    createdAt: NOW,
    updatedAt: NOW,
    archivedAt: null,
    deletedAt: null,
    pinnedAt: null,
    snoozedUntil: null,
    settledOverride: null,
    lastUserVisibleActivityAt: NOW,
    lastVisitedAt: null,
  } as unknown as OrchestrationV2ThreadShell;
}

function makeMailItem(
  overrides: Omit<Partial<PostboxMailItem>, "id"> & { readonly id: string },
): PostboxMailItem {
  const { id, ...rest } = overrides;
  return {
    id: MailboxMessageId.make(id),
    postboxId: PostboxId.make("postbox:owner"),
    ownerThreadId: ThreadId.make("thread:owner"),
    fromThreadId: ThreadId.make("thread:sender"),
    senderTitle: "Worker Alpha",
    externalSource: null,
    subject: null,
    rawBody: "Original body",
    status: "delivered",
    deliveryMode: "summary",
    triageAction: "trim",
    triageReason: "Summarized for owner",
    compactSummary: "Short summary",
    forwardedBody: "Short summary",
    quotedSpans: [],
    replyToSenderText: null,
    actions: [],
    triageForkThreadId: ThreadId.make("postbox-triage:fork-1"),
    escalationThreadId: null,
    redirectedToThreadId: null,
    deliveredMessageId: null,
    steered: false,
    livePreview: null,
    createdAt: "2026-12-24T12:00:00.000Z",
    deliveredAt: "2026-12-24T12:00:05.000Z",
    updatedAt: "2026-12-24T12:00:05.000Z",
    ...rest,
  };
}

describe("postbox client-runtime helpers", () => {
  it("advertises POSTBOX_UI_CAPABILITY on websocket and HTTP capability helpers", () => {
    const wsUrl = appendOrchestrationProtocol("ws://localhost:3773/ws");
    expect(wsUrl).toContain(POSTBOX_UI_CAPABILITY);

    const httpUrl = withProxyLimitRecoveryCapability(
      "http://localhost:3773/api/orchestration/v2/shell",
    );
    expect(httpUrl).toContain(POSTBOX_UI_CAPABILITY);
  });

  it("identifies postbox base and triage fork threads cleanly", () => {
    const ownerId = ThreadId.make("thread:owner");
    const baseId = ThreadId.make("postbox-base:abc");
    const triageId = ThreadId.make("postbox-triage:def");
    const escalationId = ThreadId.make("postbox-escalation:ghi");
    const normalId = ThreadId.make("thread:worker-1");

    expect(isPostboxBaseThreadId(baseId)).toBe(true);
    expect(isPostboxTriageThreadId(triageId)).toBe(true);
    expect(isPostboxEscalationThreadId(escalationId)).toBe(true);
    expect(isPostboxBaseThreadId(normalId)).toBe(false);
    expect(isPostboxEscalationThreadId(normalId)).toBe(false);
    expect(
      isPostboxManagedThreadShell(
        makeShell({
          id: baseId,
          title: "[postbox]",
          parentThreadId: ownerId,
          relationshipToParent: "subagent",
        }),
        ownerId,
      ),
    ).toBe(true);
    expect(
      isPostboxManagedThreadShell(
        makeShell({
          id: triageId,
          title: "Triage 1",
          parentThreadId: baseId,
          relationshipToParent: "subagent",
        }),
        ownerId,
      ),
    ).toBe(true);
    expect(
      isPostboxManagedThreadShell(
        makeShell({
          id: triageId,
          title: "Triage 1",
          parentThreadId: baseId,
          relationshipToParent: "subagent",
        }),
        baseId,
      ),
    ).toBe(false);
    expect(
      isPostboxManagedThreadShell(
        makeShell({
          id: escalationId,
          title: "[Escalation] Review",
          parentThreadId: baseId,
          relationshipToParent: "subagent",
        }),
        ownerId,
      ),
    ).toBe(true);
    expect(
      isPostboxManagedThreadShell(
        makeShell({
          id: escalationId,
          title: "[Escalation] Review",
          parentThreadId: baseId,
          relationshipToParent: "subagent",
        }),
        baseId,
      ),
    ).toBe(false);
    expect(
      isPostboxManagedThreadShell(
        makeShell({
          id: normalId,
          title: "[postbox]",
          parentThreadId: ownerId,
          relationshipToParent: "subagent",
        }),
        ownerId,
      ),
    ).toBe(true);
    expect(isPostboxManagedThreadShell(makeShell({ id: normalId, title: "Worker" }), ownerId)).toBe(
      false,
    );
    expect(isPostboxManagedSubagent({ childThreadId: baseId, title: "[postbox]" }, ownerId)).toBe(
      true,
    );
    expect(isPostboxManagedSubagent({ childThreadId: normalId, title: "Worker" }, ownerId)).toBe(
      false,
    );
  });

  it("excludes [postbox] and triage forks from owner subagents and relationship rows", () => {
    const ownerId = ThreadId.make("thread:owner");
    const realChildId = ThreadId.make("thread:real-subagent");
    const postboxBaseId = ThreadId.make("postbox-base:owner");
    const triageForkId = ThreadId.make("postbox-triage:fork-1");

    const owner = makeShell({ id: ownerId, title: "Owner" });
    const realChild = makeShell({
      id: realChildId,
      title: "Researcher",
      parentThreadId: ownerId,
      rootThreadId: ownerId,
      relationshipToParent: "subagent",
    });
    const postboxBase = makeShell({
      id: postboxBaseId,
      title: "[postbox]",
      parentThreadId: ownerId,
      rootThreadId: ownerId,
      relationshipToParent: "subagent",
    });
    const triageFork = makeShell({
      id: triageForkId,
      title: "[Postbox Triage] msg-1",
      parentThreadId: postboxBaseId,
      rootThreadId: ownerId,
      relationshipToParent: "subagent",
    });

    expect(
      hasAnyThreadSubagents({
        currentThreadId: ownerId,
        projection: null,
        shells: [owner, postboxBase, triageFork],
        childShellsComplete: true,
      }),
    ).toBe(false);

    const overview = deriveThreadSubagentsOverview({
      currentThreadId: ownerId,
      projection: {
        subagents: [
          {
            id: NodeId.make("sub-postbox"),
            threadId: ownerId,
            runId: null,
            origin: "app_owned",
            driver: "codex",
            providerInstanceId: ProviderInstanceId.make("codex"),
            childThreadId: postboxBaseId,
            title: "[postbox]",
            status: "idle",
            startedAt: null,
            completedAt: null,
            updatedAt: NOW,
          } as never,
          {
            id: NodeId.make("sub-real"),
            threadId: ownerId,
            runId: null,
            origin: "app_owned",
            driver: "codex",
            providerInstanceId: ProviderInstanceId.make("codex"),
            childThreadId: realChildId,
            title: "Researcher",
            status: "completed",
            startedAt: NOW,
            completedAt: NOW,
            updatedAt: NOW,
          } as never,
        ],
        runs: [],
      },
      shells: [owner, realChild, postboxBase, triageFork],
    });
    expect(overview.rows.map((row) => row.childThreadId)).toEqual([realChildId]);

    const graph = deriveThreadRelationshipGraph({
      threads: [owner, realChild, postboxBase, triageFork],
      projection: null,
    });
    const filtered = filterPostboxManagedRelationshipRows({
      rows: immediateThreadRelationships(graph, ownerId),
      graph,
      currentThreadId: ownerId,
    });
    expect(filtered.map((row) => row.threadId)).toEqual([realChildId]);
  });

  it("resolves user messages with context.postbox as attribution 'postbox'", () => {
    const postbox = {
      messageId: MailboxMessageId.make("msg-1"),
      postboxId: PostboxId.make("postbox:owner"),
      deliveryMode: "quoted" as const,
      senderThreadId: ThreadId.make("thread:sender"),
      senderLabel: TrimmedNonEmptyString.make("Worker Alpha"),
      triageForkThreadId: ThreadId.make("postbox-triage:fork-1"),
      subject: "Deploy status",
      displayBody: "Quoted excerpt",
      quotedSpans: ["Staging checks passed"],
      compactSummary: "Worker Alpha reported staging green.",
    };
    const presentation = resolveUserMessagePresentation({
      id: MessageId.make("m-1"),
      role: "user",
      text: "sent by [Worker Alpha](t3://thread/env-local/thread:sender), handled by Postbox\n\nQuoted excerpt",
      context: {
        postbox,
      },
    });

    expect(presentation.attribution).toBe("postbox");
    expect(presentation.postbox).toEqual(postbox);
    expect(presentation.text).toBe("Quoted excerpt");
  });

  it("partitions processing and escalated items for owner chat timelines", () => {
    const state: PostboxThreadState = {
      ownerThreadId: ThreadId.make("thread:owner"),
      hasPostbox: true,
      postboxId: PostboxId.make("postbox:owner"),
      baseThreadId: ThreadId.make("postbox-base:owner"),
      enabled: true,
      processingCount: 1,
      totalCount: 3,
      updatedAt: "2026-12-24T12:01:00.000Z",
      items: [
        makeMailItem({
          id: "delivered-1",
          status: "delivered",
          deliveryMode: "summary",
        }),
        makeMailItem({
          id: "proc-1",
          status: "processing",
          deliveryMode: null,
          deliveredAt: null,
          livePreview: {
            summary: "Checking git diff",
            activeToolLabel: "shell",
            updatedAt: "2026-12-24T12:01:00.000Z",
          },
        }),
        makeMailItem({
          id: "esc-1",
          status: "escalated",
          deliveryMode: "escalated",
          escalationThreadId: ThreadId.make("postbox-escalation:1"),
        }),
      ],
    };

    const selected = selectTimelinePostboxItems(state);
    expect(selected.processingItems.map((item) => item.id)).toEqual([
      MailboxMessageId.make("proc-1"),
    ]);
    expect(selected.escalatedItems.map((item) => item.id)).toEqual([
      MailboxMessageId.make("esc-1"),
    ]);
    expect(postboxDeliveryModeLabel("passthrough")).toBe("Full pass-through");
    expect(postboxDeliveryModeLabel("summary")).toBe("Summary");
    expect(postboxDeliveryModeLabel("quoted")).toBe("Quoted");
    expect(postboxStatusLabel("processing")).toBe("Processing");
    expect(ENV_ID).toBeTruthy();
  });
});
