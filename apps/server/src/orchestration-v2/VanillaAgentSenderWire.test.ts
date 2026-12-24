import { describe, expect, it } from "@effect/vitest";
import {
  CLICKABLE_AGENT_SENDER_CAPABILITY,
  CLIENT_CAPABILITIES_HEADER,
  CLIENT_CAPABILITIES_QUERY_PARAM,
  EnvironmentId,
  EventId,
  MailboxMessageId,
  MessageId,
  PostboxId,
  ProjectId,
  ProviderInstanceId,
  ScheduledTaskId,
  ThreadId,
  TrimmedNonEmptyString,
  TurnItemId,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadStreamItem,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import {
  collectSameEnvSenderThreadIdsFromTurnItems,
  decorateHistoryPageForVanillaAgentSenders,
  decorateProjectionForVanillaAgentSenders,
  decorateThreadStreamItemForVanillaAgentSenders,
  decorateTurnItemForVanillaAgentSender,
  requestDeclaresClickableAgentSender,
  resolveSenderTitlesForVanilla,
} from "./VanillaAgentSenderWire.ts";

const NOW = DateTime.makeUnsafe("2026-12-24T07:00:00.000Z");
const HOST_ENV = EnvironmentId.make("env-host");
const LINKED_ENV = EnvironmentId.make("env-linked");
const TARGET_THREAD = ThreadId.make("thread-target");
const SENDER_THREAD = ThreadId.make("thread-sender");

type UserMessageItem = Extract<OrchestrationV2TurnItem, { readonly type: "user_message" }>;

function makeUserMessageItem(overrides: Partial<UserMessageItem> = {}): UserMessageItem {
  const base: UserMessageItem = {
    id: TurnItemId.make("item-1"),
    threadId: TARGET_THREAD,
    runId: null,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 1,
    status: "completed",
    title: null,
    startedAt: NOW,
    completedAt: NOW,
    updatedAt: NOW,
    type: "user_message",
    messageId: MessageId.make("message-1"),
    inputIntent: "turn_start",
    text: "Review finished\n\nDetails follow.",
    attachments: [],
    createdBy: "agent",
    creationSource: "mcp",
    senderThreadId: SENDER_THREAD,
  };
  return { ...base, ...overrides } as UserMessageItem;
}

describe("VanillaAgentSenderWire", () => {
  it("reads clickableAgentSender from headers or query parameters", () => {
    expect(requestDeclaresClickableAgentSender({ url: "/api/orchestration/threads/t1" })).toBe(
      false,
    );
    expect(
      requestDeclaresClickableAgentSender({
        url: `/api/orchestration/threads/t1?${CLIENT_CAPABILITIES_QUERY_PARAM}=proxyLimitRecovery,${CLICKABLE_AGENT_SENDER_CAPABILITY}`,
      }),
    ).toBe(true);
    expect(
      requestDeclaresClickableAgentSender({
        url: "/api/orchestration/threads/t1",
        headers: { [CLIENT_CAPABILITIES_HEADER]: CLICKABLE_AGENT_SENDER_CAPABILITY },
      }),
    ).toBe(true);
  });

  it("appends a clickable sender thread link for same-env and linked-env agent messages while preserving the first-line preview", () => {
    const localItem = makeUserMessageItem();
    const decoratedLocal = decorateTurnItemForVanillaAgentSender(localItem, {
      hostEnvironmentId: HOST_ENV,
      senderTitles: new Map([[SENDER_THREAD, "Researcher"]]),
    });
    expect(decoratedLocal.type === "user_message" ? decoratedLocal.text : "").toBe(
      `Review finished\n\nDetails follow.\n\nSent by [Researcher](t3-thread://v2/${HOST_ENV}/${SENDER_THREAD})`,
    );

    const linkedItem = makeUserMessageItem({
      senderThreadId: undefined,
      linkedSender: {
        environmentId: LINKED_ENV,
        threadId: SENDER_THREAD,
        title: "Release lead",
      },
    });
    const decoratedLinked = decorateTurnItemForVanillaAgentSender(linkedItem, {
      hostEnvironmentId: HOST_ENV,
    });
    expect(decoratedLinked.type === "user_message" ? decoratedLinked.text : "").toBe(
      `Review finished\n\nDetails follow.\n\nSent by [Release lead](t3-thread://v2/${LINKED_ENV}/${SENDER_THREAD})`,
    );
  });

  it("does not duplicate links or modify user, server, scheduled, slash-command, or unclosed-fence messages", () => {
    const alreadyLinked = makeUserMessageItem({
      text: `Already mentions [Researcher](t3-thread://v2/${HOST_ENV}/${SENDER_THREAD})`,
    });
    expect(
      decorateTurnItemForVanillaAgentSender(alreadyLinked, { hostEnvironmentId: HOST_ENV }),
    ).toBe(alreadyLinked);

    const unchangedCases: ReadonlyArray<UserMessageItem> = [
      makeUserMessageItem({ createdBy: "user", senderThreadId: undefined }),
      makeUserMessageItem({ creationSource: "server" }),
      makeUserMessageItem({ scheduledTaskId: ScheduledTaskId.make("task-1") }),
      makeUserMessageItem({ senderThreadId: undefined }),
      makeUserMessageItem({ text: "/compact" }),
      makeUserMessageItem({ text: "   " }),
      makeUserMessageItem({ text: "```ts\nconst x = 1;" }),
      makeUserMessageItem({
        text: "sent by Researcher, handled by Postbox\n\nSummary body",
        context: {
          version: 1,
          postbox: {
            messageId: MailboxMessageId.make("mbx-1"),
            postboxId: PostboxId.make("postbox:main"),
            deliveryMode: "summary",
            senderThreadId: SENDER_THREAD,
            senderLabel: TrimmedNonEmptyString.make("Researcher"),
            triageForkThreadId: null,
            displayBody: "Summary body",
          },
          records: [],
        },
      }),
    ];
    for (const item of unchangedCases) {
      expect(decorateTurnItemForVanillaAgentSender(item, { hostEnvironmentId: HOST_ENV })).toBe(
        item,
      );
    }
  });

  it("decorates projections preserving shared item identity and leaving projection.messages untouched", () => {
    const item = makeUserMessageItem();
    const projection = {
      thread: {
        id: TARGET_THREAD,
        projectId: ProjectId.make("project-1"),
        title: "Target",
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
      },
      messages: [
        {
          id: item.messageId,
          threadId: TARGET_THREAD,
          runId: null,
          nodeId: null,
          role: "user" as const,
          text: item.text,
          attachments: [],
          streaming: false,
          createdBy: "agent" as const,
          creationSource: "mcp" as const,
          senderThreadId: SENDER_THREAD,
          createdAt: NOW,
          updatedAt: NOW,
        },
      ],
      turnItems: [item],
      visibleTurnItems: [
        {
          visibility: "local" as const,
          sourceThreadId: TARGET_THREAD,
          sourceItemId: item.id,
          item,
        },
      ],
    } as unknown as OrchestrationV2ThreadProjection;

    const decorated = decorateProjectionForVanillaAgentSenders(projection, {
      hostEnvironmentId: HOST_ENV,
      senderTitles: new Map([[SENDER_THREAD, "Researcher"]]),
    });
    expect(decorated.messages[0]?.text).toBe(item.text);
    expect(decorated.turnItems[0]).toBe(decorated.visibleTurnItems[0]?.item);
    expect(
      decorated.turnItems[0]?.type === "user_message" ? decorated.turnItems[0].text : "",
    ).toContain(`Sent by [Researcher](t3-thread://v2/${HOST_ENV}/${SENDER_THREAD})`);

    const page = decorateHistoryPageForVanillaAgentSenders(
      { items: projection.visibleTurnItems },
      { hostEnvironmentId: HOST_ENV, senderTitles: new Map([[SENDER_THREAD, "Researcher"]]) },
    );
    expect(page.items[0]?.item.type === "user_message" ? page.items[0].item.text : "").toContain(
      `Sent by [Researcher](t3-thread://v2/${HOST_ENV}/${SENDER_THREAD})`,
    );

    const streamItem: OrchestrationV2ThreadStreamItem = {
      kind: "event",
      sequence: 1,
      event: {
        id: EventId.make("evt-1"),
        type: "turn-item.updated",
        threadId: TARGET_THREAD,
        occurredAt: NOW,
        payload: item,
      },
    };
    const decoratedEvent = decorateThreadStreamItemForVanillaAgentSenders(streamItem, {
      hostEnvironmentId: HOST_ENV,
      senderTitles: new Map([[SENDER_THREAD, "Researcher"]]),
    });
    expect(
      decoratedEvent.kind === "event" &&
        decoratedEvent.event.type === "turn-item.updated" &&
        decoratedEvent.event.payload.type === "user_message"
        ? decoratedEvent.event.payload.text
        : "",
    ).toContain(`Sent by [Researcher](t3-thread://v2/${HOST_ENV}/${SENDER_THREAD})`);
  });

  it.effect("collects same-env sender ids and resolves titles gracefully", () =>
    Effect.gen(function* () {
      const ids = collectSameEnvSenderThreadIdsFromTurnItems([
        makeUserMessageItem(),
        makeUserMessageItem({
          senderThreadId: undefined,
          linkedSender: { environmentId: LINKED_ENV, threadId: SENDER_THREAD, title: "Remote" },
        }),
      ]);
      expect(ids).toEqual([SENDER_THREAD]);
      const titles = yield* resolveSenderTitlesForVanilla(ids, (threadId) =>
        Effect.succeed(threadId === SENDER_THREAD ? { title: "  Planner  " } : null),
      );
      expect(titles.get(SENDER_THREAD)).toBe("Planner");
    }),
  );
});
