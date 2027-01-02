import {
  EventId,
  MessageId,
  type RunId,
  type ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2DomainEvent,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import {
  formatUserMessageMarkdown,
  formatUserMessageTitle,
  type StructuredUserMessageContent,
  USER_MESSAGE_DRAFT_ID_PREFIX,
  USER_MESSAGE_ID_PREFIX,
  UserMessageDraftId,
  type UserMessageEditToolInput,
  type UserMessageKind,
  type UserMessageNeedsEditResult,
  type UserMessageRecord,
  type UserMessageSentResult,
  type UserMessageToolResult,
  validateUserMessageFields,
} from "@t3tools/contracts/userMessage";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import * as SecureRandom from "effect/crypto/SecureRandom";

import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";

export const DEFAULT_USER_MESSAGE_DRAFT_TTL_MS = 30 * 60_000;
export const DEFAULT_MAX_PENDING_USER_MESSAGE_DRAFTS = 512;
export const DEFAULT_MAX_ACTIVE_URGENT_MESSAGES = 1_024;

export interface UserMessageServiceConfig {
  readonly draftTtlMs: number;
  readonly maxPendingDrafts: number;
  readonly maxActiveUrgentMessages: number;
}

export class UserMessageServiceConfigOverride extends Context.Reference<
  Partial<UserMessageServiceConfig> | undefined
>("t3/userMessage/UserMessageServiceConfigOverride", {
  defaultValue: () => undefined,
}) {}

export interface UserMessageNotifierShape {
  readonly notify: (record: UserMessageRecord) => Effect.Effect<void>;
  readonly onUrgentDismissed?:
    | ((input: {
        readonly messageId: MessageId;
        readonly threadId: ThreadId;
      }) => Effect.Effect<void>)
    | undefined;
}

export class UserMessageNotifier extends Context.Reference<UserMessageNotifierShape | undefined>(
  "t3/userMessage/UserMessageNotifier",
  {
    defaultValue: () => undefined,
  },
) {}

export type UserMessageServiceEvent =
  | {
      readonly type: "userMessage";
      readonly payload: UserMessageRecord;
    }
  | {
      readonly type: "urgentDismissed";
      readonly messageId: MessageId;
      readonly threadId: ThreadId;
    };

export interface SubmitUserMessageInput {
  readonly threadId: ThreadId;
  readonly threadTitle?: string | undefined;
  readonly anchorRunId?: RunId | null | undefined;
  readonly kind: UserMessageKind;
  readonly executiveSummary: string;
  readonly mainAchievement?: string | undefined;
  readonly problem?: string | undefined;
  readonly why?: string | undefined;
  readonly suggestedSolution?: string | undefined;
  readonly details?: string | undefined;
}

export interface EditUserMessageDraftInput {
  readonly threadId: ThreadId;
  readonly threadTitle?: string | undefined;
  readonly anchorRunId?: RunId | null | undefined;
  readonly draftMessageId: UserMessageDraftId;
  readonly executiveSummary?: UserMessageEditToolInput["executiveSummary"];
  readonly mainAchievement?: UserMessageEditToolInput["mainAchievement"];
  readonly problem?: UserMessageEditToolInput["problem"];
  readonly why?: UserMessageEditToolInput["why"];
  readonly suggestedSolution?: UserMessageEditToolInput["suggestedSolution"];
  readonly details?: UserMessageEditToolInput["details"];
}

export interface PendingUserMessageDraftInfo {
  readonly draftMessageId: UserMessageDraftId;
  readonly threadId: ThreadId;
  readonly content: StructuredUserMessageContent;
  readonly createdAtMs: number;
  readonly updatedAtMs: number;
}

interface StoredPendingDraft {
  readonly draftMessageId: UserMessageDraftId;
  readonly threadId: ThreadId;
  threadTitle: string | undefined;
  anchorRunId: RunId | null | undefined;
  content: StructuredUserMessageContent;
  readonly createdAtMs: number;
  updatedAtMs: number;
}

export interface BuildUserMessageTimelineEventsInput {
  readonly threadId: ThreadId;
  readonly messageKey: string;
  readonly content: StructuredUserMessageContent;
  readonly markdown: string;
  readonly anchorRunId: RunId | null;
  readonly occurredAt: DateTime.Utc;
}

export interface BuiltUserMessageTimelineEvents {
  readonly messageId: MessageId;
  readonly turnItemId: TurnItemId;
  readonly message: OrchestrationV2ConversationMessage;
  readonly turnItem: Extract<OrchestrationV2TurnItem, { readonly type: "assistant_message" }>;
  readonly events: readonly [OrchestrationV2DomainEvent, OrchestrationV2DomainEvent];
}

/**
 * Builds the atomic `(message.updated, turn-item.updated)` pair for a structured user message.
 * Uses `type: "assistant_message"` + `delivery: "async"` with deterministic `t3-user-msg:` IDs
 * so vanilla T3 clients render the formatted Markdown cleanly in the thread timeline.
 */
export function buildUserMessageTimelineEvents(
  input: BuildUserMessageTimelineEventsInput,
): BuiltUserMessageTimelineEvents {
  const messageId = MessageId.make(`${USER_MESSAGE_ID_PREFIX}${input.messageKey}`);
  const turnItemId = TurnItemId.make(`${USER_MESSAGE_ID_PREFIX}${input.messageKey}`);
  const title = formatUserMessageTitle(input.content.kind, input.content.executiveSummary);
  const message: OrchestrationV2ConversationMessage = {
    id: messageId,
    threadId: input.threadId,
    runId: input.anchorRunId,
    nodeId: null,
    role: "assistant",
    text: input.markdown,
    attachments: [],
    streaming: false,
    createdBy: "agent",
    creationSource: "mcp",
    createdAt: input.occurredAt,
    updatedAt: input.occurredAt,
  };
  const turnItem: Extract<OrchestrationV2TurnItem, { readonly type: "assistant_message" }> = {
    id: turnItemId,
    threadId: input.threadId,
    runId: input.anchorRunId,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 0,
    status: "completed",
    title,
    startedAt: input.occurredAt,
    completedAt: input.occurredAt,
    updatedAt: input.occurredAt,
    type: "assistant_message",
    delivery: "async",
    messageId,
    text: input.markdown,
    streaming: false,
  };
  const runField = input.anchorRunId === null ? {} : { runId: input.anchorRunId };
  const events: readonly [OrchestrationV2DomainEvent, OrchestrationV2DomainEvent] = [
    {
      id: EventId.make(`event:user-message:message:${input.messageKey}`),
      type: "message.updated",
      threadId: input.threadId,
      ...runField,
      occurredAt: input.occurredAt,
      payload: message,
    },
    {
      id: EventId.make(`event:user-message:item:${input.messageKey}`),
      type: "turn-item.updated",
      threadId: input.threadId,
      ...runField,
      occurredAt: input.occurredAt,
      payload: turnItem,
    },
  ];
  return { messageId, turnItemId, message, turnItem, events };
}

function setBoundedMap<K, V>(map: Map<K, V>, key: K, value: V, maxSize: number): void {
  map.delete(key);
  map.set(key, value);
  for (const oldest of map.keys()) {
    if (map.size <= maxSize) break;
    map.delete(oldest);
  }
}

function trimmedOrUndefined(value: string | undefined): string | undefined {
  if (value === undefined) return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function normalizeSubmitContent(
  input: SubmitUserMessageInput,
): Effect.Effect<StructuredUserMessageContent, OrchestratorMcpFailure> {
  const executiveSummary = trimmedOrUndefined(input.executiveSummary);
  if (executiveSummary === undefined) {
    return Effect.fail(
      new OrchestratorMcpFailure({
        code: "invalid_request",
        message: "executiveSummary is required and must be non-empty.",
      }),
    );
  }

  const mainAchievement = trimmedOrUndefined(input.mainAchievement);
  const problem = trimmedOrUndefined(input.problem);
  const why = trimmedOrUndefined(input.why);
  const suggestedSolution = trimmedOrUndefined(input.suggestedSolution);
  const details = trimmedOrUndefined(input.details);

  if (input.kind === "status_update") {
    const disallowed = [
      ...(problem !== undefined ? ["problem"] : []),
      ...(why !== undefined ? ["why"] : []),
      ...(suggestedSolution !== undefined ? ["suggestedSolution"] : []),
    ];
    if (disallowed.length > 0) {
      return Effect.fail(
        new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `Field(s) ${disallowed.join(", ")} are not used for 'status_update'. Use 'mainAchievement' (and optional 'details') instead.`,
        }),
      );
    }
    if (mainAchievement === undefined) {
      return Effect.fail(
        new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "mainAchievement is required for kind 'status_update'.",
        }),
      );
    }
    return Effect.succeed({
      kind: "status_update",
      executiveSummary,
      mainAchievement,
      ...(details === undefined ? {} : { details }),
    });
  }

  if (mainAchievement !== undefined) {
    return Effect.fail(
      new OrchestratorMcpFailure({
        code: "invalid_request",
        message: `mainAchievement is only used for 'status_update', not '${input.kind}'.`,
      }),
    );
  }

  const missing = [
    ...(problem === undefined ? ["problem"] : []),
    ...(why === undefined ? ["why"] : []),
    ...(suggestedSolution === undefined ? ["suggestedSolution"] : []),
    ...(details === undefined ? ["details"] : []),
  ];
  if (missing.length > 0) {
    return Effect.fail(
      new OrchestratorMcpFailure({
        code: "invalid_request",
        message: `Kind '${input.kind}' requires non-empty field(s): ${missing.join(", ")}.`,
      }),
    );
  }

  return Effect.succeed({
    kind: input.kind,
    executiveSummary,
    problem: problem!,
    why: why!,
    suggestedSolution: suggestedSolution!,
    details: details!,
  });
}

function applyDraftPatches(
  current: StructuredUserMessageContent,
  input: EditUserMessageDraftInput,
): Effect.Effect<StructuredUserMessageContent, OrchestratorMcpFailure> {
  const hasAnyPatch =
    input.executiveSummary !== undefined ||
    input.mainAchievement !== undefined ||
    input.problem !== undefined ||
    input.why !== undefined ||
    input.suggestedSolution !== undefined ||
    input.details !== undefined;

  if (!hasAnyPatch) {
    return Effect.fail(
      new OrchestratorMcpFailure({
        code: "invalid_request",
        message: "Provide at least one field to update on the pending draft.",
      }),
    );
  }

  const nextExecutiveSummary =
    input.executiveSummary === undefined
      ? current.executiveSummary
      : trimmedOrUndefined(input.executiveSummary);
  if (nextExecutiveSummary === undefined) {
    return Effect.fail(
      new OrchestratorMcpFailure({
        code: "invalid_request",
        message: "executiveSummary cannot be empty.",
      }),
    );
  }

  if (current.kind === "status_update") {
    const disallowed = [
      ...(input.problem !== undefined ? ["problem"] : []),
      ...(input.why !== undefined ? ["why"] : []),
      ...(input.suggestedSolution !== undefined ? ["suggestedSolution"] : []),
    ];
    if (disallowed.length > 0) {
      return Effect.fail(
        new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `Cannot edit ${disallowed.join(", ")} on a 'status_update' draft.`,
        }),
      );
    }
    const nextMainAchievement =
      input.mainAchievement === undefined
        ? current.mainAchievement
        : trimmedOrUndefined(input.mainAchievement);
    if (nextMainAchievement === undefined) {
      return Effect.fail(
        new OrchestratorMcpFailure({
          code: "invalid_request",
          message: "mainAchievement cannot be empty.",
        }),
      );
    }
    const nextDetails =
      input.details === undefined ? current.details : trimmedOrUndefined(input.details);
    return Effect.succeed({
      kind: "status_update",
      executiveSummary: nextExecutiveSummary,
      mainAchievement: nextMainAchievement,
      ...(nextDetails === undefined ? {} : { details: nextDetails }),
    });
  }

  if (input.mainAchievement !== undefined) {
    return Effect.fail(
      new OrchestratorMcpFailure({
        code: "invalid_request",
        message: `Cannot edit mainAchievement on a '${current.kind}' draft.`,
      }),
    );
  }

  const nextProblem =
    input.problem === undefined ? current.problem : trimmedOrUndefined(input.problem);
  const nextWhy = input.why === undefined ? current.why : trimmedOrUndefined(input.why);
  const nextSuggestedSolution =
    input.suggestedSolution === undefined
      ? current.suggestedSolution
      : trimmedOrUndefined(input.suggestedSolution);
  const nextDetails =
    input.details === undefined ? current.details : trimmedOrUndefined(input.details);

  const emptyRequired = [
    ...(nextProblem === undefined ? ["problem"] : []),
    ...(nextWhy === undefined ? ["why"] : []),
    ...(nextSuggestedSolution === undefined ? ["suggestedSolution"] : []),
    ...(nextDetails === undefined ? ["details"] : []),
  ];
  if (emptyRequired.length > 0) {
    return Effect.fail(
      new OrchestratorMcpFailure({
        code: "invalid_request",
        message: `Field(s) cannot be empty for '${current.kind}': ${emptyRequired.join(", ")}.`,
      }),
    );
  }

  return Effect.succeed({
    kind: current.kind,
    executiveSummary: nextExecutiveSummary,
    problem: nextProblem!,
    why: nextWhy!,
    suggestedSolution: nextSuggestedSolution!,
    details: nextDetails!,
  });
}

function buildNeedsEditMessage(
  draftMessageId: UserMessageDraftId,
  rejectedFields: UserMessageNeedsEditResult["rejectedFields"],
): string {
  const fieldList = rejectedFields.map((violation) => `\`${violation.field}\``).join(", ");
  return `Draft saved (${draftMessageId}). Do NOT repeat the whole message. Call \`t3_message_user_edit\` with \`draftMessageId\` and ONLY the shortened rejected field(s) (${fieldList}); once they pass, the full message will be sent automatically.`;
}

export interface UserMessageServiceShape {
  readonly submitMessage: (
    input: SubmitUserMessageInput,
  ) => Effect.Effect<UserMessageToolResult, OrchestratorMcpFailure>;
  readonly editDraft: (
    input: EditUserMessageDraftInput,
  ) => Effect.Effect<UserMessageToolResult, OrchestratorMcpFailure>;
  readonly getPendingDraft: (
    draftMessageId: UserMessageDraftId,
  ) => Effect.Effect<PendingUserMessageDraftInfo | undefined>;
  readonly listUrgentMessages: () => Effect.Effect<ReadonlyArray<UserMessageRecord>>;
  readonly listUrgentMessagesForThread: (
    threadId: ThreadId,
  ) => Effect.Effect<ReadonlyArray<UserMessageRecord>>;
  readonly isThreadUrgent: (threadId: ThreadId) => Effect.Effect<boolean>;
  readonly dismissUrgentMessage: (messageId: MessageId) => Effect.Effect<boolean>;
  readonly dismissUrgentMessagesForThread: (threadId: ThreadId) => Effect.Effect<number>;
  readonly stream: Stream.Stream<UserMessageServiceEvent>;
}

export class UserMessageService extends Context.Service<
  UserMessageService,
  UserMessageServiceShape
>()("t3/userMessage/UserMessageService") {}

const URGENT_DISMISS_EVENT_TYPES: ReadonlySet<OrchestrationV2DomainEvent["type"]> = new Set([
  "thread.settled",
  "thread.archived",
  "thread.deleted",
]);

const make = Effect.gen(function* () {
  const eventSink = yield* EventSink.EventSinkV2;
  const orchestrator = yield* Effect.serviceOption(Orchestrator.OrchestratorV2);
  const eventStoreOption = yield* Effect.serviceOption(
    OrchestrationEventStore.OrchestrationEventStore,
  );
  const secureRandom = yield* Effect.serviceOption(SecureRandom.SecureRandom);
  const notifier = yield* UserMessageNotifier;
  const configOverride = yield* UserMessageServiceConfigOverride;

  const config: UserMessageServiceConfig = {
    draftTtlMs: configOverride?.draftTtlMs ?? DEFAULT_USER_MESSAGE_DRAFT_TTL_MS,
    maxPendingDrafts: configOverride?.maxPendingDrafts ?? DEFAULT_MAX_PENDING_USER_MESSAGE_DRAFTS,
    maxActiveUrgentMessages:
      configOverride?.maxActiveUrgentMessages ?? DEFAULT_MAX_ACTIVE_URGENT_MESSAGES,
  };

  const pendingDrafts = new Map<UserMessageDraftId, StoredPendingDraft>();
  const urgentMessagesById = new Map<MessageId, UserMessageRecord>();
  const urgentMessageIdsByThread = new Map<ThreadId, Set<MessageId>>();
  const eventPubSub = yield* PubSub.unbounded<UserMessageServiceEvent>();
  let nextSequence = 0;

  const nextUniqueKey = Effect.gen(function* () {
    nextSequence += 1;
    if (Option.isSome(secureRandom)) {
      const uuid = yield* secureRandom.value.uuidV4();
      return `${nextSequence}:${uuid}`;
    }
    return `${nextSequence}`;
  });

  const pruneExpiredDrafts = (nowMs: number) => {
    for (const [draftId, draft] of pendingDrafts) {
      if (nowMs - draft.updatedAtMs > config.draftTtlMs) {
        pendingDrafts.delete(draftId);
      }
    }
  };

  const recordUrgentMessage = (record: UserMessageRecord) => {
    urgentMessagesById.delete(record.messageId);
    urgentMessagesById.set(record.messageId, record);

    let threadSet = urgentMessageIdsByThread.get(record.threadId);
    if (threadSet === undefined) {
      threadSet = new Set();
      urgentMessageIdsByThread.set(record.threadId, threadSet);
    }
    threadSet.add(record.messageId);

    for (const oldestId of urgentMessagesById.keys()) {
      if (urgentMessagesById.size <= config.maxActiveUrgentMessages) break;
      const evicted = urgentMessagesById.get(oldestId);
      urgentMessagesById.delete(oldestId);
      if (evicted !== undefined) {
        const set = urgentMessageIdsByThread.get(evicted.threadId);
        if (set !== undefined) {
          set.delete(oldestId);
          if (set.size === 0) urgentMessageIdsByThread.delete(evicted.threadId);
        }
      }
    }
  };

  const resolveThreadMetadata = Effect.fn("UserMessageService.resolveThreadMetadata")(function* (
    threadId: ThreadId,
    providedTitle: string | undefined,
    providedAnchorRunId: RunId | null | undefined,
  ) {
    if (providedTitle !== undefined && providedAnchorRunId !== undefined) {
      return {
        threadTitle: providedTitle,
        anchorRunId: providedAnchorRunId,
      };
    }
    if (Option.isNone(orchestrator)) {
      return {
        threadTitle: providedTitle ?? "",
        anchorRunId: providedAnchorRunId ?? null,
      };
    }
    const records = yield* orchestrator.value
      .getThreadRecords(threadId, ["runs"])
      .pipe(Effect.orElseSucceed(() => undefined));
    const anchorRun = records?.runs
      .filter((run) => run.status !== "rolled_back" && run.startedAt !== null)
      .toSorted((left, right) => left.ordinal - right.ordinal)
      .at(-1);
    return {
      threadTitle: providedTitle ?? records?.thread.title ?? "",
      anchorRunId:
        providedAnchorRunId !== undefined ? providedAnchorRunId : (anchorRun?.id ?? null),
    };
  });

  const sendValidatedMessage = Effect.fn("UserMessageService.sendValidatedMessage")(
    function* (input: {
      readonly threadId: ThreadId;
      readonly threadTitle: string | undefined;
      readonly anchorRunId: RunId | null | undefined;
      readonly content: StructuredUserMessageContent;
      readonly softLimitWarnings: UserMessageSentResult["softLimitWarnings"];
    }): Effect.fn.Return<UserMessageSentResult, OrchestratorMcpFailure> {
      const metadata = yield* resolveThreadMetadata(
        input.threadId,
        input.threadTitle,
        input.anchorRunId,
      );
      const now = yield* DateTime.now;
      const deliveredAt = DateTime.formatIso(now);
      const messageKey = yield* nextUniqueKey;
      const markdown = formatUserMessageMarkdown(input.content);
      const built = buildUserMessageTimelineEvents({
        threadId: input.threadId,
        messageKey,
        content: input.content,
        markdown,
        anchorRunId: metadata.anchorRunId,
        occurredAt: now,
      });

      yield* eventSink.write({ events: built.events }).pipe(
        Effect.mapError(
          (error) =>
            new OrchestratorMcpFailure({
              code: "orchestration_error",
              message: `Could not persist structured user message: ${error.message}`,
            }),
        ),
      );

      const urgent = input.content.kind === "urgent";
      const record: UserMessageRecord = {
        messageId: built.messageId,
        turnItemId: built.turnItemId,
        threadId: input.threadId,
        threadTitle: metadata.threadTitle,
        kind: input.content.kind,
        urgent,
        content: input.content,
        markdown,
        deliveredAt,
      };

      if (urgent) {
        recordUrgentMessage(record);
      }

      yield* PubSub.publish(eventPubSub, { type: "userMessage", payload: record });

      if (notifier !== undefined) {
        yield* notifier.notify(record).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("user message notifier failed after message persistence", {
              threadId: input.threadId,
              messageId: built.messageId,
              cause,
            }),
          ),
        );
      }

      return {
        status: "sent",
        messageId: built.messageId,
        turnItemId: built.turnItemId,
        kind: input.content.kind,
        threadId: input.threadId,
        urgent,
        deliveredAt,
        ...(input.softLimitWarnings !== undefined && input.softLimitWarnings.length > 0
          ? { softLimitWarnings: input.softLimitWarnings }
          : {}),
      } satisfies UserMessageSentResult;
    },
  );

  const submitMessage: UserMessageServiceShape["submitMessage"] = Effect.fn(
    "UserMessageService.submitMessage",
  )(function* (input) {
    const content = yield* normalizeSubmitContent(input);
    const validation = validateUserMessageFields(content);

    if (!validation.valid) {
      const nowMs = yield* Clock.currentTimeMillis;
      pruneExpiredDrafts(nowMs);
      const draftKey = yield* nextUniqueKey;
      const draftMessageId = UserMessageDraftId.make(`${USER_MESSAGE_DRAFT_ID_PREFIX}${draftKey}`);
      setBoundedMap(
        pendingDrafts,
        draftMessageId,
        {
          draftMessageId,
          threadId: input.threadId,
          threadTitle: input.threadTitle,
          anchorRunId: input.anchorRunId,
          content,
          createdAtMs: nowMs,
          updatedAtMs: nowMs,
        },
        config.maxPendingDrafts,
      );
      return {
        status: "needs_edit",
        draftMessageId,
        rejectedFields: [...validation.rejectedFields],
        acceptedFields: [...validation.acceptedFields],
        message: buildNeedsEditMessage(draftMessageId, validation.rejectedFields),
      } satisfies UserMessageNeedsEditResult;
    }

    return yield* sendValidatedMessage({
      threadId: input.threadId,
      threadTitle: input.threadTitle,
      anchorRunId: input.anchorRunId,
      content,
      softLimitWarnings:
        validation.softLimitWarnings.length > 0 ? [...validation.softLimitWarnings] : undefined,
    });
  });

  const editDraft: UserMessageServiceShape["editDraft"] = Effect.fn("UserMessageService.editDraft")(
    function* (input) {
      const nowMs = yield* Clock.currentTimeMillis;
      pruneExpiredDrafts(nowMs);
      const draft = pendingDrafts.get(input.draftMessageId);
      if (draft === undefined) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: `Pending draft "${input.draftMessageId}" was not found or has expired.`,
        });
      }
      if (draft.threadId !== input.threadId) {
        return yield* new OrchestratorMcpFailure({
          code: "capability_denied",
          message: `Pending draft "${input.draftMessageId}" belongs to another thread and cannot be edited from this thread.`,
        });
      }

      const patchedContent = yield* applyDraftPatches(draft.content, input);
      draft.content = patchedContent;
      draft.updatedAtMs = nowMs;
      if (input.threadTitle !== undefined) {
        draft.threadTitle = input.threadTitle;
      }
      if (input.anchorRunId !== undefined) {
        draft.anchorRunId = input.anchorRunId;
      }

      const validation = validateUserMessageFields(patchedContent);
      if (!validation.valid) {
        setBoundedMap(pendingDrafts, draft.draftMessageId, draft, config.maxPendingDrafts);
        return {
          status: "needs_edit",
          draftMessageId: draft.draftMessageId,
          rejectedFields: [...validation.rejectedFields],
          acceptedFields: [...validation.acceptedFields],
          message: buildNeedsEditMessage(draft.draftMessageId, validation.rejectedFields),
        } satisfies UserMessageNeedsEditResult;
      }

      pendingDrafts.delete(draft.draftMessageId);
      return yield* sendValidatedMessage({
        threadId: draft.threadId,
        threadTitle: draft.threadTitle,
        anchorRunId: draft.anchorRunId,
        content: patchedContent,
        softLimitWarnings:
          validation.softLimitWarnings.length > 0 ? [...validation.softLimitWarnings] : undefined,
      });
    },
  );

  const getPendingDraft: UserMessageServiceShape["getPendingDraft"] = Effect.fn(
    "UserMessageService.getPendingDraft",
  )(function* (draftMessageId) {
    const nowMs = yield* Clock.currentTimeMillis;
    pruneExpiredDrafts(nowMs);
    const draft = pendingDrafts.get(draftMessageId);
    if (draft === undefined) return undefined;
    return {
      draftMessageId: draft.draftMessageId,
      threadId: draft.threadId,
      content: draft.content,
      createdAtMs: draft.createdAtMs,
      updatedAtMs: draft.updatedAtMs,
    } satisfies PendingUserMessageDraftInfo;
  });

  const listUrgentMessages: UserMessageServiceShape["listUrgentMessages"] = () =>
    Effect.sync(() => Array.from(urgentMessagesById.values()).toReversed());

  const listUrgentMessagesForThread: UserMessageServiceShape["listUrgentMessagesForThread"] = (
    threadId,
  ) =>
    Effect.sync(() => {
      const ids = urgentMessageIdsByThread.get(threadId);
      if (ids === undefined || ids.size === 0) return [];
      const records: Array<UserMessageRecord> = [];
      for (const id of ids) {
        const record = urgentMessagesById.get(id);
        if (record !== undefined) records.push(record);
      }
      return records.toReversed();
    });

  const isThreadUrgent: UserMessageServiceShape["isThreadUrgent"] = (threadId) =>
    Effect.sync(() => (urgentMessageIdsByThread.get(threadId)?.size ?? 0) > 0);

  const dismissUrgentMessage: UserMessageServiceShape["dismissUrgentMessage"] = Effect.fn(
    "UserMessageService.dismissUrgentMessage",
  )(function* (messageId) {
    const existing = urgentMessagesById.get(messageId);
    if (existing === undefined) return false;
    urgentMessagesById.delete(messageId);
    const threadSet = urgentMessageIdsByThread.get(existing.threadId);
    if (threadSet !== undefined) {
      threadSet.delete(messageId);
      if (threadSet.size === 0) {
        urgentMessageIdsByThread.delete(existing.threadId);
      }
    }
    yield* PubSub.publish(eventPubSub, {
      type: "urgentDismissed",
      messageId,
      threadId: existing.threadId,
    });
    if (notifier?.onUrgentDismissed !== undefined) {
      yield* notifier
        .onUrgentDismissed({ messageId, threadId: existing.threadId })
        .pipe(Effect.ignore);
    }
    return true;
  });

  const dismissUrgentMessagesForThread: UserMessageServiceShape["dismissUrgentMessagesForThread"] =
    Effect.fn("UserMessageService.dismissUrgentMessagesForThread")(function* (threadId) {
      const ids = [...(urgentMessageIdsByThread.get(threadId) ?? [])];
      let dismissed = 0;
      for (const messageId of ids) {
        if (yield* dismissUrgentMessage(messageId)) {
          dismissed += 1;
        }
      }
      return dismissed;
    });

  if (Option.isSome(eventStoreOption)) {
    const eventStore = eventStoreOption.value;
    const initialAfterSequence = yield* eventStore.latestApplicationSequence.pipe(
      Effect.orElseSucceed(() => 0),
    );
    let lastProcessedSequence = initialAfterSequence;
    const retryBackoff = Schedule.exponential(Duration.seconds(1)).pipe(
      Schedule.modifyDelay(({ duration }) =>
        Effect.succeed(Duration.min(duration, Duration.seconds(30))),
      ),
    );
    yield* Stream.suspend(() =>
      eventStore.streamProjectedApplicationEvents({
        afterSequence: lastProcessedSequence,
        filter: (stored) => "event" in stored && URGENT_DISMISS_EVENT_TYPES.has(stored.event.type),
        project: (stored) => ({
          sequence: stored.sequence,
          threadId: "event" in stored ? stored.event.threadId : null,
        }),
      }),
    ).pipe(
      Stream.mapEffect((projected) =>
        (projected.threadId === null
          ? Effect.void
          : dismissUrgentMessagesForThread(projected.threadId).pipe(Effect.asVoid)
        ).pipe(
          Effect.catchCause((cause) =>
            Cause.hasInterruptsOnly(cause)
              ? Effect.interrupt
              : Effect.logWarning("UserMessageService failed to dismiss urgent thread on event", {
                  sequence: projected.sequence,
                  cause,
                }),
          ),
          Effect.ensuring(
            Effect.sync(() => {
              if (projected.sequence > lastProcessedSequence) {
                lastProcessedSequence = projected.sequence;
              }
            }),
          ),
        ),
      ),
      Stream.tapCause((cause) =>
        Cause.hasInterruptsOnly(cause)
          ? Effect.void
          : Effect.logWarning("UserMessageService urgent dismissal event stream failed; retrying", {
              cause,
            }),
      ),
      Stream.retry(retryBackoff),
      Stream.runDrain,
      Effect.forkScoped,
    );
  }

  return UserMessageService.of({
    submitMessage,
    editDraft,
    getPendingDraft,
    listUrgentMessages,
    listUrgentMessagesForThread,
    isThreadUrgent,
    dismissUrgentMessage,
    dismissUrgentMessagesForThread,
    get stream() {
      return Stream.fromPubSub(eventPubSub);
    },
  });
});

export const layer = Layer.effect(UserMessageService, make);
